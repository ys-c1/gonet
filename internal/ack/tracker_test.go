package ack

import (
	"context"
	"errors"
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"gonet/internal/model"
)

// raceEnabled 由 race_test.go 在 -race 构建下置为 true，
// 用于跳过对调度时序/内存数值敏感的断言（与仓库内其他模块测试同构）。
var raceEnabled bool

// fakeClock 是测试用假时钟，所有时间推进都由测试显式驱动。
type fakeClock struct {
	mu   sync.Mutex
	base time.Time
	now  time.Time
}

func newFakeClock() *fakeClock {
	base := time.Unix(1700000000, 0)
	return &fakeClock{base: base, now: base}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func (c *fakeClock) Elapsed() time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now.Sub(c.base)
}

func sameIntSet(t *testing.T, got []int, want ...int) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("集合长度不符：got=%v want=%v", got, want)
	}
	seen := make(map[int]int, len(got))
	for _, id := range got {
		seen[id]++
	}
	for _, id := range want {
		if seen[id] != 1 {
			t.Fatalf("集合内容不符：got=%v want=%v", got, want)
		}
	}
}

// 功能层：连续多轮 Redeliver 下，每条消息累计重投至多 MaxRedeliver 次，
// 耗尽后进入 Dead，不再产生重投。事故里的“重投 3 轮”在这里被硬性截断。
func TestFunctionalRedeliverCap(t *testing.T) {
	msgs := []Message{
		{ID: 1, Sent: 0},
		{ID: 2, Sent: 0, Acked: true},
		{ID: 3, Sent: 0},
	}
	const timeout = 5

	// 第 1 轮（now=5，恰边界）：两条未确认消息各重投一次。
	if n := Redeliver(msgs, 5, timeout); n != 2 {
		t.Fatalf("第一轮应重投 2 条：%d", n)
	}
	for i := range msgs {
		if msgs[i].ID == 1 || msgs[i].ID == 3 {
			if msgs[i].Redeliveries != 1 || msgs[i].Sent != 5 {
				t.Fatalf("消息 %d 重投状态错误：%+v", msgs[i].ID, msgs[i])
			}
		}
	}

	// 第 2 轮（now=10，距上次重投恰一个超时）：额度已用尽 → 标记 Dead，
	// 实际重投 0 条。
	if n := Redeliver(msgs, 10, timeout); n != 0 {
		t.Fatalf("第二轮不应再重投：%d", n)
	}
	if got := DeadIDs(msgs); len(got) != 2 || got[0] != 1 && got[1] != 3 {
		t.Fatalf("应有 2 条死信：%v", got)
	}

	// 第 3、4 轮：Dead 消息永远跳过，重投计数保持 0。
	for round, now := range []int{15, 100} {
		if n := Redeliver(msgs, now, timeout); n != 0 {
			t.Fatalf("第 %d 轮不应重投：%d", round+3, n)
		}
	}
	for _, m := range msgs {
		if m.ID != 2 && m.Redeliveries > MaxRedeliver {
			t.Fatalf("消息 %d 重投次数 %d 超过上限", m.ID, m.Redeliveries)
		}
	}

	// 迟到确认一条死信消息：Ack 后不再出现在 DeadIDs。
	if err := Ack(msgs, 1); err != nil {
		t.Fatal(err)
	}
	if got := DeadIDs(msgs); len(got) != 1 || got[0] != 3 {
		t.Fatalf("迟到 Ack 后死信列表应为 [3]：%v", got)
	}
}

// 状态机边界：now == deadline 必须触发；差 1ns 不触发；转移与计数逐拍核对。
func TestTrackerBoundaryExact(t *testing.T) {
	clk := newFakeClock()
	var mu sync.Mutex
	var redIDs, deadIDs []int
	tr, err := New(Config{
		Timeout:     5 * time.Second,
		TerminalTTL: 60 * time.Second,
		Clock:       clk,
		OnRedeliver: func(ids []int) {
			mu.Lock()
			redIDs = append(redIDs, ids...)
			mu.Unlock()
		},
		OnDead: func(ids []int) {
			mu.Lock()
			deadIDs = append(deadIDs, ids...)
			mu.Unlock()
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := tr.Track(1); err != nil {
		t.Fatal(err)
	}
	if err := tr.Track(2); err != nil {
		t.Fatal(err)
	}

	clk.Advance(5*time.Second - time.Nanosecond)
	if r := tr.Sweep(clk.Now()); len(r.Redelivered) != 0 || len(r.Dead) != 0 {
		t.Fatalf("边界前 1ns 不应转移：%+v", r)
	}
	if s := tr.Stats(); s.Active != 2 || s.Redelivered != 0 {
		t.Fatalf("边界前计数错误：%+v", s)
	}

	// 恰好在边界：两条都进入唯一一次重投。
	clk.Advance(time.Nanosecond)
	r := tr.Sweep(clk.Now())
	sameIntSet(t, r.Redelivered, 1, 2)
	if len(r.Dead) != 0 {
		t.Fatalf("第一次超时不应死信：%v", r.Dead)
	}
	if s := tr.Stats(); s.Redelivered != 2 || s.Active != 2 {
		t.Fatalf("重投后计数错误：%+v", s)
	}
	mu.Lock()
	sameIntSet(t, redIDs, 1, 2)
	mu.Unlock()

	// id=1 立即确认；id=2 继续。
	if err := tr.Ack(1); err != nil {
		t.Fatal(err)
	}
	if err := tr.Ack(1); err != nil { // 幂等
		t.Fatal(err)
	}
	if s := tr.Stats(); s.Acked != 1 {
		t.Fatalf("重复 Ack 不应重复计数：%+v", s)
	}

	// 推进到重投后的第二个边界（t=10s 恰等截止）：id=2 死信，id=1 不动。
	clk.Advance(5 * time.Second)
	r = tr.Sweep(clk.Now())
	sameIntSet(t, r.Dead, 2)
	if len(r.Redelivered) != 0 {
		t.Fatalf("第二轮不应再有重投：%v", r.Redelivered)
	}
	if s := tr.Stats(); s.Dead != 1 || s.Acked != 1 || s.Active != 0 || s.Terminal != 2 {
		t.Fatalf("死信后计数错误：%+v", s)
	}
	mu.Lock()
	sameIntSet(t, deadIDs, 2)
	if len(redIDs) != 2 {
		t.Fatalf("重投回调应只发生一轮共 2 个 ID：%v", redIDs)
	}
	mu.Unlock()

	// 超过 TerminalTTL（含边界等号）后终态条目被回收，表大小归零。
	clk.Advance(60 * time.Second)
	r = tr.Sweep(clk.Now())
	if r.Pruned != 2 {
		t.Fatalf("应回收 2 条终态记录：%d", r.Pruned)
	}
	if s := tr.Stats(); s.Entries != 0 || s.Pruned != 2 || s.Terminal != 0 {
		t.Fatalf("修剪后状态错误：%+v", s)
	}
}

// Ack 的各种语义：未知 ID、幂等重复、死信后的迟到确认。
func TestTrackerAckSemantics(t *testing.T) {
	tr, err := New(Config{})
	if err != nil {
		t.Fatal(err)
	}
	if err := tr.Track(1); err != nil {
		t.Fatal(err)
	}
	if err := tr.Ack(1); err != nil {
		t.Fatal(err)
	}
	if err := tr.Ack(1); err != nil {
		t.Fatalf("重复 Ack 应幂等成功：%v", err)
	}
	if err := tr.Ack(99); !errors.Is(err, model.ErrNotFound) {
		t.Fatalf("未知 ID 应返回 ErrNotFound，got %v", err)
	}
	if s := tr.Stats(); s.Acked != 1 {
		t.Fatalf("Acked 应只计一次：%+v", s)
	}

	clk := newFakeClock()
	tr2, _ := New(Config{Timeout: time.Second, Clock: clk})
	_ = tr2.Track(2)
	clk.Advance(time.Second)
	_ = tr2.Sweep(clk.Now()) // 唯一重投
	clk.Advance(time.Second)
	_ = tr2.Sweep(clk.Now()) // 死信
	if st, ok := tr2.EntryState(2); !ok || st != stateDead {
		t.Fatalf("id=2 应处于 dead：state=%d ok=%v", st, ok)
	}
	if err := tr2.Ack(2); err != nil {
		t.Fatalf("死信后迟到 Ack 应被接受：%v", err)
	}
	if s := tr2.Stats(); s.Dead != 1 || s.LateAck != 1 || s.Acked != 0 {
		t.Fatalf("迟到 Ack 计数错误：%+v", s)
	}
	if st, _ := tr2.EntryState(2); st != stateDead {
		t.Fatal("死信状态不应被迟到 Ack 翻转，保持死信计数稳定")
	}
}

// 幂等闸门：窗口内去重、TTL 边界过期、同 ID 并发只有一个执行者、容量淘汰。
func TestDedupGate(t *testing.T) {
	clk := newFakeClock()
	d := NewDedup(10*time.Second, 3, clk)

	calls := int32(0)
	work := func() error { atomic.AddInt32(&calls, 1); return nil }

	ran, err := d.Once(1, clk.Now(), work)
	if err != nil || !ran || atomic.LoadInt32(&calls) != 1 {
		t.Fatalf("首次应执行：ran=%v err=%v calls=%d", ran, err, calls)
	}
	ran, _ = d.Once(1, clk.Now(), work)
	if ran || atomic.LoadInt32(&calls) != 1 {
		t.Fatalf("窗口内重复投递不应执行：ran=%v calls=%d", ran, calls)
	}
	if !d.Seen(1, clk.Now()) {
		t.Fatal("窗口内应 Seen")
	}

	// 恰好 TTL 边界：at=0，now=10s，now-at >= ttl → 过期，可再次执行。
	clk.Advance(10 * time.Second)
	if d.Seen(1, clk.Now()) {
		t.Fatal("TTL 边界应视为过期")
	}
	ran, _ = d.Once(1, clk.Now(), work)
	if !ran || atomic.LoadInt32(&calls) != 2 {
		t.Fatalf("过期后应再次执行：ran=%v calls=%d", ran, calls)
	}
	if n := d.Prune(clk.Now()); n != 0 {
		// id=1 刚在 t=10s 被刷新；不应被清。
		t.Fatalf("刚刷新的键不应被 Prune：%d", n)
	}

	// 硬上限：maxKeys=3，加入 4 个不同 ID 后 Len 必须回到 3。
	for id := 2; id <= 4; id++ {
		if _, err := d.Once(id, clk.Now(), nil); err != nil {
			t.Fatal(err)
		}
	}
	if d.Len() > 3 {
		t.Fatalf("幂等集合超过硬上限：Len=%d", d.Len())
	}

	// 同一 ID 50 个并发投递：业务恰好执行 1 次。
	d2 := NewDedup(time.Minute, 1024, nil)
	var wg sync.WaitGroup
	var concurrentCalls int32
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _ = d2.Once(7, time.Now(), func() error {
				atomic.AddInt32(&concurrentCalls, 1)
				return nil
			})
		}()
	}
	wg.Wait()
	if got := atomic.LoadInt32(&concurrentCalls); got != 1 {
		t.Fatalf("同一 ID 并发处理次数=%d，要求 1", got)
	}
}

// 超时边界交错：首次业务仍在执行（Ack 未发出）时扫描触发唯一重投，
// 重投副本被 Dedup 去重并代为 Ack；首次业务最终只执行一次。
func TestProcessorBoundaryRace(t *testing.T) {
	clk := newFakeClock()
	var proc *Processor
	var redeliverRuns int32
	dupWork := func() error { atomic.AddInt32(&redeliverRuns, 1); return nil }

	tr, err := New(Config{
		Timeout: 5 * time.Second,
		Clock:   clk,
		OnRedeliver: func(ids []int) {
			for _, id := range ids {
				if err := proc.Deliver(id, dupWork); err != nil {
					t.Errorf("重投副本处理失败：%v", err)
				}
			}
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	gate := NewDedup(30*time.Second, 1024, clk)
	proc = NewProcessor(tr, gate)

	// Broker 侧登记首次投递（t=0，截止时间 t=5s）。
	if err := tr.Track(1); err != nil {
		t.Fatal(err)
	}

	entered := make(chan struct{})
	release := make(chan struct{})
	var firstRuns int32
	firstWork := func() error {
		atomic.AddInt32(&firstRuns, 1)
		close(entered)
		<-release // 模拟慢业务：越过超时边界仍未完成、未 Ack
		return nil
	}

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		_ = proc.Deliver(1, firstWork)
	}()
	<-entered

	clk.Advance(5 * time.Second)
	r := tr.Sweep(clk.Now())
	if len(r.Redelivered) != 1 || r.Redelivered[0] != 1 {
		t.Fatalf("边界应重投 id=1：%+v", r.Redelivered)
	}
	if got := atomic.LoadInt32(&redeliverRuns); got != 0 {
		t.Fatalf("重投副本的业务被重复执行 %d 次", got)
	}
	if st, ok := tr.EntryState(1); !ok || st != stateAcked {
		t.Fatalf("重投副本应已幂等 Ack：state=%d ok=%v", st, ok)
	}

	close(release)
	wg.Wait()
	if got := atomic.LoadInt32(&firstRuns); got != 1 {
		t.Fatalf("首次业务执行次数=%d，要求恰好 1", got)
	}
	s := tr.Stats()
	if s.Redelivered != 1 || s.Acked != 1 || s.Dead != 0 {
		t.Fatalf("边界交错后计数错误：%+v", s)
	}
}

// 确认与超时并发的大规模计数正确性：
// 2000 个 ID 各自的 Ack 与后台扫描、4 个紧循环并发扫描充分竞争，
// 结束后每个 ID 恰好处于一个终态，重投/死信回调每 ID 至多一次，
// 各类计数与逐 ID 回调记录完全对账。配合 `go test -race` 验证无数据竞争。
func TestConcurrentAckAndTimeoutCounts(t *testing.T) {
	const n = 2000

	var redHits [n + 1]int32
	var deadHits [n + 1]int32

	tr, err := New(Config{
		Timeout:       25 * time.Millisecond,
		SweepInterval: 5 * time.Millisecond,
		TerminalTTL:   time.Hour,
		OnRedeliver: func(ids []int) {
			for _, id := range ids {
				atomic.AddInt32(&redHits[id], 1)
			}
		},
		OnDead: func(ids []int) {
			for _, id := range ids {
				atomic.AddInt32(&deadHits[id], 1)
			}
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	for id := 1; id <= n; id++ {
		if err := tr.Track(id); err != nil {
			t.Fatal(err)
		}
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	runDone := make(chan struct{})
	go func() {
		defer close(runDone)
		tr.Run(ctx)
	}()

	// 每个 ID 一个 Ack goroutine，在 0~60ms 内随机时刻确认，
	// 时间窗覆盖 25ms 首次超时与 50ms 二次超时边界。
	var ackWg sync.WaitGroup
	var ackNotFound int64
	for id := 1; id <= n; id++ {
		ackWg.Add(1)
		go func(id int) {
			defer ackWg.Done()
			time.Sleep(time.Duration(rand.Intn(60)) * time.Millisecond)
			if err := tr.Ack(id); err != nil {
				if errors.Is(err, model.ErrNotFound) {
					atomic.AddInt64(&ackNotFound, 1)
				} else {
					t.Errorf("Ack(%d) 意外错误：%v", id, err)
				}
			}
		}(id)
	}

	// 额外的并发扫描者，制造 Sweep 之间的锁竞争。
	var sweepWg sync.WaitGroup
	stopSweeps := make(chan struct{})
	for k := 0; k < 4; k++ {
		sweepWg.Add(1)
		go func() {
			defer sweepWg.Done()
			for {
				select {
				case <-stopSweeps:
					return
				default:
					tr.Sweep(time.Now())
				}
			}
		}()
	}

	ackWg.Wait()
	close(stopSweeps)
	sweepWg.Wait()
	cancel()
	<-runDone // 后台循环必须干净退出

	// 排空：把尚未终态的条目推进到 acked/dead。
	drainDeadline := time.Now().Add(3 * time.Second)
	for tr.Stats().Active != 0 && time.Now().Before(drainDeadline) {
		tr.Sweep(time.Now())
		time.Sleep(5 * time.Millisecond)
	}
	s := tr.Stats()
	if s.Active != 0 {
		t.Fatalf("排空后仍有活跃条目：%+v", s)
	}
	if ackNotFound != 0 {
		t.Fatalf("保留期内不应有 Ack 找不到条目：%d", ackNotFound)
	}

	// 白盒核对终态分布与计数。
	var nAcked, nDead int64
	tr.mu.Lock()
	for _, e := range tr.entries {
		switch e.state {
		case stateAcked:
			nAcked++
		case stateDead:
			nDead++
		default:
			tr.mu.Unlock()
			t.Fatalf("id=%d 存在非终态 state=%d", e.id, e.state)
		}
	}
	tr.mu.Unlock()

	if nAcked+nDead != n {
		t.Fatalf("终态条目数 %d+%d != %d", nAcked, nDead, n)
	}
	if nAcked != s.Acked || nDead != s.Dead {
		t.Fatalf("状态分布(%d acked,%d dead) 与计数(%d,%d) 不一致",
			nAcked, nDead, s.Acked, s.Dead)
	}

	var redSum, deadSum int64
	for id := 1; id <= n; id++ {
		h := atomic.LoadInt32(&redHits[id])
		d := atomic.LoadInt32(&deadHits[id])
		if h > 1 {
			t.Fatalf("id=%d 被重投回调 %d 次，超过 1 次上限", id, h)
		}
		if d > 1 {
			t.Fatalf("id=%d 死信回调 %d 次", id, d)
		}
		redSum += int64(h)
		deadSum += int64(d)
	}
	if redSum != s.Redelivered {
		t.Fatalf("逐 ID 重投回调合计 %d 与 Redelivered 计数 %d 不符", redSum, s.Redelivered)
	}
	if deadSum != s.Dead {
		t.Fatalf("逐 ID 死信回调合计 %d 与 Dead 计数 %d 不符", deadSum, s.Dead)
	}
}

// 长期运行 + 超时边界：300 个波次、每波 64 条，精确驱动到边界、
// 半确认半死信、再越过 TTL 修剪。每波结束跟踪表必须清空，计数累计精确，
// 验证长期在边界上运行不漂移、不泄漏、不异常。
func TestTimeoutBoundaryLongRunWaves(t *testing.T) {
	clk := newFakeClock()
	tr, err := New(Config{
		Timeout:     time.Second,
		TerminalTTL: 10 * time.Second,
		Clock:       clk,
	})
	if err != nil {
		t.Fatal(err)
	}
	const waves, perWave = 300, 64

	for w := 0; w < waves; w++ {
		ids := make([]int, perWave)
		for j := 0; j < perWave; j++ {
			ids[j] = w*perWave + j + 1
			if err := tr.Track(ids[j]); err != nil {
				t.Fatalf("wave=%d id=%d Track 失败：%v", w, ids[j], err)
			}
		}

		clk.Advance(time.Second) // 恰在第一次超时边界
		r1 := tr.Sweep(clk.Now())
		if len(r1.Redelivered) != perWave {
			t.Fatalf("wave=%d 首次重投数=%d want %d", w, len(r1.Redelivered), perWave)
		}

		for j := 0; j < perWave; j += 2 { // 偶数位立即确认
			if err := tr.Ack(ids[j]); err != nil {
				t.Fatalf("wave=%d ack id=%d：%v", w, ids[j], err)
			}
		}

		clk.Advance(time.Second) // 恰在重投后的第二次边界
		r2 := tr.Sweep(clk.Now())
		if len(r2.Dead) != perWave/2 {
			t.Fatalf("wave=%d 死信数=%d want %d", w, len(r2.Dead), perWave/2)
		}

		clk.Advance(11 * time.Second) // 越过 TerminalTTL
		r3 := tr.Sweep(clk.Now())
		if r3.Pruned != perWave {
			t.Fatalf("wave=%d 修剪数=%d want %d", w, r3.Pruned, perWave)
		}
		if s := tr.Stats(); s.Entries != 0 {
			t.Fatalf("wave=%d 结束后表条目=%d，应被 TTL 全部回收", w, s.Entries)
		}
	}

	s := tr.Stats()
	want := int64(waves * perWave)
	if s.Tracked != want || s.Redelivered != want {
		t.Fatalf("累计 Tracked=%d Redelivered=%d want %d", s.Tracked, s.Redelivered, want)
	}
	if s.Acked != want/2 || s.Dead != want/2 || s.Pruned != want {
		t.Fatalf("累计计数错误：%+v（want Acked=%d Dead=%d Pruned=%d）",
			s, want/2, want/2, want)
	}
}

// 真实时钟端到端延迟：1200 条同时超时，后台循环 + 锁外回调 + 消费者幂等链路，
// 测量“首次投递 → 重投回调”的墙钟延迟，硬验收 ≤10s；并核对每 ID 恰好
// 重投一次、业务处理一次。
func TestRealTimeRedeliveryLatency(t *testing.T) {
	const n = 1200
	var redHits [n + 1]int32
	var processed [n + 1]int32
	var redispatchTotal int64
	var maxLatencyNs int64
	sentNs := make([]int64, n+1)

	gate := NewDedup(10*time.Second, 1<<16, SystemClock{})
	var proc *Processor // 先声明，回调在 New 返回后的 Start 阶段才触发
	tr, err := New(Config{
		Timeout:       500 * time.Millisecond,
		SweepInterval: 10 * time.Millisecond,
		Clock:         SystemClock{},
		OnRedeliver: func(ids []int) {
			nowNs := time.Now().UnixNano()
			for _, id := range ids {
				atomic.AddInt32(&redHits[id], 1)
				if d := nowNs - sentNs[id]; d > atomic.LoadInt64(&maxLatencyNs) {
					atomic.StoreInt64(&maxLatencyNs, d)
				}
			}
			atomic.AddInt64(&redispatchTotal, int64(len(ids)))
			// 重投副本进入消费者链路；此前没有首次处理记录，故这里执行业务一次。
			for _, id := range ids {
				_ = proc.Deliver(id, func() error {
					atomic.AddInt32(&processed[id], 1)
					return nil
				})
			}
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	proc = NewProcessor(tr, gate)
	tr.Start()
	t.Cleanup(tr.Close)

	for id := 1; id <= n; id++ {
		sentNs[id] = time.Now().UnixNano()
		if err := tr.Track(id); err != nil {
			t.Fatal(err)
		}
	}

	deadline := time.Now().Add(15 * time.Second)
	for atomic.LoadInt64(&redispatchTotal) < n && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	tr.Close() // 立即停止后台扫描，避免进入第二轮超时

	if got := atomic.LoadInt64(&redispatchTotal); got != n {
		t.Fatalf("重投总数=%d want %d（可能调度延迟或循环异常）", got, n)
	}
	maxLat := time.Duration(atomic.LoadInt64(&maxLatencyNs))
	t.Logf("1200 条真实时钟场景：最大重投延迟=%v（硬上限 10s）", maxLat)
	if maxLat > 10*time.Second {
		t.Fatalf("最大重投延迟 %v 超过 10s 要求", maxLat)
	}

	for id := 1; id <= n; id++ {
		if h := atomic.LoadInt32(&redHits[id]); h != 1 {
			t.Fatalf("id=%d 重投次数=%d，要求至多/恰好 1", id, h)
		}
		if p := atomic.LoadInt32(&processed[id]); p != 1 {
			t.Fatalf("id=%d 业务处理次数=%d，要求 0 重复", id, p)
		}
	}
}

// 默认生产配置（Timeout=DefaultTimeout=5s、SweepInterval=100ms）下，
// 1200 条同时超时消息的真实重投延迟必须落在 10s 预算内。
// 预期约 5.1s（一个超时周期 + 最多一个扫描周期），相对事故中劣化到 80s
// 的多轮扫描有数量级改善。
func TestDefaultConfigRedeliveryWithin10s(t *testing.T) {
	if raceEnabled {
		t.Skip("race 构建下调度抖动较大，默认配置的绝对延迟观测在普通构建下进行")
	}
	const n = 1200
	var redispatchTotal int64
	var maxLatencyNs, maxLagNs int64
	sentNs := make([]int64, n+1)
	deadlineNs := make([]int64, n+1)

	tr, err := New(Config{
		OnRedeliver: func(ids []int) {
			nowNs := time.Now().UnixNano()
			for _, id := range ids {
				atomic.AddInt64(&redispatchTotal, 1)
				if d := nowNs - sentNs[id]; d > atomic.LoadInt64(&maxLatencyNs) {
					atomic.StoreInt64(&maxLatencyNs, d)
				}
				if lag := nowNs - deadlineNs[id]; lag > atomic.LoadInt64(&maxLagNs) {
					atomic.StoreInt64(&maxLagNs, lag)
				}
			}
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if tr.cfg.Timeout != DefaultTimeout || tr.cfg.SweepInterval != DefaultSweepInterval {
		t.Fatalf("默认参数被改写：timeout=%v interval=%v", tr.cfg.Timeout, tr.cfg.SweepInterval)
	}
	tr.Start()
	t.Cleanup(tr.Close)

	for id := 1; id <= n; id++ {
		now := time.Now()
		sentNs[id] = now.UnixNano()
		deadlineNs[id] = now.Add(DefaultTimeout).UnixNano()
		if err := tr.Track(id); err != nil {
			t.Fatal(err)
		}
	}

	deadline := time.Now().Add(15 * time.Second)
	for atomic.LoadInt64(&redispatchTotal) < n && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	tr.Close()

	if got := atomic.LoadInt64(&redispatchTotal); got != n {
		t.Fatalf("默认配置下重投数=%d want %d", got, n)
	}
	maxLat := time.Duration(atomic.LoadInt64(&maxLatencyNs))
	maxLag := time.Duration(atomic.LoadInt64(&maxLagNs))
	t.Logf("默认配置 1200 条：最大首投→重投延迟=%v（预算 10s），"+
		"相对 5s 超时边界的最大发现/派发滞后=%v（扫描周期 %v）",
		maxLat, maxLag, DefaultSweepInterval)
	if maxLat > 10*time.Second {
		t.Fatalf("默认配置最大重投延迟 %v 超过 10s", maxLat)
	}
	// 滞后上界只用于捕捉扫描循环停摆；共享机器高负载下留足余量，
	// 真正的验收口径是上面的 10s 总延迟与重投条数完整。
	if maxLag > 5*time.Second {
		t.Fatalf("超时边界后的扫描/派发滞后 %v 异常偏大", maxLag)
	}
}

// 配置校验与容量上限。
func TestConfigValidationAndCapacity(t *testing.T) {
	if _, err := New(Config{Timeout: -1}); !errors.Is(err, model.ErrBadOption) {
		t.Fatalf("负超时应报 ErrBadOption：%v", err)
	}
	if _, err := New(Config{SweepInterval: -time.Second}); !errors.Is(err, model.ErrBadOption) {
		t.Fatalf("负扫描周期应报 ErrBadOption：%v", err)
	}
	tr, err := New(Config{MaxPending: 2})
	if err != nil {
		t.Fatal(err)
	}
	if err := tr.Track(1); err != nil {
		t.Fatal(err)
	}
	if err := tr.Track(2); err != nil {
		t.Fatal(err)
	}
	if err := tr.Track(1); !errors.Is(err, model.ErrConflict) {
		t.Fatalf("重复登记应报 ErrConflict：%v", err)
	}
	if err := tr.Track(3); !errors.Is(err, model.ErrFull) {
		t.Fatalf("超容量应报 ErrFull：%v", err)
	}
}

// 扫描本身是 O(活跃条目) 的线性常数开销；基准用于证明扫描成本不随
// 重投轮次放大。`go test -bench=BenchmarkSweep -run=^$` 可运行。
func BenchmarkSweepScan1200(b *testing.B) {
	clk := newFakeClock()
	tr, _ := New(Config{Timeout: time.Hour, Clock: clk})
	for id := 1; id <= 1200; id++ {
		_ = tr.Track(id)
	}
	now := clk.Now() // 截止时间都在 1h 后，纯扫描无转移
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = tr.Sweep(now)
	}
}

func BenchmarkSweepScan100000(b *testing.B) {
	clk := newFakeClock()
	tr, _ := New(Config{Timeout: time.Hour, MaxPending: 1 << 20, Clock: clk})
	for id := 1; id <= 100000; id++ {
		_ = tr.Track(id)
	}
	now := clk.Now()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = tr.Sweep(now)
	}
}
