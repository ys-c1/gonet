package metrics

import (
	"runtime"
	"sync"
	"testing"
	"time"
)

func TestMetrics(t *testing.T) {
	c := Counter{Accepted: 100, Closed: 60, Reset: 10, Failed: 20}
	if Open(c) != 30 {
		t.Fatalf("打开数应为 30：%d", Open(c))
	}
	if r := SuccessRate(c); r < 0.83 || r > 0.84 {
		t.Fatalf("成功率不对：%v", r)
	}
	if Mismatch(c) {
		t.Fatal("不应判不自洽")
	}
	if !Mismatch(Counter{Accepted: 10, Closed: 12}) {
		t.Fatal("关闭多于接受应判不自洽")
	}
	if Open(Counter{Accepted: 1, Closed: 5}) != 0 {
		t.Fatal("负数应截断为 0")
	}
}

// TestTrackerLifecycle 基本生命周期：打开数是 live 集合大小，快照恒自洽。
func TestTrackerLifecycle(t *testing.T) {
	tr := NewTracker()
	const n = 1800
	for i := int64(1); i <= n; i++ {
		tr.Apply(Event{ID: i, Type: EventAccept})
	}
	if got := tr.Open(); got != n {
		t.Fatalf("打开数应为 %d，实际 %d", n, got)
	}
	// 关掉 600 条（其中一半是 RST）
	for i := int64(1); i <= 300; i++ {
		tr.Apply(Event{ID: i, Type: EventClose})
	}
	for i := int64(301); i <= 600; i++ {
		tr.Apply(Event{ID: i, Type: EventReset})
	}
	if got := tr.Open(); got != 1200 {
		t.Fatalf("关闭后打开数应为 1200，实际 %d", got)
	}
	c := tr.Snapshot()
	if c.Accepted != 1800 || c.Closed != 300 || c.Reset != 300 {
		t.Fatalf("累计计数不对：%+v", c)
	}
	if c.Closed+c.Reset+tr.Open() != c.Accepted {
		t.Fatalf("口径不自洽：%+v open=%d", c, tr.Open())
	}
	if Mismatch(c) {
		t.Fatal("追踪器产出的快照不应判不自洽")
	}
}

// TestDuplicateCloseIdempotent 复现线上事故：每条连接被多条路径重复关闭，
// 重复事件必须被幂等丢弃，关闭数和打开数都不能多算。
func TestDuplicateCloseIdempotent(t *testing.T) {
	tr := NewTracker()
	const n = 1800
	for i := int64(1); i <= n; i++ {
		tr.Apply(Event{ID: i, Type: EventAccept})
	}
	// 1200 条连接各发 3 次 Close（正常关闭 + 超时路径 + 回收路径重复上报）
	for round := 0; round < 3; round++ {
		for i := int64(1); i <= 1200; i++ {
			tr.Apply(Event{ID: i, Type: EventClose})
		}
	}
	// 再混入针对已关闭连接的 RST 与乱序事件
	for i := int64(1); i <= 1200; i++ {
		tr.Apply(Event{ID: i, Type: EventReset})
	}
	for i := int64(1); i <= 100; i++ {
		tr.Apply(Event{ID: i, Type: EventClose})
	}

	c := tr.Snapshot()
	if c.Closed != 1200 {
		t.Fatalf("重复关闭被多算：closed=%d，应为 1200", c.Closed)
	}
	if c.Reset != 0 {
		t.Fatalf("已关闭连接的 RST 不应计数：reset=%d", c.Reset)
	}
	if got := tr.Open(); got != 600 {
		t.Fatalf("打开数应为 600，实际 %d（偏差 %.2f%%）", got, float64(got-600)/600*100)
	}
	// 每分钟关闭量同样只算一次
	if got := tr.ClosesPerMinute(); got != 1200 {
		t.Fatalf("每分钟关闭数应为 1200，实际 %d", got)
	}
}

// TestSuccessRateDenominator 失败尝试必须按 ID 去重后进入成功率分母。
func TestSuccessRate(t *testing.T) {
	tr := NewTracker()
	// 93 次成功
	for i := int64(1); i <= 93; i++ {
		tr.Apply(Event{ID: i, Type: EventAccept})
	}
	// 7 次失败尝试，其中 2 次被重复上报
	for i := int64(101); i <= 107; i++ {
		tr.Apply(Event{ID: i, Type: EventFail})
	}
	tr.Apply(Event{ID: 101, Type: EventFail})
	tr.Apply(Event{ID: 102, Type: EventFail})
	// 非法事件与零 ID 一律忽略
	tr.Apply(Event{ID: 0, Type: EventAccept})
	tr.Apply(Event{ID: 999, Type: EventType(0)})

	if got := tr.SuccessRate(); got != 0.93 {
		t.Fatalf("成功率应为 0.93，实际 %.4f", got)
	}
	// 失败后重试成功：不再占用 live，成功数与失败数各自只算一次
	tr.Apply(Event{ID: 101, Type: EventAccept})
	if got := tr.SuccessRate(); got != 0.94 {
		t.Fatalf("重试成功后成功率应为 0.94，实际 %.4f", got)
	}
	if got := tr.Open(); got != 94 {
		t.Fatalf("打开数应为 94，实际 %d", got)
	}
}

// TestConcurrentConsistency 并发更新下观测到的打开数与真实 live 集合一致。
func TestConcurrentConsistency(t *testing.T) {
	tr := NewTracker()
	const workers = 8
	const perWorker = 10000 // 共 80000 条连接

	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(base int64) {
			defer wg.Done()
			for i := base; i < base+perWorker; i++ {
				id := i + 1
				tr.Apply(Event{ID: id, Type: EventAccept})
				// 约一半连接立即关闭，且每条都重复上报一次
				if id%2 == 0 {
					tr.Apply(Event{ID: id, Type: EventClose})
					tr.Apply(Event{ID: id, Type: EventClose})
				}
			}
		}(int64(w * perWorker))
	}

	// 更新进行中并发读取：任何瞬间读值都不得超过已接受总数、不得为负
	stop := make(chan struct{})
	var readerWg sync.WaitGroup
	readerWg.Add(1)
	go func() {
		defer readerWg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				if o := tr.Open(); o < 0 || o > workers*perWorker {
					t.Errorf("并发读取到越界打开数 %d", o)
					return
				}
			}
		}
	}()

	wg.Wait()
	close(stop)
	readerWg.Wait()

	if got := tr.Open(); got != workers*perWorker/2 {
		t.Fatalf("并发结束后打开数应为 %d，实际 %d", workers*perWorker/2, got)
	}
	c := tr.Snapshot()
	if c.Accepted != workers*perWorker || c.Closed != workers*perWorker/2 || c.Reset != 0 {
		t.Fatalf("并发累计计数不对：%+v", c)
	}
	if c.Closed+c.Reset+tr.Open() != c.Accepted {
		t.Fatalf("并发口径不自洽：%+v", c)
	}
}

// TestClosePeakBoundary 关闭高峰边界：瞬时大量重复关闭不退化、不漏算不多算。
func TestClosePeakBoundary(t *testing.T) {
	tr := NewTracker()
	const peak = 50000
	for i := int64(1); i <= peak; i++ {
		tr.Apply(Event{ID: i, Type: EventAccept})
	}
	// 高峰：每条连接同时收到 Close + Reset + 再 Close
	for i := int64(1); i <= peak; i++ {
		tr.Apply(Event{ID: i, Type: EventClose})
		tr.Apply(Event{ID: i, Type: EventReset})
		tr.Apply(Event{ID: i, Type: EventClose})
	}
	if got := tr.Open(); got != 0 {
		t.Fatalf("高峰后打开数应为 0，实际 %d", got)
	}
	c := tr.Snapshot()
	if c.Closed != peak {
		t.Fatalf("高峰关闭数应为 %d，实际 %d（多算 %d）", peak, c.Closed, c.Closed-peak)
	}
	if got := tr.ClosesPerMinute(); got != peak {
		t.Fatalf("高峰每分钟关闭数应为 %d，实际 %d", peak, got)
	}
}

// TestClosesPerMinuteWindow 60 秒滑动窗口：槽位复用后旧数据自然淘汰。
func TestClosesPerMinuteWindow(t *testing.T) {
	base := time.Unix(1_000_000, 0)
	cur := base
	tr := NewTracker()
	tr.now = func() time.Time { return cur }

	openAt := func(id int64) {
		tr.ApplyAt(Event{ID: id, Type: EventAccept}, base)
	}
	closeAt := func(sec int64, id int64) {
		openAt(id)
		tr.ApplyAt(Event{ID: id, Type: EventClose}, base.Add(time.Duration(sec)*time.Second))
	}
	at := func(nowSec int64, want int) {
		t.Helper()
		cur = base.Add(time.Duration(nowSec) * time.Second)
		if got := tr.ClosesPerMinute(); got != want {
			t.Fatalf("now=%ds 窗口内关闭数应为 %d，实际 %d", nowSec, want, got)
		}
	}

	closeAt(0, 1)
	closeAt(10, 2)
	closeAt(30, 3)
	closeAt(59, 4)
	at(59, 4)  // 0,10,30,59 均在 (now-60, now] 内
	at(60, 3)  // 0 秒那次恰好落在 60 秒边界外
	closeAt(60, 5)
	closeAt(61, 6)
	at(61, 5)  // 10,30,59,60,61
	at(120, 1) // 仅剩 61
	at(121, 0)

	// 槽位被 60 秒后的新事件复用：新计数只代表新一轮事件，旧数据不得累加
	closeAt(120, 7)
	at(120, 2) // sec61 + sec120；sec60 的残留槽已被事件 7 覆盖
	at(121, 1) // 只剩 sec120；若旧槽位累加而非重置，这里会读到 2
}

// TestTrackerMemory 10 万并发连接下追踪器内存控制在 16MB 内。
func TestTrackerMemory(t *testing.T) {
	const n = 100_000
	tr := NewTracker()
	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)

	for i := int64(1); i <= n; i++ {
		tr.Apply(Event{ID: i, Type: EventAccept})
	}
	runtime.GC()
	var after runtime.MemStats
	runtime.ReadMemStats(&after)

	grow := after.HeapAlloc - before.HeapAlloc
	const limit = 16 << 20
	if grow >= limit {
		t.Fatalf("10 万连接内存增长 %d 字节，超过 16MB 上限", grow)
	}
	if tr.Open() != n {
		t.Fatalf("打开数应为 %d，实际 %d", n, tr.Open())
	}
	t.Logf("10 万连接内存增长 %.2f MB（上限 16MB）", float64(grow)/(1<<20))
}
