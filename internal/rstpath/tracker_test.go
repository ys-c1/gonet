package rstpath

import (
	"errors"
	"runtime"
	"sync"
	"testing"
	"time"

	"gonet/internal/model"
)

// raceEnabled 由 -race 构建设置，用于跳过对单次计时敏感的断言。
var raceEnabled bool

// 事故主场景：重置时缓冲里还有 120KiB 未发数据，已发出 80KiB，
// 剩下 40KiB 必须计入 Discarded——既不能静默消失，也不能留在 Pending。
func TestResetDiscardsPendingCounted(t *testing.T) {
	tr := NewTracker()
	const buffered = 120 << 10
	const sent = 80 << 10
	const dropped = buffered - sent

	id, err := tr.Open(buffered)
	if err != nil {
		t.Fatal(err)
	}
	if err := tr.Send(id, sent); err != nil {
		t.Fatal(err)
	}

	n, err := tr.Reset(id)
	if err != nil {
		t.Fatal(err)
	}
	if n != dropped {
		t.Fatalf("应丢弃 %d 字节，实际 %d", dropped, n)
	}

	st := tr.Stats()
	if st.Discarded != dropped {
		t.Fatalf("丢弃字节应可统计：got %d want %d", st.Discarded, dropped)
	}
	if st.Sent != sent || st.Pending != 0 || st.Handles != 0 {
		t.Fatalf("重置后账目不对：sent=%d pending=%d handles=%d", st.Sent, st.Pending, st.Handles)
	}
	if st.Unaccounted != 0 {
		t.Fatalf("字节账目有缺口：%d", st.Unaccounted)
	}
	if !tr.Consistent() {
		t.Fatal("重置后账目应自洽")
	}
	if tr.Leaked() != 0 {
		t.Fatal("重置后不得留下句柄")
	}
}

// 1200 个句柄全部重置后必须归零：没有泄漏，且每个句柄的待发字节都计入丢弃。
func TestResetReclaims1200Handles(t *testing.T) {
	tr := NewTracker()
	const conns = 1200
	const perConn = 3 << 10

	ids := make([]int, 0, conns)
	for i := 0; i < conns; i++ {
		id, err := tr.Open(perConn)
		if err != nil {
			t.Fatalf("第 %d 条连接登记失败：%v", i, err)
		}
		ids = append(ids, id)
	}
	if tr.Handles() != conns {
		t.Fatalf("登记后句柄数应为 %d：%d", conns, tr.Handles())
	}

	var total int
	for _, id := range ids {
		n, err := tr.Reset(id)
		if err != nil {
			t.Fatalf("重置 %d 失败：%v", id, err)
		}
		total += n
	}

	if tr.Handles() != 0 || tr.Leaked() != 0 {
		t.Fatalf("句柄泄漏：handles=%d leaked=%d", tr.Handles(), tr.Leaked())
	}
	if int(tr.DiscardedBytes()) != total || total != conns*perConn {
		t.Fatalf("丢弃字节不一致：discarded=%d returned=%d want=%d",
			tr.DiscardedBytes(), total, conns*perConn)
	}
	st := tr.Stats()
	if st.Resets != conns {
		t.Fatalf("重置计数应为 %d：%d", conns, st.Resets)
	}
	if st.Unaccounted != 0 || !tr.Consistent() {
		t.Fatalf("账目不自洽：unaccounted=%d", st.Unaccounted)
	}
}

// 重置是 O(1) 记账加摘链，单次必须在 1ms 以内。
// -race 下调度抖动会污染单次计时，只校验总耗时（见 race_test.go）。
func TestResetLatencyWithinBudget(t *testing.T) {
	tr := NewTracker()
	const conns = 1200
	const perConn = 4 << 10
	ids := make([]int, 0, conns)
	for i := 0; i < conns; i++ {
		id, err := tr.Open(perConn)
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}

	begin := time.Now()
	for _, id := range ids {
		if _, err := tr.Reset(id); err != nil {
			t.Fatal(err)
		}
	}
	elapsed := time.Since(begin)

	st := tr.Stats()
	if !raceEnabled && st.MaxReset >= ResetBudget {
		t.Fatalf("单次重置 %v，超过 1ms 预算", st.MaxReset)
	}
	// 1200 次重置的总耗时也应远低于“每次 1ms”的上限，防止逐次逼近预算。
	if elapsed >= conns*ResetBudget {
		t.Fatalf("1200 次重置共 %v，超过预算", elapsed)
	}
}

// 句柄记账与待发缓冲合计不得越过 64MiB 预算；越界请求明确返回 ErrFull。
func TestMemoryWithinBudget(t *testing.T) {
	// 定长开销口径：1200 条连接只占 75KiB。
	if got := MemoryBytes(1200); got != 1200*HandleBytes {
		t.Fatalf("1200 条连接记账应为 %d：%d", 1200*HandleBytes, got)
	}
	if MemoryBytes(1200) > MemoryBudgetBytes {
		t.Fatal("1200 条连接记账超预算")
	}
	if MaxConns() != int(MemoryBudgetBytes/HandleBytes) {
		t.Fatalf("零缓冲容量口径不对：%d", MaxConns())
	}

	// 预算按句柄定长开销 + 待发字节共同计算：
	// 恰好容纳一个句柄与其 1024 字节缓冲，再多一个句柄都不行。
	tr := newTracker(HandleBytes + 1024)
	if _, err := tr.Open(1024); err != nil {
		t.Fatalf("恰好用满预算应成功：%v", err)
	}
	if _, err := tr.Open(0); !errors.Is(err, model.ErrFull) {
		t.Fatalf("第二个句柄应超预算：%v", err)
	}
	if err := tr.Write(0, 1); !errors.Is(err, model.ErrFull) {
		t.Fatalf("追加字节应超预算：%v", err)
	}
	// 预算用满时发送再写入不突破上限。
	if err := tr.Send(0, 512); err != nil {
		t.Fatal(err)
	}
	if err := tr.Write(0, 512); err != nil {
		t.Fatalf("发出后腾出的预算应可写回：%v", err)
	}
	if !tr.Consistent() {
		t.Fatal("预算内账目应自洽")
	}

	// 实际堆增量：几千个句柄的记账开销必须远低于 64MiB。
	big := NewTracker()
	runtime.GC()
	var m0, m1 runtime.MemStats
	runtime.ReadMemStats(&m0)
	const n = 5000
	for i := 0; i < n; i++ {
		if _, err := big.Open(1 << 10); err != nil {
			t.Fatalf("第 %d 个句柄登记失败：%v", i, err)
		}
	}
	runtime.ReadMemStats(&m1)
	delta := int64(m1.HeapAlloc) - int64(m0.HeapAlloc)
	if delta < 0 {
		delta = 0
	}
	if delta > MemoryBudgetBytes {
		t.Fatalf("堆增量 %d 字节超过 64MiB", delta)
	}
}

// 并发重置：每个协程观测到的句柄数一致——任意快照都自洽、句柄数单调不增，
// 结束后归零，丢弃字节之和等于各句柄待发字节之和。
func TestConcurrentResetConsistent(t *testing.T) {
	tr := NewTracker()
	const conns = 1200
	const perConn = 100

	ids := make([]int, 0, conns)
	for i := 0; i < conns; i++ {
		id, err := tr.Open(perConn)
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}

	// 观察者持续读快照：任何快照都必须守恒，且句柄数不会回升。
	stop := make(chan struct{})
	var obsWG sync.WaitGroup
	obsWG.Add(1)
	go func() {
		defer obsWG.Done()
		last := tr.Handles()
		for {
			select {
			case <-stop:
				return
			default:
			}
			st := tr.Stats()
			if st.Unaccounted != 0 {
				t.Errorf("并发重置观测到账目缺口：%d", st.Unaccounted)
				return
			}
			if st.Handles > last {
				t.Errorf("句柄数不应回升：%d -> %d", last, st.Handles)
				return
			}
			if st.Handles < 0 || st.Pending < 0 || st.Discarded < 0 {
				t.Errorf("观测到负数：%+v", st)
				return
			}
			last = st.Handles
		}
	}()

	var wg sync.WaitGroup
	var mu sync.Mutex
	var sum int
	errs := make(chan error, 2*conns)
	for _, id := range ids {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			n, err := tr.Reset(id)
			if err != nil {
				errs <- err
				return
			}
			mu.Lock()
			sum += n
			mu.Unlock()
			// 每个协程重置完成后都读一次快照，此时该句柄必须已不可见。
			if _, err := tr.Pending(id); !errors.Is(err, model.ErrNotFound) {
				errs <- err
			}
		}(id)
	}
	wg.Wait()
	close(stop)
	obsWG.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("并发重置出错：%v", err)
	}

	st := tr.Stats()
	if st.Handles != 0 || tr.Leaked() != 0 {
		t.Fatalf("并发重置后句柄泄漏：handles=%d leaked=%d", st.Handles, tr.Leaked())
	}
	if st.Resets != conns {
		t.Fatalf("重置次数应为 %d：%d", conns, st.Resets)
	}
	if sum != conns*perConn || int(st.Discarded) != sum {
		t.Fatalf("丢弃字节不一致：sum=%d discarded=%d want=%d", sum, st.Discarded, conns*perConn)
	}
	if st.Unaccounted != 0 || !tr.Consistent() {
		t.Fatalf("结束后账目不自洽：%+v", st)
	}
	if got := tr.Handles(); got != 0 {
		t.Fatalf("所有协程完成后句柄数应为 0：%d", got)
	}
}

// 缓冲长度为 0 的边界：重置成功、丢弃 0 字节、句柄照常回收，
// 不因 0 被误判成“没有待发数据 = 无需重置”。
func TestResetEmptyBufferBoundary(t *testing.T) {
	tr := NewTracker()
	id, err := tr.Open(0)
	if err != nil {
		t.Fatal(err)
	}
	if p, err := tr.Pending(id); err != nil || p != 0 {
		t.Fatalf("空缓冲待发应为 0：%d %v", p, err)
	}

	n, err := tr.Reset(id)
	if err != nil {
		t.Fatalf("空缓冲重置不应报错：%v", err)
	}
	if n != 0 {
		t.Fatalf("空缓冲应丢弃 0 字节：%d", n)
	}
	if tr.Handles() != 0 {
		t.Fatalf("空缓冲重置也必须回收句柄：%d", tr.Handles())
	}
	st := tr.Stats()
	if st.Discarded != 0 || st.Resets != 1 || st.Unaccounted != 0 {
		t.Fatalf("空缓冲重置后账目不对：%+v", st)
	}

	// 先发完再重置：同样走 0 字节丢弃路径，句柄回收不受影响。
	id2, err := tr.Open(0)
	if err != nil {
		t.Fatal(err)
	}
	if err := tr.Write(id2, 512); err != nil {
		t.Fatal(err)
	}
	if err := tr.Send(id2, 512); err != nil {
		t.Fatal(err)
	}
	if n, err := tr.Reset(id2); err != nil || n != 0 {
		t.Fatalf("发完再重置应丢弃 0：%d %v", n, err)
	}
	if tr.Handles() != 0 || tr.Leaked() != 0 {
		t.Fatalf("句柄未回收：handles=%d leaked=%d", tr.Handles(), tr.Leaked())
	}
	if st := tr.Stats(); st.Unaccounted != 0 || st.Sent != 512 {
		t.Fatalf("发完再重置账目不对：%+v", st)
	}
}

// 重复重置同一句柄：第二次返回 ErrNotFound，且不重复记丢弃、不重复计重置。
func TestResetIdempotent(t *testing.T) {
	tr := NewTracker()
	id, err := tr.Open(4096)
	if err != nil {
		t.Fatal(err)
	}
	if n, err := tr.Reset(id); err != nil || n != 4096 {
		t.Fatalf("首次重置：%d %v", n, err)
	}
	if n, err := tr.Reset(id); !errors.Is(err, model.ErrNotFound) || n != 0 {
		t.Fatalf("重复重置应 ErrNotFound 且不记账：%d %v", n, err)
	}
	st := tr.Stats()
	if st.Discarded != 4096 || st.Resets != 1 {
		t.Fatalf("重复重置被重复记账：discarded=%d resets=%d", st.Discarded, st.Resets)
	}

	// 已重置的句柄不能再写入或发送。
	if err := tr.Write(id, 1); !errors.Is(err, model.ErrNotFound) {
		t.Fatalf("重置后写入应 ErrNotFound：%v", err)
	}
	if err := tr.Send(id, 1); !errors.Is(err, model.ErrNotFound) {
		t.Fatalf("重置后发送应 ErrNotFound：%v", err)
	}
}

// 写入/发送/重置并发竞争：每个字节要么发出、要么随重置计入丢弃，
// 不会出现“成功写入后凭空消失”的静默丢弃。
func TestConcurrentWriteSendReset(t *testing.T) {
	tr := NewTracker()
	const conns = 240
	const perConn = 64
	ids := make([]int, 0, conns)
	for i := 0; i < conns; i++ {
		id, err := tr.Open(0)
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}

	var wg sync.WaitGroup
	for _, id := range ids {
		wg.Add(2)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < perConn; i++ {
				if err := tr.Write(id, 1); err != nil && !errors.Is(err, model.ErrNotFound) {
					t.Errorf("写入出现意外错误：%v", err)
					return
				}
			}
		}(id)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < perConn; i++ {
				if err := tr.Send(id, 1); err != nil && !errors.Is(err, model.ErrNotFound) && !errors.Is(err, model.ErrFull) {
					t.Errorf("发送出现意外错误：%v", err)
					return
				}
			}
		}(id)
	}
	// 重置穿插在读写中间，制造竞争。
	for _, id := range ids {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			time.Sleep(time.Microsecond)
			if _, err := tr.Reset(id); err != nil && !errors.Is(err, model.ErrNotFound) {
				t.Errorf("重置出现意外错误：%v", err)
			}
		}(id)
	}
	wg.Wait()

	st := tr.Stats()
	if st.Unaccounted != 0 {
		t.Fatalf("并发写/发/重置后字节账目有缺口：%d", st.Unaccounted)
	}
	if st.Handles != 0 || tr.Leaked() != 0 {
		t.Fatalf("句柄泄漏：handles=%d leaked=%d", st.Handles, tr.Leaked())
	}
	if st.Accepted != st.Sent+st.Discarded+st.Pending {
		t.Fatalf("字节不守恒：%+v", st)
	}
	if !tr.Consistent() {
		t.Fatal("并发竞争后账目不自洽")
	}
}

// 非法入参：负数与非法的待发字节被明确拒绝，不改变账目。
func TestTrackerBadInput(t *testing.T) {
	tr := NewTracker()
	if _, err := tr.Open(-1); !errors.Is(err, model.ErrBadOption) {
		t.Fatalf("负缓冲应报 ErrBadOption：%v", err)
	}
	id, err := tr.Open(0)
	if err != nil {
		t.Fatal(err)
	}
	if err := tr.Write(id, -1); !errors.Is(err, model.ErrBadOption) {
		t.Fatalf("负写入应报 ErrBadOption：%v", err)
	}
	if err := tr.Send(id, -1); !errors.Is(err, model.ErrBadOption) {
		t.Fatalf("负发送应报 ErrBadOption：%v", err)
	}
	if _, err := tr.Pending(id + 1); !errors.Is(err, model.ErrNotFound) {
		t.Fatalf("未知句柄应报 ErrNotFound：%v", err)
	}
	if st := tr.Stats(); st.Unaccounted != 0 || st.Accepted != 0 || !tr.Consistent() {
		t.Fatalf("非法入参不应改变账目：%+v", st)
	}
}
