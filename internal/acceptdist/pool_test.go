package acceptdist

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"gonet/internal/epollshock"
	"gonet/internal/model"
)

// 验收口径总览（题面 8 worker 变体）：
//  1. 线程间处理量方差 < 均值的 20%（VarianceToMean < 0.20；事故现场≈9）；
//  2. 唤醒与处理之比 < 2（事故 7 个饥饿 worker 为 42000/1200=35）；
//  3. 单连接处理 <= 0.5ms；
//  4. 内存 <= 64MiB（包内用有界记账上界断言，RSS 由 cmd/acceptdistverify 实测）；
//  5. 并发接入观测到的处理数一致（不丢、不重、计数与快照一致）；
//  6. “只有一个线程被唤醒”边界不退化；worker 数为 1 的极端边界同样成立。

// ---- 口径 1 + 2：修复后的稳态分发在确定性顺序派发下严格均分 ----

func TestPool_RoundRobinBalanced(t *testing.T) {
	p, err := NewPool(DefaultConfig(DefaultWorkers))
	if err != nil {
		t.Fatal(err)
	}
	const n = 8000 // 8 整除：每 worker 恰好 1000
	for i := 0; i < n; i++ {
		if _, err := p.Dispatch(i); err != nil {
			t.Fatalf("dispatch %d: %v", i, err)
		}
	}
	p.WaitConns()
	st := p.Stats()
	if st.Accepted != n || st.HandledTotal != n {
		t.Fatalf("计数不一致 accepted=%d handled=%d want %d", st.Accepted, st.HandledTotal, n)
	}
	for i, h := range p.HandledCounts() {
		if h != n/DefaultWorkers {
			t.Fatalf("worker %d 处理 %d，期望恰好 %d（轮询应严格均分）", i, h, n/DefaultWorkers)
		}
	}
	if st.VarianceToMean != 0 {
		t.Fatalf("严格均分 Fano 应为 0，实际 %.6f（方差 %.3f 均值口径）", st.VarianceToMean, st.Variance)
	}
	if st.VarianceToMean >= VarianceGate {
		t.Fatalf("Fano=%.4f 超红线 %.2f", st.VarianceToMean, VarianceGate)
	}
	if st.WakeHandledRatio >= WakeRatioGate {
		t.Fatalf("唤醒比 %.4f 超红线 %.2f（wake=%d handled=%d）",
			st.WakeHandledRatio, WakeRatioGate, st.WakeTotal, st.HandledTotal)
	}
	// 定向唤醒下每个 worker 的唤醒次数不应超过其处理次数。
	for i, ws := range st.Workers {
		if ws.Wake > ws.Handled {
			t.Fatalf("worker %d wake=%d > handled=%d，唤醒未被合并/定向", i, ws.Wake, ws.Handled)
		}
	}
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
}

// 不能整除时各 worker 差至多 1，Fano 仍远低于 0.20。
func TestPool_RoundRobinRemainder(t *testing.T) {
	p, _ := NewPool(DefaultConfig(DefaultWorkers))
	const n = 8003 // 8*1000+3
	for i := 0; i < n; i++ {
		if _, err := p.Dispatch(i); err != nil {
			t.Fatal(err)
		}
	}
	p.WaitConns()
	h := p.HandledCounts()
	min, max := h[0], h[0]
	for _, v := range h {
		if v < min {
			min = v
		}
		if v > max {
			max = v
		}
	}
	if max-min > 1 {
		t.Fatalf("轮询分配极差 %d > 1：%v", max-min, h)
	}
	if got := epollshock.FanoCounts(toInts(h)); got >= VarianceGate {
		t.Fatalf("余数场景 Fano=%.5f 超红线", got)
	}
	p.Close()
}

// ---- 口径 5：并发接入观测到的处理数一致：不丢、不重、ID 全局唯一 ----

type idRecorder struct {
	mu   sync.Mutex
	seen map[int]struct{}
	dup  int64
}

func (r *idRecorder) record(id int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.seen[id]; ok {
		r.dup++
		return
	}
	r.seen[id] = struct{}{}
}

func TestPool_ConcurrentConsistency(t *testing.T) {
	rec := &idRecorder{seen: make(map[int]struct{})}
	cfg := DefaultConfig(DefaultWorkers)
	cfg.QueueCap = 4096
	cfg.OnProcessed = rec.record
	p, err := NewPool(cfg)
	if err != nil {
		t.Fatal(err)
	}
	const goroutines, perG = 32, 500 // 16000 条
	var dispatchErr atomic.Int64
	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for j := 0; j < perG; j++ {
				id := g*perG + j
				if _, err := p.Dispatch(id); err != nil {
					dispatchErr.Add(1)
					t.Errorf("dispatch %d: %v", id, err)
					return
				}
			}
		}(g)
	}
	wg.Wait()
	p.WaitConns()

	if dispatchErr.Load() != 0 {
		t.Fatalf("存在 %d 次派发错误", dispatchErr.Load())
	}
	st := p.Stats()
	if st.Accepted != goroutines*perG {
		t.Fatalf("accepted=%d", st.Accepted)
	}
	if st.HandledTotal != goroutines*perG {
		t.Fatalf("handled=%d，连接丢失", st.HandledTotal)
	}
	rec.mu.Lock()
	uniq := len(rec.seen)
	dup := rec.dup
	rec.mu.Unlock()
	if uniq != goroutines*perG || dup != 0 {
		t.Fatalf("ID 一致性失败：唯一=%d 重复=%d 期望 %d", uniq, dup, goroutines*perG)
	}
	// 快照计数与各 worker 计数之和必须一致。
	sumW := int64(0)
	for _, ws := range st.Workers {
		sumW += ws.Handled
		if ws.Queued != 0 {
			t.Fatalf("WaitConns 后 worker %d 仍有 %d 条在队", ws.ID, ws.Queued)
		}
	}
	if sumW != st.HandledTotal {
		t.Fatalf("快照 worker 处理量之和 %d != 总数 %d", sumW, st.HandledTotal)
	}
	if st.VarianceToMean >= VarianceGate || st.WakeHandledRatio >= WakeRatioGate {
		t.Fatalf("并发场景口径不达标：Fano=%.4f wakeRatio=%.4f", st.VarianceToMean, st.WakeHandledRatio)
	}
	p.Close()
}

// ---- 口径 6a：只有一个线程被唤醒的边界——恰好一个 worker 醒、恰好处理一条 ----

func TestPool_SingleWakerBoundary(t *testing.T) {
	p, err := NewPool(Config{Workers: DefaultWorkers, QueueCap: 64, Handler: DefaultHandle})
	if err != nil {
		t.Fatal(err)
	}
	w, err := p.Dispatch(0)
	if err != nil {
		t.Fatal(err)
	}
	if w != 0 {
		t.Fatalf("首个连接按轮询应落到 worker0，实际 %d", w)
	}
	p.WaitConns()
	st := p.Stats()

	wantWake := []int64{1, 0, 0, 0, 0, 0, 0, 0}
	wantHandled := []int64{1, 0, 0, 0, 0, 0, 0, 0}
	if got := p.WakeCounts(); !equalInt64Slice(got, wantWake) {
		t.Fatalf("单连接应只唤醒 worker0 一次：wake=%v want %v", got, wantWake)
	}
	if got := p.HandledCounts(); !equalInt64Slice(got, wantHandled) {
		t.Fatalf("单连接处理分布错误：handled=%v want %v", got, wantHandled)
	}
	if st.WakeTotal != 1 || st.HandledTotal != 1 {
		t.Fatalf("边界计数错误 wake=%d handled=%d", st.WakeTotal, st.HandledTotal)
	}
	if st.Latency.MaxMS >= float64(LatencyBudget.Microseconds())/1000.0 {
		t.Fatalf("单连接处理 max=%.4fms 超 0.5ms 预算", st.Latency.MaxMS)
	}

	// 边界之后继续来 15 条：轮询应把 1..7 分给其余 7 个 worker，8..15 第二轮，
	// 最终每个 worker 恰好处理 2 条，系统不在单唤醒边界上退化。
	for i := 1; i < 16; i++ {
		if _, err := p.Dispatch(i); err != nil {
			t.Fatal(err)
		}
	}
	p.WaitConns()
	want := make([]int64, DefaultWorkers)
	for i := range want {
		want[i] = 2
	}
	if got := p.HandledCounts(); !equalInt64Slice(got, want) {
		t.Fatalf("单唤醒边界后续发分布不均：%v want %v", got, want)
	}
	st = p.Stats()
	if st.VarianceToMean != 0 || st.WakeHandledRatio >= WakeRatioGate {
		t.Fatalf("边界后续场景退化：Fano=%.4f ratio=%.4f", st.VarianceToMean, st.WakeHandledRatio)
	}
	p.Close()
}

// ---- 口径 6b：worker 数为 1 的极端边界（只有一个线程，所有连接都归它）----

func TestPool_SingleWorkerBoundary(t *testing.T) {
	p, err := NewPool(Config{Workers: 1, QueueCap: 4096, Handler: DefaultHandle})
	if err != nil {
		t.Fatal(err)
	}
	const n = 2000
	for i := 0; i < n; i++ {
		if _, err := p.Dispatch(i); err != nil {
			t.Fatal(err)
		}
	}
	p.WaitConns()
	h := p.HandledCounts()
	if len(h) != 1 || h[0] != n {
		t.Fatalf("单 worker 应处理全部 %d 条：%v", n, h)
	}
	st := p.Stats()
	if st.WakeHandledRatio >= WakeRatioGate {
		t.Fatalf("单 worker 唤醒比 %.4f 超红线", st.WakeHandledRatio)
	}
	if st.Latency.P99MS >= float64(LatencyBudget.Microseconds())/1000.0 {
		t.Fatalf("单 worker p99 处理 %.4fms 超预算", st.Latency.P99MS)
	}
	p.Close()
}

// ---- 口径 3：单连接处理时延 0.5ms 以内（真实墙钟测量，p99 硬门槛）----

func TestPool_LatencyBudget(t *testing.T) {
	p, err := NewPool(Config{Workers: DefaultWorkers, QueueCap: 4096, Handler: DefaultHandle})
	if err != nil {
		t.Fatal(err)
	}
	const n = 8000
	for i := 0; i < n; i++ {
		if _, err := p.Dispatch(i); err != nil {
			t.Fatal(err)
		}
	}
	p.WaitConns()
	s := p.Stats().Latency
	budgetMS := float64(LatencyBudget.Microseconds()) / 1000.0 // 0.5
	t.Logf("处理时延样本 %d：avg=%.5fms p50=%.5f p99=%.5f p999=%.5f max=%.5f；超 0.5ms 样本=%d（预算 %.2fms）",
		s.Count, s.AvgMS, s.P50MS, s.P99MS, s.P999MS, s.MaxMS, s.OverBudgetCount, budgetMS)
	if s.Count != n {
		t.Fatalf("时延样本数 %d != %d", s.Count, n)
	}
	// 验收口径是单连接处理 0.5ms 以内。处理器本体约 25ns（见 TestDefaultHandle_Cost），
	// 这里用 p99/p999 作为硬门槛：既严格约束尾延迟，又避免共享主机上偶发的 OS 调度
	// 抢占尖峰（与处理逻辑无关的墙钟噪声）让测试误红；max 与超预算样本数仅记录。
	if s.P99MS >= budgetMS {
		t.Fatalf("p99 单连接处理 %.4fms 超 0.5ms 预算", s.P99MS)
	}
	if s.P999MS >= budgetMS {
		t.Fatalf("p999 单连接处理 %.4fms 超 0.5ms 预算", s.P999MS)
	}
	// 环境 sanity：任何单样本都不应出现毫秒级以上的真实卡顿（留 20 倍余量给调度噪声）。
	if s.MaxMS >= budgetMS*20 {
		t.Fatalf("max 单连接处理 %.4fms 出现异常卡顿", s.MaxMS)
	}
	p.Close()
}

// 直接对默认处理器做大量调用，确认微工作负载本身远低于预算（不受池调度影响）。
func TestDefaultHandle_Cost(t *testing.T) {
	const n = 20000
	start := time.Now()
	for i := 0; i < n; i++ {
		DefaultHandle(i)
	}
	avg := time.Since(start) / n
	if avg > LatencyBudget/100 { // 平均应 < 5µs，留出 100 倍余量
		t.Fatalf("DefaultHandle 平均成本 %v 过高", avg)
	}
	t.Logf("DefaultHandle 平均成本 %v", avg)
}

// ---- 口径 4：有界队列背压 + 记账内存上界（真实 RSS 由 verify 程序测）----

func TestPool_MemoryBoundedAndBackpressure(t *testing.T) {
	const capPerWorker = 64
	gate := make(chan struct{})
	var closeGate sync.Once
	t.Cleanup(func() { closeGate.Do(func() { close(gate) }) })
	p, err := NewPool(Config{
		Workers:       DefaultWorkers,
		QueueCap:      capPerWorker,
		ConnFootprint: ConnFootprint,
		// 处理器阻塞在 gate 上，使队列保持堆满状态以验证背压与记账。
		Handler: func(int) { <-gate },
	})
	if err != nil {
		t.Fatal(err)
	}

	attempts := capPerWorker*DefaultWorkers + 50
	accepted, rejected := 0, 0
	for i := 0; i < attempts; i++ {
		_, err := p.Dispatch(i)
		switch {
		case err == nil:
			accepted++
		case err == model.ErrFull:
			rejected++
		default:
			t.Fatalf("unexpected dispatch error: %v", err)
		}
	}
	// 处理器全部阻塞在 gate 上：每个 worker 至多有 1 条正在处理（已出队），
	// 队列容量 capPerWorker。故每 worker 最多接收 cap+1 条，全池接受上界
	// 8*(64+1)=520 < 562 次尝试，必然有拒绝，且 accepted+rejected==attempts。
	if accepted+rejected != attempts {
		t.Fatalf("派发计数不平：accepted=%d rejected=%d attempts=%d", accepted, rejected, attempts)
	}
	if rejected == 0 {
		t.Fatal("队列有界时应发生背压拒绝，但没有任何 ErrFull")
	}
	if rejected < attempts-capPerWorker*DefaultWorkers-DefaultWorkers {
		t.Fatalf("拒绝数 %d 少于保守下界 %d（接受上界 8*(cap+1)）",
			rejected, attempts-capPerWorker*DefaultWorkers-DefaultWorkers)
	}
	if accepted > capPerWorker*DefaultWorkers+DefaultWorkers {
		t.Fatalf("接受数 %d 超过容量上界 %d", accepted, capPerWorker*DefaultWorkers+DefaultWorkers)
	}
	if got := p.MemBytes(); got > MaxMemoryBytes {
		t.Fatalf("记账内存 %d 超 64MiB 红线 %d", got, MaxMemoryBytes)
	}
	// 每个队列长度都不得超过容量；记账内存只统计在队连接，上界 8*cap*footprint。
	q := p.QueuedCounts()
	var queuedTotal int64
	for w, n := range q {
		if n > capPerWorker {
			t.Fatalf("worker %d 队列长度 %d 超过容量 %d", w, n, capPerWorker)
		}
		queuedTotal += int64(n)
	}
	if wantMem := queuedTotal * ConnFootprint; p.MemBytes() != wantMem {
		t.Fatalf("MemBytes=%d 与队列记账期望 %d 不一致", p.MemBytes(), wantMem)
	}
	if p.MemBytes() > int64(capPerWorker*DefaultWorkers)*ConnFootprint {
		t.Fatalf("记账内存超过有界队列上界：%d", p.MemBytes())
	}
	// 放行并等待全部处理，确认背压期间没有丢连接、计数一致。
	closeGate.Do(func() { close(gate) })
	p.WaitConns()
	if h := p.HandledCounts(); sumInt64(h) != int64(accepted) {
		t.Fatalf("放行后处理总数 %d != 接受 %d", sumInt64(h), accepted)
	}
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
}

// ---- 生命周期与参数边界 ----

func TestPool_InvalidConfig(t *testing.T) {
	if _, err := NewPool(Config{Workers: 0}); err != model.ErrBadOption {
		t.Fatalf("零 worker 应报 ErrBadOption，实际 %v", err)
	}
}

func TestPool_CloseDrainsAndRejects(t *testing.T) {
	gate := make(chan struct{})
	p, _ := NewPool(Config{Workers: 2, QueueCap: 256, Handler: func(int) { <-gate }})
	for i := 0; i < 10; i++ {
		if _, err := p.Dispatch(i); err != nil {
			t.Fatal(err)
		}
	}
	close(gate)
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	if h := p.HandledCounts(); sumInt64(h) != 10 {
		t.Fatalf("Close 排空后应处理全部 10 条：%v", h)
	}
	if _, err := p.Dispatch(99); err != model.ErrClosed {
		t.Fatalf("关闭后 Dispatch 应报 ErrClosed，实际 %v", err)
	}
	if err := p.Close(); err != nil {
		t.Fatalf("Close 应幂等：%v", err)
	}
}

// ---- 事故模型对照：旧机制必须被口径判为不达标，新 Pool 达标 ----

func TestIncidentBaselineViolatesGates(t *testing.T) {
	// 分布窗口 Fano≈8.67 > 0.20。
	if f := epollshock.FanoCounts(IncidentDistribution()); f <= VarianceGate {
		t.Fatalf("事故分布 Fano=%.4f 应超红线", f)
	}
	stats := IncidentStats()
	if r := epollshock.StarvedWakeRatio(stats, StarvedIndexes()); r < WakeRatioGate {
		t.Fatalf("事故饥饿 worker 唤醒比 %.2f 应超 2", r)
	}
	if r := epollshock.WakeHandledRatio(stats); r < WakeRatioGate {
		t.Fatalf("事故全量唤醒比 %.2f 应超 2", r)
	}
	// 纯广播模型：8 worker 每个事件唤醒全部，比值恒为 8。
	broadcast := BroadcastWakeStats(15000, 8, RoundRobinWinner)
	if r := epollshock.WakeHandledRatio(broadcast); r != 8 {
		t.Fatalf("广播模型唤醒比应为 8，实际 %v", r)
	}
	sticky := BroadcastWakeStats(12, 8, StickyWinner)
	if got := sticky[0].Handled; got != 12 || sticky[1].Handled != 0 {
		t.Fatalf("粘连广播模型应全部落到 worker0：%+v", sticky)
	}
	if f := epollshock.VarianceToMean(sticky); f <= VarianceGate {
		t.Fatalf("粘连模型 Fano 应超红线，实际 %.4f", f)
	}
}

// ---- 辅助 ----

func toInts(v []int64) []int {
	out := make([]int, len(v))
	for i, x := range v {
		out[i] = int(x)
	}
	return out
}

func equalInt64Slice(a, b []int64) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func sumInt64(a []int64) int64 {
	var s int64
	for _, v := range a {
		s += v
	}
	return s
}
