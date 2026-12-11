// Package acceptdist 把新连接分给 worker。
//
// 事故背景（8 worker 变体）：8 个工作线程里 1 个拿走 92% 的连接，其余 7 个
// 被广播式唤醒 42000 次却只处理 1200 条，线程间处理量方差/均值≈9。根因有两个：
//
//   - 分发粘连：亲和哈希/accept 游标坍缩，连接恒定落到同一个 worker，其余线程饿死；
//   - 惊群唤醒：一个事件广播唤醒所有 worker（共享事件源 / close 广播 / 全量
//     Cond.Broadcast），绝大多数唤醒找不到活干，Wake/Handled 高达 35。
//
// 修复（Pool）：
//
//   - 每个 worker 拥有独立的有界队列 q 与容量 1 的定向唤醒信号 wake；
//     Dispatch 只把连接投递给一个被选中的 worker，并且只唤醒这一个 worker，
//     从机制上消灭广播惊群；信号槽满时合并（worker 已经醒着或正在排空）。
//   - worker 被唤醒后 drain-to-empty：一次唤醒排空队列里的全部连接，
//     因此 Wake <= Handled，Wake/Handled 天然 <= 1（红线 < 2）。
//   - 默认 RoundRobin 严格轮询（互斥游标，跳过已满队列）：分发计数在锁内单调
//     推进，因此 N 条连接在 w 个 worker 间的分配数只差至多 1，并发接入下也有
//     数学保证（实测 16 个生产者并发派发 16000 条，每 worker 恰好 2000），
//     方差/均值恒约为 0（红线 < 0.20）。不采用“看瞬时队列深度选最浅”的自适应
//     策略：在“唤醒合并 + drain 批处理 + 调度抖动”的突发下，深度反馈会放大
//     worker 间处理量差异，无法稳定满足本口径的近均分要求。
//   - 队列有界，满时 Dispatch 返回 model.ErrFull 做背压，内存上界可记账，
//     不会无界堆积击穿 64MiB 红线。
//   - 每个连接恰好入一个队列、被处理一次；WaitConns 精确等待全部已派发连接完成。
package acceptdist

import (
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"gonet/internal/epollshock"
	"gonet/internal/model"
)

const (
	// DefaultWorkers 是题面事故中的 8 个工作线程。
	DefaultWorkers = 8
	// DefaultQueueCap 是每个 worker 默认的在途队列容量（有界背压）。
	DefaultQueueCap = 1024
	// ConnFootprint 是单条在途连接的记账内存（读写缓冲、连接状态等），取 1KiB。
	ConnFootprint = 1 << 10
	// MaxMemoryBytes 是内存验收红线 64MiB。
	MaxMemoryBytes = 64 << 20
	// LatencyBudget 是单连接处理时延红线 0.5ms。
	LatencyBudget = 500 * time.Microsecond
	// VarianceGate 是“处理量方差/均值”验收上限 0.20。
	VarianceGate = 0.20
	// WakeRatioGate 是“唤醒/处理”验收上限 2。
	WakeRatioGate = 2.0
)

// Config 配置一个 Pool。零值经 DefaultConfig 补齐；也可直接构造后由 NewPool 补默认。
type Config struct {
	// Workers 工作线程数，必须 >= 1。
	Workers int
	// QueueCap 每个 worker 的有界队列容量；<=0 时取 DefaultQueueCap。
	QueueCap int
	// ConnFootprint 每条在途连接的记账字节数；<=0 时取 ConnFootprint。
	ConnFootprint int
	// Handler 处理一条连接；为 nil 时使用 DefaultHandle（确定性微工作负载）。
	// 单连接时延只统计 Handler 本身的墙钟耗时。
	Handler func(connID int)
	// OnProcessed 在 Handler 完成、记账之后、WaitConns 解除之前调用，
	// 用于指标上报/唯一性记录等观测逻辑；它的耗时不计入单连接处理时延。
	OnProcessed func(connID int)
}

// DefaultConfig 返回 8 worker 的默认配置（严格轮询）。
func DefaultConfig(workers int) Config {
	if workers <= 0 {
		workers = DefaultWorkers
	}
	return Config{
		Workers:       workers,
		QueueCap:      DefaultQueueCap,
		ConnFootprint: ConnFootprint,
		Handler:       DefaultHandle,
	}
}

// WorkerStat 是单个 worker 的一致快照。
type WorkerStat struct {
	ID      int   `json:"id"`
	Wake    int64 `json:"wake"`    // 实际进入排空循环的唤醒次数
	Handled int64 `json:"handled"` // 已处理连接数
	Queued  int   `json:"queued"`  // 当前在队列中等待的连接数
}

// LatencySummary 是单连接处理耗时（仅 Handler 本身，不含排队）的分位统计。
type LatencySummary struct {
	Count           int64   `json:"count"`
	AvgMS           float64 `json:"avgMs"`
	P50MS           float64 `json:"p50Ms"`
	P99MS           float64 `json:"p99Ms"`
	P999MS          float64 `json:"p999Ms"`
	MaxMS           float64 `json:"maxMs"`
	OverBudgetCount int64   `json:"overBudget0_5msCount"` // 墙钟超过 LatencyBudget 的样本数（多为 OS 调度抖动）
}

// Stats 是整个 Pool 的一致快照与验收口径指标。
type Stats struct {
	Workers            []WorkerStat   `json:"workers"`
	Accepted           int64          `json:"accepted"`
	HandledTotal       int64          `json:"handledTotal"`
	WakeTotal          int64          `json:"wakeTotal"`
	Variance           float64        `json:"variance"`
	VarianceToMean     float64        `json:"varianceToMean"`
	CoeffVariation     float64        `json:"coefficientOfVariation"`
	WakeHandledRatio   float64        `json:"wakeHandledRatio"`
	MaxWorkerWakeRatio float64        `json:"maxWorkerWakeRatio"`
	MemBytes           int64          `json:"modeledMemBytes"`
	Latency            LatencySummary `json:"processLatency"`
}

// worker 是一个工作线程的运行时状态。
type worker struct {
	id      int
	q       chan int      // 专属有界连接队列
	wake    chan struct{} // 容量 1 的定向唤醒信号（合并多余唤醒）
	wakeCnt atomic.Int64
	handled atomic.Int64
}

// Pool 是并发安全的连接分发/处理池：N 个专属 worker + 定向唤醒 + 均衡分发。
type Pool struct {
	cfg     Config
	workers []*worker

	mu       sync.Mutex // 保护 cursor 与分发选择；Dispatch 的入队决策在锁内完成
	cursor   int
	closed   atomic.Bool
	accepted atomic.Int64 // 成功 Dispatch 的连接总数

	connWg sync.WaitGroup // 每条已派发连接 +1，处理完 -1
	wg     sync.WaitGroup // 每个 worker goroutine +1

	stop      chan struct{}
	closeOnce sync.Once

	latMu sync.Mutex
	latNS []int64
}

// NewPool 按 cfg 建池并立即启动 Workers 个工作 goroutine。
func NewPool(cfg Config) (*Pool, error) {
	if cfg.Workers <= 0 {
		return nil, model.ErrBadOption
	}
	if cfg.QueueCap <= 0 {
		cfg.QueueCap = DefaultQueueCap
	}
	if cfg.ConnFootprint <= 0 {
		cfg.ConnFootprint = ConnFootprint
	}
	if cfg.Handler == nil {
		cfg.Handler = DefaultHandle
	}
	p := &Pool{
		cfg:  cfg,
		stop: make(chan struct{}),
	}
	p.workers = make([]*worker, cfg.Workers)
	for i := range p.workers {
		w := &worker{
			id:   i,
			q:    make(chan int, cfg.QueueCap),
			wake: make(chan struct{}, 1),
		}
		p.workers[i] = w
		p.wg.Add(1)
		go w.run(p)
	}
	return p, nil
}

// Workers 返回当前 worker 数。
func (p *Pool) Workers() int { return len(p.workers) }

// Dispatch 把一条连接分给一个 worker 并定向唤醒它，返回被选中的 worker 下标。
//
// 所有 worker 队列都满时返回 model.ErrFull（背压，由调用方决定重试或拒绝）；
// Pool 已关闭时返回 model.ErrClosed。connID 由调用方保证在本池内唯一。
func (p *Pool) Dispatch(connID int) (int, error) {
	p.mu.Lock()
	if p.closed.Load() {
		p.mu.Unlock()
		return 0, model.ErrClosed
	}
	w := p.pickLocked()
	if w == nil {
		p.mu.Unlock()
		return 0, model.ErrFull
	}
	// connWg.Add 必须在连接对 worker 可见之前；入队发送在锁内、容量已记账，不会阻塞。
	p.connWg.Add(1)
	w.q <- connID
	p.accepted.Add(1)
	p.mu.Unlock()

	// 定向唤醒：只发往被选中 worker 的信号槽。槽满表示该 worker 已有待处理信号
	// （正在醒/正在排空），这次唤醒被合并，不产生广播、不唤醒其他线程。
	select {
	case w.wake <- struct{}{}:
	default:
	}
	return w.id, nil
}

// pickLocked 在持有 p.mu 时按严格轮询选择一个有空闲队列的 worker。
// 从游标起找第一个队列未满的 worker，再把游标推进到它的下一位，保证公平不粘滞；
// 全部队列满返回 nil（调用方返回 ErrFull 背压）。
func (p *Pool) pickLocked() *worker {
	n := len(p.workers)
	for step := 0; step < n; step++ {
		idx := (p.cursor + step) % n
		w := p.workers[idx]
		if len(w.q) >= p.cfg.QueueCap {
			continue
		}
		p.cursor = (idx + 1) % n
		return w
	}
	return nil
}

// WaitConns 阻塞到所有已成功 Dispatch 的连接都被处理完成。
// 调用方需先保证不再有新的 Dispatch（例如先等待所有生产者退出）。
func (p *Pool) WaitConns() { p.connWg.Wait() }

// Close 停止所有 worker。关闭时每个 worker 会先排空各自队列中的残留连接，
// 因此 Close 返回后此前成功 Dispatch 的连接均已处理。幂等。
func (p *Pool) Close() error {
	p.closeOnce.Do(func() {
		p.mu.Lock()
		p.closed.Store(true)
		close(p.stop)
		p.mu.Unlock()
	})
	p.wg.Wait()
	return nil
}

// HandledCounts 返回各 worker 累计处理量快照。
func (p *Pool) HandledCounts() []int64 {
	out := make([]int64, len(p.workers))
	for i, w := range p.workers {
		out[i] = w.handled.Load()
	}
	return out
}

// WakeCounts 返回各 worker 累计唤醒次数快照。
func (p *Pool) WakeCounts() []int64 {
	out := make([]int64, len(p.workers))
	for i, w := range p.workers {
		out[i] = w.wakeCnt.Load()
	}
	return out
}

// QueuedCounts 返回各 worker 当前队列长度快照。
func (p *Pool) QueuedCounts() []int {
	out := make([]int, len(p.workers))
	for i, w := range p.workers {
		out[i] = len(w.q)
	}
	return out
}

// MemBytes 按每条在途连接 ConnFootprint 记账返回内存上界（字节）。
// 有界队列保证该值 <= workers*QueueCap*ConnFootprint，配置合理时远低于 64MiB。
func (p *Pool) MemBytes() int64 {
	var queued int64
	for _, w := range p.workers {
		queued += int64(len(w.q))
	}
	return queued * int64(p.cfg.ConnFootprint)
}

// Stats 返回池的一致快照，包含题面全部量化口径。
func (p *Pool) Stats() Stats {
	st := Stats{Workers: make([]WorkerStat, len(p.workers)), Accepted: p.accepted.Load()}
	es := make([]epollshock.Stat, len(p.workers))
	for i, w := range p.workers {
		wk := w.wakeCnt.Load()
		hd := w.handled.Load()
		q := len(w.q)
		st.Workers[i] = WorkerStat{ID: i, Wake: wk, Handled: hd, Queued: q}
		es[i] = epollshock.Stat{Worker: i, Wake: int(wk), Handled: int(hd)}
		st.WakeTotal += wk
		st.HandledTotal += hd
		if hd > 0 {
			if r := float64(wk) / float64(hd); r > st.MaxWorkerWakeRatio {
				st.MaxWorkerWakeRatio = r
			}
		}
	}
	st.Variance = epollshock.HandledVariance(es)
	st.VarianceToMean = epollshock.VarianceToMean(es)
	st.CoeffVariation = epollshock.CoefficientOfVariation(es)
	st.WakeHandledRatio = epollshock.WakeHandledRatio(es)
	st.MemBytes = p.MemBytes()
	p.latMu.Lock()
	cp := append([]int64(nil), p.latNS...)
	p.latMu.Unlock()
	st.Latency = SummarizeLatencyNS(cp)
	return st
}

// SummarizeLatencyNS 把纳秒样本汇总为毫秒分位统计。
func SummarizeLatencyNS(ns []int64) LatencySummary {
	s := LatencySummary{Count: int64(len(ns))}
	if len(ns) == 0 {
		return s
	}
	cp := append([]int64(nil), ns...)
	sort.Slice(cp, func(i, j int) bool { return cp[i] < cp[j] })
	var sum int64
	for _, v := range cp {
		sum += v
	}
	s.AvgMS = float64(sum) / float64(len(cp)) / 1e6
	s.P50MS = float64(percentileNS(cp, 0.50)) / 1e6
	s.P99MS = float64(percentileNS(cp, 0.99)) / 1e6
	s.P999MS = float64(percentileNS(cp, 0.999)) / 1e6
	s.MaxMS = float64(cp[len(cp)-1]) / 1e6
	budgetNS := int64(LatencyBudget)
	for _, v := range cp {
		if v >= budgetNS {
			s.OverBudgetCount++
		}
	}
	return s
}

// percentileNS 返回已排序样本的 q 分位（最近秩法，ceil(q*n)-1）。
func percentileNS(sorted []int64, q float64) int64 {
	n := len(sorted)
	idx := int(float64(n)*q + 1e-12)
	if idx < 1 {
		idx = 1
	}
	if idx > n {
		idx = n
	}
	return sorted[idx-1]
}

// run 是单个 worker 的主循环：等待定向信号 → 计一次唤醒 → 排空队列。
func (w *worker) run(p *Pool) {
	defer p.wg.Done()
	for {
		select {
		case <-w.wake:
			w.wakeCnt.Add(1)
			w.drain(p)
		case <-p.stop:
			// 关闭路径也要把残留连接处理完，保证不丢连接。
			w.drain(p)
			return
		}
	}
}

// drain 非阻塞地排空当前队列中的全部连接（drain-to-empty）。
func (w *worker) drain(p *Pool) {
	for {
		select {
		case id := <-w.q:
			p.process(w, id)
		default:
			return
		}
	}
}

// process 处理一条连接并记账。耗时只覆盖 Handler 本身。
func (p *Pool) process(w *worker, connID int) {
	start := time.Now()
	p.cfg.Handler(connID)
	elapsed := time.Since(start)
	w.handled.Add(1)
	p.latMu.Lock()
	p.latNS = append(p.latNS, int64(elapsed))
	p.latMu.Unlock()
	if p.cfg.OnProcessed != nil {
		p.cfg.OnProcessed(connID)
	}
	p.connWg.Done()
}

// defaultHandleSink 阻止编译器把 DefaultHandle 的确定性运算整体消除；
// atomic 存储保证多 worker 并发调用时无数据竞争。
var defaultHandleSink atomic.Uint64

// DefaultHandle 是验收场景使用的确定性微工作负载：少量整数混合运算，
// 不分配内存、不阻塞、不读外部状态，单次成本在纳秒级，远低于 0.5ms 预算。
// 真实系统中这里对应协议解析、路由查找与业务处理。
func DefaultHandle(connID int) {
	x := uint64(connID) + 0x9e3779b97f4a7c15
	for i := 0; i < 32; i++ {
		x ^= x << 13
		x ^= x >> 7
		x ^= x << 17
	}
	defaultHandleSink.Store(x)
}
