// Package acceptdist 把新连接分给 worker。
//
// 事故背景：进程跑 2 小时后 4 个 worker 收到 10,0,0,0，极差 10，p99 从 2ms 涨到
// 300ms。根因是粘连分发（亲和 hash 坍缩 / accept 游标卡死）、不看在途负载的盲派发、
// 无界队列，以及 1→4 扩容时不做重平衡。本包在 Plan/Balancing 两个静态规划函数之外，
// 提供有状态的 Dispatcher：互斥保护下的最小在途优先 + 轮询兜底，有界队列背压，
// 扩容时自动重平衡存量连接。
package acceptdist

import (
	"sort"
	"sync"
	"time"

	"gonet/internal/model"
)

const (
	// ConnFootprint 是单条在途连接的固定内存占用（读写缓冲等）。
	ConnFootprint = 4 << 10 // 4KiB
	// QueuePerWorker 是每个 worker 的在途队列上限。
	// 4 worker × 1024 × 4KiB = 16MiB，峰值低于 32MiB 红线。
	QueuePerWorker = 1024
	// MaxMemoryBytes 是内存验收红线。
	MaxMemoryBytes = 32 << 20
	// ServiceTime 是单连接基础处理时间，对应健康态 p99 2ms。
	ServiceTime = 2 * time.Millisecond
	// LatencyBudget 是单连接处理时延验收上限。
	LatencyBudget = 15 * time.Millisecond
)

// worker 是一个工作线程的模拟状态。
type worker struct {
	id      int
	queue   []int // 在途连接 ID，FIFO
	handled int    // 累计处理完成数
	cap     int
}

// Dispatcher 是并发安全的连接分发器。
type Dispatcher struct {
	mu      sync.Mutex
	workers []*worker
	cursor  int // 轮询游标，仅用于最小在途并列时兜底
}

// NewDispatcher 建分发器，workers 必须 >=1。
func NewDispatcher(workers int) (*Dispatcher, error) {
	if workers <= 0 {
		return nil, model.ErrBadOption
	}
	d := &Dispatcher{workers: make([]*worker, 0, workers)}
	for i := 0; i < workers; i++ {
		d.workers = append(d.workers, &worker{id: i, cap: QueuePerWorker})
	}
	return d, nil
}

// Workers 返回当前 worker 数。
func (d *Dispatcher) Workers() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return len(d.workers)
}

// Dispatch 把一条连接分给在途队列最浅的 worker，并列时轮询兜底。
// 所有 worker 队列都满时返回 model.ErrFull（背压，拒绝而不是涨内存）。
// connID 由调用方保证唯一。
func (d *Dispatcher) Dispatch(connID int) (int, error) {
	d.mu.Lock()
	defer d.mu.Unlock()

	pick := -1
	for step := 0; step < len(d.workers); step++ {
		idx := (d.cursor + step) % len(d.workers)
		w := d.workers[idx]
		if len(w.queue) >= w.cap {
			continue
		}
		if pick == -1 || len(w.queue) < len(d.workers[pick].queue) {
			pick = idx
		}
	}
	if pick == -1 {
		return 0, model.ErrFull
	}
	w := d.workers[pick]
	w.queue = append(w.queue, connID)
	d.cursor = (pick + 1) % len(d.workers)
	return w.id, nil
}

// Complete 弹出 worker 队首连接并累计处理量，空队列返回 model.ErrNotFound。
func (d *Dispatcher) Complete(workerID int) (int, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if workerID < 0 || workerID >= len(d.workers) {
		return 0, model.ErrNotFound
	}
	w := d.workers[workerID]
	if len(w.queue) == 0 {
		return 0, model.ErrNotFound
	}
	connID := w.queue[0]
	w.queue = w.queue[1:]
	w.handled++
	return connID, nil
}

// Scale 把 worker 数扩到 n（只扩不缩）。新 worker 入组后按 Balancing 口径把存量
// 在途连接从最忙 worker 搬过来，直到各队列极差 <=1；最小在途策略会让后续新连接
// 自然落到新 worker，不依赖游标重置，因此 1→4 边界不退化。
func (d *Dispatcher) Scale(n int) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if n <= len(d.workers) {
		return model.ErrBadOption
	}
	for i := len(d.workers); i < n; i++ {
		d.workers = append(d.workers, &worker{id: i, cap: QueuePerWorker})
	}
	d.rebalance()
	return nil
}

// rebalance 在持锁状态下把在途连接搬平到极差 <=1。
func (d *Dispatcher) rebalance() {
	for {
		hi, lo := 0, 0
		for i, w := range d.workers {
			if len(w.queue) > len(d.workers[hi].queue) {
				hi = i
			}
			if len(w.queue) < len(d.workers[lo].queue) {
				lo = i
			}
		}
		if len(d.workers[hi].queue)-len(d.workers[lo].queue) <= 1 {
			return
		}
		from := d.workers[hi]
		connID := from.queue[len(from.queue)-1]
		from.queue = from.queue[:len(from.queue)-1]
		d.workers[lo].queue = append(d.workers[lo].queue, connID)
	}
}

// Depth 返回某 worker 当前在途数。
func (d *Dispatcher) Depth(workerID int) int {
	d.mu.Lock()
	defer d.mu.Unlock()
	if workerID < 0 || workerID >= len(d.workers) {
		return 0
	}
	return len(d.workers[workerID].queue)
}

// Queued 返回各 worker 在途连接数快照。
func (d *Dispatcher) Queued() []int {
	d.mu.Lock()
	defer d.mu.Unlock()
	out := make([]int, len(d.workers))
	for i, w := range d.workers {
		out[i] = len(w.queue)
	}
	return out
}

// Handled 返回各 worker 累计处理量快照。
func (d *Dispatcher) Handled() []int {
	d.mu.Lock()
	defer d.mu.Unlock()
	out := make([]int, len(d.workers))
	for i, w := range d.workers {
		out[i] = w.handled
	}
	return out
}

// Skew 返回在途连接数的极差（最大-最小）。
func (d *Dispatcher) Skew() int { return rangeInt(d.Queued()) }

// Deviation 返回各 worker 累计处理量相对均值的最大偏差比例，
// 均值为 0 时返回 0。验收口径：低于 10%。
func (d *Dispatcher) Deviation() float64 {
	return deviation(d.Handled())
}

// MemBytes 返回在途连接占用的内存字节数。有界队列保证峰值不超过红线。
func (d *Dispatcher) MemBytes() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	n := 0
	for _, w := range d.workers {
		n += len(w.queue)
	}
	return n * ConnFootprint
}

// QueueLatency 返回连接进入深度为 queueLen 的队列后的预计处理时延：
// 排队等待 + 自身服务时间。深度 0 时即 ServiceTime（2ms 基线）。
func QueueLatency(queueLen int) time.Duration {
	if queueLen < 0 {
		queueLen = 0
	}
	return ServiceTime * time.Duration(queueLen+1)
}

// P99 返回时延样本的 99 分位。
func P99(samples []time.Duration) time.Duration {
	if len(samples) == 0 {
		return 0
	}
	cp := append([]time.Duration(nil), samples...)
	sort.Slice(cp, func(i, j int) bool { return cp[i] < cp[j] })
	idx := (len(cp)*99+99)/100 - 1 // ceil(0.99n)-1
	if idx < 0 {
		idx = 0
	}
	return cp[idx]
}

// StickyPick 模拟事故中的粘连策略：亲和映射坍缩 / accept 游标卡死，
// 所有连接恒定落到 worker 0。仅用于对照复现，不要用于真实分发。
func StickyPick(_ int, workers int) int {
	if workers <= 0 {
		return 0
	}
	return 0
}

// Plan 返回每个 worker 应处理的连接数。
func Plan(conns, workers int) ([]int, error) {
	if conns < 0 || workers <= 0 {
		return nil, errBad()
	}
	out := make([]int, workers)
	for i := 0; i < conns; i++ {
		out[i%workers]++
	}
	return out, nil
}

// Balancing 返回需要从最忙搬到最闲的连接数。
func Balancing(counts []int) int {
	if len(counts) < 2 {
		return 0
	}
	sum, avg := 0, 0
	for _, c := range counts {
		sum += c
	}
	avg = sum / len(counts)
	move := 0
	for _, c := range counts {
		if c > avg {
			move += c - avg
		}
	}
	return move
}

func rangeInt(c []int) int {
	if len(c) == 0 {
		return 0
	}
	min, max := c[0], c[0]
	for _, x := range c {
		if x < min {
			min = x
		}
		if x > max {
			max = x
		}
	}
	return max - min
}

func deviation(counts []int) float64 {
	if len(counts) == 0 {
		return 0
	}
	sum := 0
	for _, c := range counts {
		sum += c
	}
	if sum == 0 {
		return 0
	}
	mean := float64(sum) / float64(len(counts))
	worst := 0.0
	for _, c := range counts {
		dev := float64(c) - mean
		if dev < 0 {
			dev = -dev
		}
		if r := dev / mean; r > worst {
			worst = r
		}
	}
	return worst
}

type badErr struct{}

func (badErr) Error() string { return "参数非法" }
func errBad() error          { return badErr{} }
