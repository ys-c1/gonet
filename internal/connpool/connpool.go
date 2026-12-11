// Package connpool 管理连接复用与耗尽。
//
// Pool 对“连接”做硬名额约束：任意时刻存活连接（在用 + 空闲）不超过 New 给定的
// 名额 max，空闲连接数不超过 MaxIdle。取用方不会因并发竞争拿到同一条连接，
// 也不会在名额耗尽时被诱导到池外另建连接：
//
//   - 取用先复用空闲连接（LIFO，热连接优先），没有空闲且在名额内才新建；
//   - 名额耗尽时 Get 返回 ErrFull，Acquire/AcquireTimeout 阻塞排队；
//   - 归还时若有人在排队，连接直接移交队首等待者（FIFO），不轮询、不惊群；
//   - Put 校验连接确实在用，重复归还/伪造 id 不产生多余空闲项；
//   - 连接失效用 Discard 废弃并释放名额，排队者会立即得到一条新连接顶替。
package connpool

import (
	"context"
	"sync"
	"time"

	"gonet/internal/model"
)

// Stats 是某一时刻的一致快照：所有字段在同一把锁内读取。
// 恒等式 Live == Created-Discarded、Live == InUse+Idle、Live <= Max 始终成立。
type Stats struct {
	Max     int // 名额上限
	MaxIdle int // 空闲连接上限

	InUse     int // 在用连接数
	Idle      int // 空闲连接数
	Live      int // 存活连接数（在用 + 空闲）
	Created   int // 累计建立的连接数
	Discarded int // 累计废弃的连接数

	Acquired int // 成功取用次数
	Reused   int // 成功取用中复用既有连接的次数
	Rejects  int // 非阻塞 Get 因名额耗尽返回 ErrFull 的次数
	Failed   int // 阻塞取用失败次数（超时、取消、池已关闭）

	Queued     int // 当前排队等待的取用方数量
	WaitServed int // 排队后成功拿到连接的取用次数

	AcquireWaitTotal time.Duration // 所有成功取用的等待总和
	QueueWaitTotal   time.Duration // 排队成功者的等待总和
}

// ReuseRatio 返回复用率：Reused/Acquired。
func (s Stats) ReuseRatio() float64 {
	if s.Acquired <= 0 {
		return 0
	}
	return float64(s.Reused) / float64(s.Acquired)
}

// AvgAcquireWait 返回成功取用的平均等待。
func (s Stats) AvgAcquireWait() time.Duration {
	if s.Acquired <= 0 {
		return 0
	}
	return s.AcquireWaitTotal / time.Duration(s.Acquired)
}

// AvgQueueWait 返回排队成功者的平均等待。
func (s Stats) AvgQueueWait() time.Duration {
	if s.WaitServed <= 0 {
		return 0
	}
	return s.QueueWaitTotal / time.Duration(s.WaitServed)
}

// Consistent 判断快照是否满足记账恒等式。
func (s Stats) Consistent() bool {
	return s.Live == s.InUse+s.Idle &&
		s.Live == s.Created-s.Discarded &&
		s.Live <= s.Max &&
		s.Idle <= s.MaxIdle &&
		s.Reused <= s.Acquired &&
		s.WaitServed <= s.Acquired &&
		s.InUse >= 0 && s.Idle >= 0
}

// waiter 是一个阻塞取用者。归还方在本池锁内把连接写入 ch 并把 done 置真；
// 等待方超时/关闭时若发现 done 已置真，必须收下这条已移交的连接，避免丢失。
type waiter struct {
	ch   chan int
	enq  time.Time
	done bool
}

// prealloc 限制按上限预分配的规模，避免 New(巨大值) 直接吃掉内存。
const prealloc = 1024

// Pool 是并发安全的连接池。
type Pool struct {
	mu sync.Mutex

	max      int
	maxIdle  int
	idle     []int
	inUse    map[int]struct{}
	nextID   int
	waiters  []*waiter
	closed   bool
	closedCh chan struct{}

	created    int
	discarded  int
	acquired   int
	reused     int
	rejects    int
	failed     int
	waitServed int

	acquireWaitTotal time.Duration
	queueWaitTotal   time.Duration
}

// New 建池，max 为存活连接名额上限。
func New(max int) (*Pool, error) {
	return NewWithIdleCap(max, max)
}

// NewWithIdleCap 建池，同时限制空闲连接数 maxIdle：归还后空闲超过上限时淘汰
// 最久未用的空闲连接以释放名额。maxIdle <= 0 或大于 max 时等价于 max。
func NewWithIdleCap(max, maxIdle int) (*Pool, error) {
	if max <= 0 {
		return nil, model.ErrBadOption
	}
	if maxIdle <= 0 || maxIdle > max {
		maxIdle = max
	}
	n := max
	if n > prealloc {
		n = prealloc
	}
	if maxIdle < n {
		n = maxIdle
	}
	return &Pool{
		max:      max,
		maxIdle:  maxIdle,
		inUse:    make(map[int]struct{}, n),
		idle:     make([]int, 0, n),
		closedCh: make(chan struct{}),
	}, nil
}

// SetMaxIdle 调整空闲上限；当前空闲超出时立即废弃多余连接。
func (p *Pool) SetMaxIdle(maxIdle int) error {
	if maxIdle <= 0 {
		return model.ErrBadOption
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if maxIdle > p.max {
		maxIdle = p.max
	}
	p.maxIdle = maxIdle
	for len(p.idle) > maxIdle {
		// 丢弃最久未用的空闲连接。
		p.discarded++
		p.idle = p.idle[1:]
	}
	return nil
}

// newConnLocked 建立一条新连接并置为在用，id 单调递增且不会重复。
func (p *Pool) newConnLocked() int {
	p.nextID++
	id := p.nextID
	p.created++
	p.inUse[id] = struct{}{}
	return id
}

// popIdleLocked 取出一个空闲连接并置为在用。
func (p *Pool) popIdleLocked() (int, bool) {
	n := len(p.idle)
	if n == 0 {
		return 0, false
	}
	id := p.idle[n-1]
	p.idle = p.idle[:n-1]
	p.inUse[id] = struct{}{}
	return id, true
}

// takeLocked 尝试立即取一条连接，复用优先，名额内新建。
func (p *Pool) takeLocked() (id int, reused bool, ok bool) {
	if id, reused = p.popIdleLocked(); reused {
		return id, true, true
	}
	if len(p.inUse) < p.max {
		return p.newConnLocked(), false, true
	}
	return 0, false, false
}

// Get 非阻塞取连接：有空闲则复用，否则在名额内新建，名额耗尽返回 ErrFull。
// ErrFull 表示“应等待或稍后重试”，调用方应改用 Acquire 排队，而不是绕过池
// 自行建连——绕过池会让存活连接数突破名额。
func (p *Pool) Get() (int, error) {
	start := time.Now()
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return 0, model.ErrClosed
	}
	id, reused, ok := p.takeLocked()
	if !ok {
		p.rejects++
		return 0, model.ErrFull
	}
	p.acquired++
	if reused {
		p.reused++
	}
	p.acquireWaitTotal += time.Since(start)
	return id, nil
}

// Acquire 阻塞取连接，直到有空闲/名额、ctx 结束或池关闭。
// 排队时归还方直接移交连接，取用方无需轮询。
func (p *Pool) Acquire(ctx context.Context) (int, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}

	start := time.Now()
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return 0, model.ErrClosed
	}
	if id, reused, ok := p.takeLocked(); ok {
		p.acquired++
		if reused {
			p.reused++
		}
		p.acquireWaitTotal += time.Since(start)
		p.mu.Unlock()
		return id, nil
	}

	w := &waiter{ch: make(chan int, 1), enq: start}
	p.waiters = append(p.waiters, w)
	p.mu.Unlock()

	select {
	case id := <-w.ch:
		// 归还方已在锁内完成计数与移交。
		return id, nil
	case <-ctx.Done():
		p.mu.Lock()
		if w.done {
			p.mu.Unlock()
			return <-w.ch, nil
		}
		p.removeWaiterLocked(w)
		p.failed++
		p.mu.Unlock()
		return 0, ctx.Err()
	case <-p.closedCh:
		p.mu.Lock()
		if w.done {
			p.mu.Unlock()
			return <-w.ch, nil
		}
		p.removeWaiterLocked(w)
		p.failed++
		p.mu.Unlock()
		return 0, model.ErrClosed
	}
}

// AcquireTimeout 是带超时的阻塞取用；d<=0 等价于一次非阻塞 Get。
func (p *Pool) AcquireTimeout(d time.Duration) (int, error) {
	if d <= 0 {
		return p.Get()
	}
	ctx, cancel := context.WithTimeout(context.Background(), d)
	defer cancel()
	return p.Acquire(ctx)
}

// removeWaiterLocked 从队列中摘除等待者，保持其余等待者的 FIFO 顺序。
func (p *Pool) removeWaiterLocked(w *waiter) {
	for i, x := range p.waiters {
		if x == w {
			copy(p.waiters[i:], p.waiters[i+1:])
			p.waiters[len(p.waiters)-1] = nil
			p.waiters = p.waiters[:len(p.waiters)-1]
			return
		}
	}
}

// handoffLocked 把 id 直接移交给队首等待者并记一次取用。
// reused 表示这条连接是既有连接（归还复用）而非新建。
func (p *Pool) handoffLocked(id int, reused bool) bool {
	if len(p.waiters) == 0 {
		return false
	}
	w := p.waiters[0]
	p.waiters = p.waiters[1:]
	w.done = true
	p.inUse[id] = struct{}{}
	p.acquired++
	if reused {
		p.reused++
	}
	p.waitServed++
	now := time.Now()
	p.acquireWaitTotal += now.Sub(w.enq)
	p.queueWaitTotal += now.Sub(w.enq)
	w.ch <- id
	return true
}

// Put 归还连接。只有当前确实在用的连接才会回到空闲队列；重复归还、伪造 id
// 或已废弃的连接被忽略，不会让空闲队列多出条目，也不会突破名额。
// 池已关闭时归还即废弃。
func (p *Pool) Put(id int) {
	p.mu.Lock()
	if _, ok := p.inUse[id]; !ok {
		p.mu.Unlock()
		return
	}
	delete(p.inUse, id)
	if p.closed {
		p.discarded++
		p.mu.Unlock()
		return
	}
	if p.handoffLocked(id, true) {
		p.mu.Unlock()
		return
	}
	if len(p.idle) >= p.maxIdle {
		// 空闲已满：淘汰最久未用的空闲连接，保留刚归还的热连接。
		p.discarded++
		copy(p.idle, p.idle[1:])
		p.idle = p.idle[:len(p.idle)-1]
	}
	p.idle = append(p.idle, id)
	p.mu.Unlock()
}

// Discard 废弃一条不可用连接（在用或空闲均可），返回是否找到该连接。
// 名额随即释放；若有取用者排队，会新建一条连接顶替并直接移交，等待方不被饿死。
func (p *Pool) Discard(id int) bool {
	p.mu.Lock()
	if _, ok := p.inUse[id]; ok {
		delete(p.inUse, id)
	} else {
		idx := -1
		for i, x := range p.idle {
			if x == id {
				idx = i
				break
			}
		}
		if idx < 0 {
			p.mu.Unlock()
			return false
		}
		p.idle = append(p.idle[:idx], p.idle[idx+1:]...)
	}
	p.discarded++
	if !p.closed && len(p.waiters) > 0 && len(p.inUse)+len(p.idle) < p.max {
		id2 := p.newConnLocked()
		p.handoffLocked(id2, false)
	}
	p.mu.Unlock()
	return true
}

// Close 关闭池：丢弃所有空闲连接，唤醒等待者返回 ErrClosed。
// 已借出的连接仍由调用方持有，之后归还即废弃。重复调用无副作用。
func (p *Pool) Close() error {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil
	}
	p.closed = true
	close(p.closedCh)
	p.discarded += len(p.idle)
	p.idle = nil
	p.mu.Unlock()
	return nil
}

// Stats 返回一致快照。
func (p *Pool) Stats() Stats {
	p.mu.Lock()
	defer p.mu.Unlock()
	return Stats{
		Max:              p.max,
		MaxIdle:          p.maxIdle,
		InUse:            len(p.inUse),
		Idle:             len(p.idle),
		Live:             len(p.inUse) + len(p.idle),
		Created:          p.created,
		Discarded:        p.discarded,
		Acquired:         p.acquired,
		Reused:           p.reused,
		Rejects:          p.rejects,
		Failed:           p.failed,
		Queued:           len(p.waiters),
		WaitServed:       p.waitServed,
		AcquireWaitTotal: p.acquireWaitTotal,
		QueueWaitTotal:   p.queueWaitTotal,
	}
}

// InUse 返回在用连接数。
func (p *Pool) InUse() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.inUse)
}

// Idle 返回空闲连接数。
func (p *Pool) Idle() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.idle)
}

// Waits 返回非阻塞 Get 因名额耗尽而失败的累计次数。
func (p *Pool) Waits() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.rejects
}
