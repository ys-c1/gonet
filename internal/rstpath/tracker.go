package rstpath

import (
	"sync"
	"time"

	"gonet/internal/model"
)

// 事故背景：连接被对端重置（RST）时，发送缓冲里还有 120KiB 未发数据，
// 其中 40KiB 被静默丢弃——既没有进入任何计数器，也没有从待发字节里扣掉，
// 于是“已接受 = 已发送 + 已丢弃”的账永远对不上。重置路径还只改了连接
// 上的一个布尔标志，没有把句柄从登记表里摘掉，1200 条连接重置后句柄
// 仍然占着，长期运行必然泄漏。
//
// Tracker 为重置路径补齐三件事：
//   - 每个字节都有去向：Open/Write 计入 Accepted，Send 计入 Sent，
//     Reset 把剩余待发字节计入 Discarded，任何时刻
//     Accepted == Sent + Discarded + Pending，不存在静默丢弃；
//   - 重置即摘链：Reset 在同一临界区内清零缓冲、标记释放并删除句柄，
//     同一句柄再次重置只会得到 ErrNotFound，不会重复记账；
//   - 记账有界：句柄定长开销与待发字节合计不超过 MemoryBudgetBytes。
//
// 重置只做 O(1) 的整数记账与 map 删除，不触达 I/O，满足 1ms 预算。
// 所有方法并发安全，快照（Stats/Consistent）在同一把锁内读出，因此并发
// 重置时各协程观测到的句柄数与重置次数始终自洽。

// 验收预算与定长记账口径。
const (
	// MemoryBudgetBytes 是句柄记账与待发缓冲的合计内存上限。
	MemoryBudgetBytes int64 = 64 << 20
	// HandleBytes 是单个连接句柄的定长记账开销。
	HandleBytes = 64
	// ResetBudget 是单次重置的时延上限。重置路径只有 O(1) 记账与摘链。
	ResetBudget = time.Millisecond
)

// link 是 Tracker 内一条已登记连接的账目。
type link struct {
	id       int
	pending  int64 // 未发送、重置时会被丢弃的字节
	released bool  // 已摘链标记；正常不会留在表中
}

// Tracker 管理连接句柄与待发字节的记账，所有方法并发安全。
type Tracker struct {
	mu        sync.Mutex
	budget    int64
	conns     map[int]*link
	next      int
	accepted  int64
	sent      int64
	discarded int64
	pending   int64
	resets    int
	maxReset  time.Duration
}

// NewTracker 建一个按默认预算（64MiB）记账的 Tracker。
func NewTracker() *Tracker {
	return newTracker(MemoryBudgetBytes)
}

// newTracker 用指定预算建 Tracker，主要供预算边界测试使用。
func newTracker(budget int64) *Tracker {
	if budget < 0 {
		budget = 0
	}
	return &Tracker{budget: budget, conns: make(map[int]*link)}
}

// MemoryBytes 返回 conns 条连接的句柄记账开销。
func MemoryBytes(conns int) int64 {
	if conns <= 0 {
		return 0
	}
	return int64(conns) * HandleBytes
}

// MaxConns 返回默认预算在零缓冲时可容纳的句柄数。
func MaxConns() int { return int(MemoryBudgetBytes / HandleBytes) }

// usedLocked 返回当前占用的预算：句柄定长开销 + 待发字节。
func (t *Tracker) usedLocked() int64 {
	return int64(len(t.conns))*HandleBytes + t.pending
}

// linkLocked 取出未释放的句柄，调用方必须持锁。
func (t *Tracker) linkLocked(id int) (*link, error) {
	c, ok := t.conns[id]
	if !ok || c.released {
		return nil, model.ErrNotFound
	}
	return c, nil
}

// Open 登记一条连接并返回句柄。buffered 是登记时已在发送缓冲里的字节，
// 不得超过剩余预算，否则返回 model.ErrFull；负数返回 model.ErrBadOption。
func (t *Tracker) Open(buffered int) (int, error) {
	if buffered < 0 {
		return 0, model.ErrBadOption
	}
	t.mu.Lock()
	defer t.mu.Unlock()

	if t.usedLocked()+HandleBytes+int64(buffered) > t.budget {
		return 0, model.ErrFull
	}
	id := t.next
	t.next++
	t.conns[id] = &link{id: id, pending: int64(buffered)}
	t.pending += int64(buffered)
	t.accepted += int64(buffered)
	return id, nil
}

// Write 向连接追加 n 个待发字节，计入 Accepted；超出预算返回 ErrFull。
// 句柄不存在（已重置）返回 ErrNotFound。
func (t *Tracker) Write(id, n int) error {
	if n < 0 {
		return model.ErrBadOption
	}
	t.mu.Lock()
	defer t.mu.Unlock()

	c, err := t.linkLocked(id)
	if err != nil {
		return err
	}
	if n == 0 {
		return nil
	}
	if t.usedLocked()+int64(n) > t.budget {
		return model.ErrFull
	}
	c.pending += int64(n)
	t.pending += int64(n)
	t.accepted += int64(n)
	return nil
}

// Send 把 n 个待发字节发出去，计入 Sent；n 超过当前待发字节返回 ErrFull。
// 句柄不存在（已重置）返回 ErrNotFound。
func (t *Tracker) Send(id, n int) error {
	if n < 0 {
		return model.ErrBadOption
	}
	t.mu.Lock()
	defer t.mu.Unlock()

	c, err := t.linkLocked(id)
	if err != nil {
		return err
	}
	if int64(n) > c.pending {
		return model.ErrFull
	}
	c.pending -= int64(n)
	t.pending -= int64(n)
	t.sent += int64(n)
	return nil
}

// Reset 立即断开连接：把剩余待发字节计入 Discarded 并摘除句柄。
// 返回本次被丢弃的字节数。句柄已释放时返回 0 与 ErrNotFound，且不重复记账。
// 返回 0 是合法结果（缓冲为空时重置），不是错误。
func (t *Tracker) Reset(id int) (int, error) {
	start := time.Now()
	t.mu.Lock()
	defer t.mu.Unlock()

	c, err := t.linkLocked(id)
	if err != nil {
		return 0, err
	}
	n := int(c.pending)
	c.pending = 0
	c.released = true

	t.discarded += int64(n)
	t.pending -= int64(n)
	if t.pending < 0 {
		t.pending = 0
	}
	delete(t.conns, id)
	t.resets++

	if d := time.Since(start); d > t.maxReset {
		t.maxReset = d
	}
	return n, nil
}

// Pending 返回指定连接当前的待发字节。
func (t *Tracker) Pending(id int) (int, error) {
	t.mu.Lock()
	defer t.mu.Unlock()

	c, err := t.linkLocked(id)
	if err != nil {
		return 0, err
	}
	return int(c.pending), nil
}

// Handles 返回当前仍被占用的句柄数。
func (t *Tracker) Handles() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return len(t.conns)
}

// DiscardedBytes 返回累计被重置丢弃的字节数。
func (t *Tracker) DiscardedBytes() int64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.discarded
}

// Leaked 返回已标记释放却仍留在登记表里的句柄数；正常恒为 0。
func (t *Tracker) Leaked() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	n := 0
	for _, c := range t.conns {
		if c.released {
			n++
		}
	}
	return n
}

// Stats 是一次原子快照。Unaccounted 是账目缺口，正常恒为 0。
type Stats struct {
	Handles     int
	Accepted    int64
	Sent        int64
	Discarded   int64
	Pending     int64
	Unaccounted int64
	Resets      int
	MaxReset    time.Duration
	BudgetBytes int64
}

// Stats 返回计数快照。所有字段在同一临界区读出，并发重置时也自洽。
func (t *Tracker) Stats() Stats {
	t.mu.Lock()
	defer t.mu.Unlock()
	return Stats{
		Handles:     len(t.conns),
		Accepted:    t.accepted,
		Sent:        t.sent,
		Discarded:   t.discarded,
		Pending:     t.pending,
		Unaccounted: t.accepted - t.sent - t.discarded - t.pending,
		Resets:      t.resets,
		MaxReset:    t.maxReset,
		BudgetBytes: t.budget,
	}
}

// Consistent 校验账目自洽：字节守恒、非负，且占用不超预算。
func (t *Tracker) Consistent() bool {
	t.mu.Lock()
	defer t.mu.Unlock()

	if t.accepted < 0 || t.sent < 0 || t.discarded < 0 || t.pending < 0 {
		return false
	}
	if t.accepted != t.sent+t.discarded+t.pending {
		return false
	}
	if t.usedLocked() > t.budget {
		return false
	}
	for _, c := range t.conns {
		if c.pending < 0 || c.released {
			return false
		}
	}
	return true
}
