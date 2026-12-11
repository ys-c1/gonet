// Package tlssession 管理 TLS 会话复用票（session ticket）的签发、复用与过期。
//
// 一张票由 ID、复用上限 Max 和整数时钟上的过期时刻 Expire 描述：Put 签发或覆盖
// 票据；Resume 在“票存在、未过期、复用次数未到 Max”三者同时成立时，在锁内把
// Uses 加一，对应一次会话恢复握手成功；否则返回 false，调用方应回退到完整握手。
//
// 旧实现的 Resume 是“读出值副本—判断—自增—写回 map”且全程无锁，并发握手时
// 多个 goroutine 会拿到同一个旧 Uses 并各自写回，自增丢失，Max=2 的票能被
// 放行 6 次甚至更多，-race 也会报数据竞争。这里把 check-then-act 收进同一把
// 互斥锁，同一张票的成功复用次数严格等于 Max。
//
// 内存上有两条回收路径：Resume 是 O(1) 热点路径，不做全表扫描；Purge 按调用方
// 时钟批量清理过期票，适合后台周期任务；New(WithCap(n)) 再给表加 LRU 条数
// 上限，超容淘汰最久未用的票，表大小不随签发量无限增长。
package tlssession

import (
	"container/list"
	"sync"
	"time"

	"gonet/internal/model"
)

// Ticket 是会话票。Expire 是调用方整数时钟上的过期时刻（例如
// time.Now().UnixMilli() 作为毫秒时钟），约定 Expire <= now 即已过期。
// Uses 是已成功复用次数，正常由 Store 在 Resume 时维护。
type Ticket struct {
	ID     string
	Uses   int
	Max    int
	Expire int
}

// Stats 是 Store 在同一把锁内取出的一致快照。
type Stats struct {
	Tickets int // 当前表内票据条数

	Cap int // 条数上限；0 表示不限制

	Issued  int64 // Put 成功次数（含同 ID 覆盖）
	Resumes int64 // Resume 调用总数

	Reused  int64 // 复用成功总次数
	UsesSum int64 // 表内全部票据 Uses 之和（零初值签发时恒等于 Reused）

	RejectMissing int64 // 票据 ID 不存在
	RejectExpired int64 // 票据已过期
	RejectMaxUses int64 // 复用次数已达 Max

	Evicted int64 // LRU 超容淘汰条数
	Purged  int64 // Purge 清理的过期条数

	ResumeLatency time.Duration // 全部 Resume 耗时之和（含等锁时间）
	ResumeMax     time.Duration // 单次 Resume 最大耗时
}

// AvgResumeLatency 返回单次 Resume 的平均耗时。
func (s Stats) AvgResumeLatency() time.Duration {
	if s.Resumes <= 0 {
		return 0
	}
	return s.ResumeLatency / time.Duration(s.Resumes)
}

// Consistent 校验记账恒等式：每次 Resume 恰好落入成功或三种拒绝之一，
// 且有容量上限时表内条数不超过 Cap。
func (s Stats) Consistent() bool {
	return s.Resumes == s.Reused+s.RejectMissing+s.RejectExpired+s.RejectMaxUses &&
		s.Reused <= s.Resumes &&
		s.Tickets >= 0 &&
		(s.Cap == 0 || s.Tickets <= s.Cap)
}

// Option 配置 Store。
type Option func(*Store)

// WithCap 设置表内票据条数上限。新票写入导致超容时，淘汰 LRU 链表最久未用
// 的票。n<=0 表示不限制条数（过期票仍可由 Purge 回收）。
func WithCap(n int) Option {
	return func(s *Store) {
		if n > 0 {
			s.cap = n
		}
	}
}

// entry 是表内一条记录：ticket 是对外的票结构，node 是它在 LRU 链表中的节点，
// 链表节点的 Value 指回本 entry。
type entry struct {
	ticket Ticket
	node   *list.Element
}

// Store 是并发安全的会话票据表。
type Store struct {
	mu    sync.Mutex
	cap   int
	items map[string]*entry
	lru   *list.List // 前端最近使用，后端最久未用

	issued        int64
	resumes       int64
	reused        int64
	rejectMissing int64
	rejectExpired int64
	rejectMaxUses int64
	evicted       int64
	purged        int64

	latencyTotal time.Duration
	latencyMax   time.Duration
}

// New 建表。不传 Option 时表无条数上限；需要内存上界时用 New(WithCap(n))。
// 保留无参调用方式，既有代码与测试无需改动。
func New(opts ...Option) *Store {
	s := &Store{
		items: make(map[string]*entry),
		lru:   list.New(),
	}
	for _, opt := range opts {
		opt(s)
	}
	return s
}

// Put 保存票据；同 ID 再次写入视为覆盖，以新 Ticket 为准并把它刷新为最近使用。
// ID 为空、Max<=0 或 Expire<0 返回 model.ErrBadOption。
func (s *Store) Put(t Ticket) error {
	if t.ID == "" || t.Max <= 0 || t.Expire < 0 {
		return model.ErrBadOption
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	s.issued++
	if e, ok := s.items[t.ID]; ok {
		e.ticket = t
		s.lru.MoveToFront(e.node)
		return nil
	}

	e := &entry{ticket: t}
	e.node = s.lru.PushFront(e)
	s.items[t.ID] = e

	if s.cap > 0 && s.lru.Len() > s.cap {
		oldest := s.lru.Back()
		victim := oldest.Value.(*entry)
		s.lru.Remove(oldest)
		delete(s.items, victim.ticket.ID)
		s.evicted++
	}
	return nil
}

// Resume 尝试复用 id 对应的票据，now 是调用方整数时钟的当前时刻。
// 成功返回 true 且该票 Uses 加一；票不存在、Expire<=now 或 Uses>=Max 时
// 返回 false 且不修改 Uses。整个判断与自增在同一把锁内完成，并发调用下
// 同一张票最多放行 Max 次。
func (s *Store) Resume(id string, now int) (ok bool) {
	start := time.Now()

	s.mu.Lock()
	defer func() {
		d := time.Since(start)
		s.resumes++
		s.latencyTotal += d
		if d > s.latencyMax {
			s.latencyMax = d
		}
		s.mu.Unlock()
	}()

	e, exists := s.items[id]
	if !exists {
		s.rejectMissing++
		return false
	}
	if e.ticket.Expire <= now {
		s.rejectExpired++
		return false
	}
	if e.ticket.Uses >= e.ticket.Max {
		s.rejectMaxUses++
		return false
	}

	e.ticket.Uses++
	s.reused++
	s.lru.MoveToFront(e.node)
	return true
}

// UsesOf 返回某张票当前的已复用次数；票不在表中时第二个返回值为 false。
func (s *Store) UsesOf(id string) (int, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e, ok := s.items[id]
	if !ok {
		return 0, false
	}
	return e.ticket.Uses, true
}

// Purge 删除所有满足 Expire<=now 的过期票，返回删除条数。
// 这是 O(n) 全表扫描，应放在后台清扫或周期性任务里调用，不要放进每次握手
// 的热路径；热点上的过期判断本身是 O(1)。
func (s *Store) Purge(now int) int {
	s.mu.Lock()
	defer s.mu.Unlock()

	n := 0
	for id, e := range s.items {
		if e.ticket.Expire <= now {
			s.lru.Remove(e.node)
			delete(s.items, id)
			n++
		}
	}
	s.purged += int64(n)
	return n
}

// Stats 返回当前一致快照。
func (s *Store) Stats() Stats {
	s.mu.Lock()
	defer s.mu.Unlock()

	usesSum := int64(0)
	for _, e := range s.items {
		usesSum += int64(e.ticket.Uses)
	}
	return Stats{
		Tickets:       len(s.items),
		Cap:           s.cap,
		Issued:        s.issued,
		Resumes:       s.resumes,
		Reused:        s.reused,
		UsesSum:       usesSum,
		RejectMissing: s.rejectMissing,
		RejectExpired: s.rejectExpired,
		RejectMaxUses: s.rejectMaxUses,
		Evicted:       s.evicted,
		Purged:        s.purged,
		ResumeLatency: s.latencyTotal,
		ResumeMax:     s.latencyMax,
	}
}

// ReuseRatio 返回复用率：复用次数除以尝试次数。tries<=0 时返回 0。
func ReuseRatio(tries, resumed int) float64 {
	if tries <= 0 {
		return 0
	}
	return float64(resumed) / float64(tries)
}
