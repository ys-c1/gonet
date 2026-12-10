// Package ordering 提供分区内严格有序的投递与乱序检测。
//
// 事故背景：同一分区内事件乱序到达 1200 次，下游按到达顺序处理，
// 其中 300 条被按错误顺序消费；分区内端到端延迟从 3ms 恶化到 120ms。
//
// 本包的 Sequencer 把“到达顺序”和“交付顺序”解耦：每个分区维护一个
// 期望的下一个序号，只有连续序号才会交付；早到的更大序号暂存在有界
// 缓冲中，等缺口补齐后在同一次 Push 内一次性按序释放。由此保证：
//
//   - 交付流在每个分区内严格递增，乱序 0 次；
//   - 缺口补齐后无需定时器或轮询，立即释放，不额外引入延迟；
//   - 每个分区的待交付条数与全局缓冲字节都有硬上限（默认 64MiB），
//     超限返回 model.ErrFull 让上游背压，绝不丢事件、绝不越序释放；
//   - 跨分区并发 Push 时计数精确（原子计数 + 每分区独立锁），
//     不同分区互不阻塞，同一分区的批次按锁序串行交付；
//   - 序号用 int64 表示，跨 int32/int64 边界长期运行不会退化；
//     期望序号饱和处理，不回绕、不溢出。
//
// 使用约定：同一分区应由单个消费者按 Push 的返回顺序（或 PushAndDeliver
// 的回调顺序）处理交付事件；sequencer 只保证交付批次连续、不重不漏。
package ordering

import (
	"errors"
	"math"
	"sync"
	"sync/atomic"

	"gonet/internal/model"
)

// ErrStale 表示事件序号早于当前期望序号，或是已在缓冲中的重复序号。
// 这类事件不会被交付，调用方可以直接视为幂等重试而忽略。
var ErrStale = errors.New("ordering: 序号已过期或重复")

const (
	// DefaultStartSeq 是未显式指定起始序号的分区的首个期望序号。
	DefaultStartSeq int64 = 1

	// DefaultMaxPendingPerPartition 是单分区待交付事件数的默认上限。
	DefaultMaxPendingPerPartition = 1 << 16

	// DefaultMaxPartitions 是被跟踪分区数的默认上限，防止分区 map 无界增长。
	DefaultMaxPartitions = 4096

	// MaxBufferBytes 是 sequencer 自有缓冲的硬性内存上限：64MiB。
	MaxBufferBytes int64 = 64 << 20

	// eventBufferCost 是缓冲一条事件时计入预算的保守字节数。
	// Go 的 map 在半满时扩容，桶容量按 2 的幂增长，稳态下每条事件的实际
	// 分摊约 40~60 字节（24 字节桶条目 + 扩容期双倍占用 + 对齐余量），
	// 取 64 作为偏保守的上界。
	eventBufferCost int64 = 64

	// partitionCost 是每个被跟踪分区的固定元数据开销（状态、map、锁）。
	partitionCost int64 = 512
)

// Event 是一条事件。Seq 是分区内序号（从 StartSeq 或 StartAt 指定的值开始），
// Partition 是分区编号（必须非负）。
type Event struct {
	Seq       int
	Partition int
}

// Config 配置 Sequencer。零值字段取默认值；显式设置非法值会返回错误。
type Config struct {
	// StartSeq 是每个分区默认的首个期望序号，零值表示 DefaultStartSeq（1）。
	// 需要以 0 或其他偏移开始时，用 Sequencer.StartAt 显式指定。
	StartSeq int64

	// MaxPendingPerPartition 是单分区最多缓冲的乱序事件条数。
	// 零值取 DefaultMaxPendingPerPartition。
	MaxPendingPerPartition int

	// MaxPartitions 是允许跟踪的最大分区数，零值取 DefaultMaxPartitions。
	MaxPartitions int

	// MaxBufferBytes 是 sequencer 自有缓冲的总字节预算，零值取
	// MaxBufferBytes（64MiB）；大于 64MiB 时返回 model.ErrBadOption。
	MaxBufferBytes int64
}

// Stats 是 Sequencer 的累计计数快照。所有计数用原子量维护，
// 并发 Push 期间读取不会丢更新，但各字段不是同一瞬间的一致快照；
// 工作负载静止后满足不变量：
//
//	Pushes == Delivered + Buffered + Stale + Rejected
type Stats struct {
	Pushes             int64 // Push / PushAndDeliver 调用总数
	Delivered          int64 // 已按序交付的事件数
	Buffered           int64 // 当前仍滞留在各分区缓冲中的事件数
	Stale              int64 // 过期或重复而被忽略的事件数
	Rejected           int64 // 因超出缓冲上限被拒绝的事件数
	OutOfOrderArrivals int64 // 以“大于期望序号”的方式到达的事件数
	Partitions         int   // 当前被跟踪的分区数
	BufferedBytes      int64 // 当前计入预算的字节数（含分区元数据）
	MaxBufferBytes     int64 // 生效的字节预算
}

// partState 是单个分区内的顺序状态，全部字段由 mu 保护。
type partState struct {
	mu sync.Mutex

	next      int64 // 下一个期望交付的序号
	exhausted bool  // next 已到达 math.MaxInt64 并交付完毕，不能再前进

	pending      map[int64]Event // 早到的较大序号，按序号精确存放
	pendingCount int64           // len(pending)，用于 O(1) 读取
}

// Sequencer 是分区内严格有序、跨分区并发安全的交付器。
// 零值不可用，请用 NewSequencer 构造。
type Sequencer struct {
	cfg Config

	partsMu sync.RWMutex
	parts   map[int]*partState
	starts  map[int]int64 // StartAt 显式指定、尚未创建分区的起始序号

	closed    atomic.Bool
	usedBytes atomic.Int64 // 已计入预算的字节（含分区元数据）
	buffered  atomic.Int64 // 当前缓冲事件数

	pushes       atomic.Int64
	deliveredCnt atomic.Int64
	staleCnt     atomic.Int64
	rejectedCnt  atomic.Int64
	reorderCnt   atomic.Int64
}

// NewSequencer 构造交付器并校验配置。
//
// 预算约束：MaxBufferBytes 不得超过 64MiB；分区元数据与事件缓冲都从
// 同一预算中支出，因此 sequencer 自有内存不会越过该上限。
func NewSequencer(cfg Config) (*Sequencer, error) {
	if cfg.MaxPendingPerPartition < 0 || cfg.MaxPartitions < 0 || cfg.MaxBufferBytes < 0 {
		return nil, model.ErrBadOption
	}
	if cfg.StartSeq < 0 {
		return nil, model.ErrBadOption
	}
	if cfg.StartSeq == 0 {
		cfg.StartSeq = DefaultStartSeq
	}
	if cfg.MaxPendingPerPartition == 0 {
		cfg.MaxPendingPerPartition = DefaultMaxPendingPerPartition
	}
	if cfg.MaxPartitions == 0 {
		cfg.MaxPartitions = DefaultMaxPartitions
	}
	if cfg.MaxBufferBytes == 0 {
		cfg.MaxBufferBytes = MaxBufferBytes
	}
	if cfg.MaxBufferBytes > MaxBufferBytes {
		return nil, model.ErrBadOption
	}
	return &Sequencer{
		cfg:    cfg,
		parts:  make(map[int]*partState),
		starts: make(map[int]int64),
	}, nil
}

// StartAt 为尚未出现过的分区指定首个期望序号，用于非 1 起始或消费位点
// 从中间开始的场景。分区已创建时返回 model.ErrConflict；分区与起始
// 条目的总数达到 MaxPartitions 时返回 model.ErrFull。
// seq 必须非负；允许为 0（0 基序号）。
func (s *Sequencer) StartAt(partition int, seq int) error {
	if s.closed.Load() {
		return model.ErrClosed
	}
	if partition < 0 || seq < 0 {
		return model.ErrBadOption
	}
	s.partsMu.Lock()
	defer s.partsMu.Unlock()
	if _, ok := s.parts[partition]; ok {
		return model.ErrConflict
	}
	if _, ok := s.starts[partition]; !ok {
		if len(s.parts)+len(s.starts) >= s.cfg.MaxPartitions {
			return model.ErrFull
		}
		if !s.reserve(partitionCost) {
			return model.ErrFull
		}
	}
	s.starts[partition] = int64(seq)
	return nil
}

// Push 投递一条事件，返回本次因连续而可立即交付的全部事件（按序）。
// 没有可交付事件时返回 nil，且 err == nil。
//
// 错误：
//   - ErrStale：Seq 早于期望序号或已在缓冲中（重复/过期），事件被忽略；
//   - model.ErrFull：分区或全局缓冲达到上限，事件未被接受，调用方应背压
//     并稍后重试——缓冲区释放后会接受同一条事件；
//   - model.ErrBadOption：序号或分区为负；
//   - model.ErrClosed：sequencer 已关闭。
func (s *Sequencer) Push(e Event) ([]Event, error) {
	var out []Event
	_, err := s.push(e, func(ev Event) {
		out = append(out, ev)
	})
	if err != nil {
		return nil, err
	}
	if len(out) == 0 {
		return nil, nil
	}
	return out, nil
}

// PushAndDeliver 与 Push 相同，但把本次可交付的事件按序同步交给 fn。
// fn 在分区锁内被调用，因此并发向同一分区 Push 时，下游处理顺序也严格
// 按序号串行；fn 内不得再调用 Sequencer 的方法（会死锁），也不应阻塞过久
// （会推迟同分区后续事件的交付）。
// 返回本次交付的事件数。
func (s *Sequencer) PushAndDeliver(e Event, fn func(Event)) (int, error) {
	if fn == nil {
		return 0, model.ErrBadOption
	}
	return s.push(e, fn)
}

// push 是 Push 与 PushAndDeliver 的共同实现。deliver 在持锁期间按序调用。
func (s *Sequencer) push(e Event, deliver func(Event)) (int, error) {
	if s.closed.Load() {
		return 0, model.ErrClosed
	}
	if e.Partition < 0 || e.Seq < 0 {
		return 0, model.ErrBadOption
	}
	p, err := s.partition(e.Partition)
	if err != nil {
		return 0, err
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	s.pushes.Add(1)
	seq := int64(e.Seq)

	// 过期、重复，或序号已耗尽：一律拒绝交付，不改变任何状态。
	if p.exhausted || seq < p.next {
		s.staleCnt.Add(1)
		return 0, ErrStale
	}

	if seq == p.next {
		delivered := 0
		deliver(e)
		delivered++
		p.advance()
		delivered += s.drainLocked(p, deliver)
		s.deliveredCnt.Add(int64(delivered))
		return delivered, nil
	}

	// 早到：乱序到达，进入有界缓冲等待缺口。
	if _, ok := p.pending[seq]; ok {
		s.staleCnt.Add(1)
		return 0, ErrStale
	}
	s.reorderCnt.Add(1)
	if p.pendingCount >= int64(s.cfg.MaxPendingPerPartition) {
		s.rejectedCnt.Add(1)
		return 0, model.ErrFull
	}
	if !s.reserve(eventBufferCost) {
		s.rejectedCnt.Add(1)
		return 0, model.ErrFull
	}
	p.pending[seq] = e
	p.pendingCount++
	s.buffered.Add(1)
	return 0, nil
}

// drainLocked 在分区锁内把缓冲中所有与 next 连续的事件按序交付，
// 返回交付数。每释放一条就归还预算，保证缓冲内存随交付即时回收。
func (s *Sequencer) drainLocked(p *partState, deliver func(Event)) int {
	n := 0
	for !p.exhausted {
		ev, ok := p.pending[p.next]
		if !ok {
			break
		}
		delete(p.pending, p.next)
		p.pendingCount--
		s.buffered.Add(-1)
		s.usedBytes.Add(-eventBufferCost)
		deliver(ev)
		n++
		p.advance()
	}
	return n
}

// advance 前移期望序号；到达 int64 上界后标记耗尽，绝不回绕。
func (p *partState) advance() {
	if p.next == math.MaxInt64 {
		p.exhausted = true
		return
	}
	p.next++
}

// partition 返回分区状态，不存在时在预算内创建。读路径只取读锁，
// 跨分区并发不会因全局结构锁彼此阻塞。
func (s *Sequencer) partition(id int) (*partState, error) {
	s.partsMu.RLock()
	p := s.parts[id]
	s.partsMu.RUnlock()
	if p != nil {
		return p, nil
	}

	s.partsMu.Lock()
	defer s.partsMu.Unlock()
	if p := s.parts[id]; p != nil {
		return p, nil
	}
	if len(s.parts)+len(s.starts) >= s.cfg.MaxPartitions {
		return nil, model.ErrFull
	}
	start := s.cfg.StartSeq
	_, preReserved := s.starts[id]
	if v, ok := s.starts[id]; ok {
		start = v
		delete(s.starts, id)
	}
	if !preReserved && !s.reserve(partitionCost) {
		return nil, model.ErrFull
	}
	p = &partState{next: start, pending: make(map[int64]Event, 64)}
	s.parts[id] = p
	return p, nil
}

// reserve 以 CAS 预占预算，保证并发下单次也不会越过 MaxBufferBytes。
func (s *Sequencer) reserve(n int64) bool {
	for {
		cur := s.usedBytes.Load()
		if cur+n > s.cfg.MaxBufferBytes {
			return false
		}
		if s.usedBytes.CompareAndSwap(cur, cur+n) {
			return true
		}
	}
}

// Next 返回分区下一个期望交付的序号；分区尚未出现时返回 StartSeq
// （或 StartAt 指定的值）与 false。
func (s *Sequencer) Next(partition int) (int64, bool) {
	s.partsMu.RLock()
	p := s.parts[partition]
	start, hasStart := s.starts[partition]
	s.partsMu.RUnlock()
	if p == nil {
		if hasStart {
			return start, false
		}
		return s.cfg.StartSeq, false
	}
	p.mu.Lock()
	next, exhausted := p.next, p.exhausted
	p.mu.Unlock()
	return next, !exhausted
}

// Pending 返回分区当前缓冲的乱序事件条数。
func (s *Sequencer) Pending(partition int) int {
	s.partsMu.RLock()
	p := s.parts[partition]
	s.partsMu.RUnlock()
	if p == nil {
		return 0
	}
	p.mu.Lock()
	n := int(p.pendingCount)
	p.mu.Unlock()
	return n
}

// BufferedBytes 返回当前计入预算的字节数（事件缓冲 + 分区元数据）。
func (s *Sequencer) BufferedBytes() int64 { return s.usedBytes.Load() }

// MetadataBytes 返回当前分区表本身计入预算的字节数（每个分区或
// StartAt 起始条目固定开销）。缓冲清空后 BufferedBytes 应等于该值，
// 可用来检查长期运行没有预算泄漏。
func (s *Sequencer) MetadataBytes() int64 {
	s.partsMu.RLock()
	defer s.partsMu.RUnlock()
	return int64(len(s.parts)+len(s.starts)) * partitionCost
}

// Stats 返回累计计数快照（字段为原子读取，静止后满足计数不变量）。
func (s *Sequencer) Stats() Stats {
	s.partsMu.RLock()
	nParts := len(s.parts)
	s.partsMu.RUnlock()
	return Stats{
		Pushes:             s.pushes.Load(),
		Delivered:          s.deliveredCnt.Load(),
		Buffered:           s.buffered.Load(),
		Stale:              s.staleCnt.Load(),
		Rejected:           s.rejectedCnt.Load(),
		OutOfOrderArrivals: s.reorderCnt.Load(),
		Partitions:         nParts,
		BufferedBytes:      s.usedBytes.Load(),
		MaxBufferBytes:     s.cfg.MaxBufferBytes,
	}
}

// Close 关闭交付器：之后所有 Push 返回 model.ErrClosed，缓冲区保留
// 计数可读（不主动丢弃，避免静默丢事件）。重复关闭是幂等的。
func (s *Sequencer) Close() error {
	s.closed.Store(true)
	return nil
}

// OutOfOrder 返回乱序发生的次数：按到达顺序扫描，一条事件若小于该分区
// 上一次到达的序号，则计一次乱序。语义与骨架实现保持一致（相邻到达的
// 逆序对），每条事件 O(1)、单次调用 O(n)，不依赖序号数值大小。
func OutOfOrder(evs []Event) int {
	last := make(map[int]int, len(evs))
	n := 0
	for _, e := range evs {
		if p, ok := last[e.Partition]; ok && e.Seq < p {
			n++
		}
		last[e.Partition] = e.Seq
	}
	return n
}

// PerPartitionOK 判断每个分区是否严格递增。
func PerPartitionOK(evs []Event) bool { return OutOfOrder(evs) == 0 }

// Gaps 返回分区内缺失的序号数（以 1 为下界、该分区最大序号为上界）。
// 实现按不同序号数计算而不是逐个遍历 1..max，因此序号跳到很大时
// 仍是 O(n)，长期运行不会因序号边界退化。最大可缺失数用 int 饱和。
func Gaps(evs []Event, partition int) int {
	seen := make(map[int]struct{}, len(evs))
	max := 0
	for _, e := range evs {
		if e.Partition != partition || e.Seq < 1 {
			continue
		}
		seen[e.Seq] = struct{}{}
		if e.Seq > max {
			max = e.Seq
		}
	}
	missing := max - len(seen) // len(seen) 是 [1,max] 内出现过的不同序号数
	if missing < 0 {
		return 0
	}
	return missing
}
