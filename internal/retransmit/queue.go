package retransmit

import (
	"sort"
	"sync"

	"gonet/internal/model"
)

// Seg 是一个待确认段。
type Seg struct {
	Seq    int // 序号
	SentAt int // 最近一次发送时间（毫秒）
	Tries  int // 已重传次数，0 表示尚未重传
}

// Queue 是线程安全的重传队列。
//
// 并发传输下 Poll 对同一段做原子的"取走并递增 Tries"，
// 多个发送协程不会重复计数同一次超时。
type Queue struct {
	mu   sync.Mutex
	segs map[int]Seg
	cap  int
}

// NewQueue 建容量为 cap 的重传队列，cap <= 0 表示不限容量。
func NewQueue(cap int) *Queue {
	return &Queue{segs: make(map[int]Seg), cap: cap}
}

// Add 放入待确认段；序号已存在或队列满时返回错误。
func (q *Queue) Add(s Seg) error {
	q.mu.Lock()
	defer q.mu.Unlock()

	if _, ok := q.segs[s.Seq]; ok {
		return model.ErrConflict
	}
	if q.cap > 0 && len(q.segs) >= q.cap {
		return model.ErrFull
	}
	q.segs[s.Seq] = s
	return nil
}

// Len 返回队列中的段数。
func (q *Queue) Len() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.segs)
}

// Ack 确认并移除一个段，返回该段是否曾重传（用于 Karn 判定）。
// 段不存在时返回 false。
func (q *Queue) Ack(seq int) (seg Seg, retransmitted bool, ok bool) {
	q.mu.Lock()
	defer q.mu.Unlock()

	s, exists := q.segs[seq]
	if !exists {
		return Seg{}, false, false
	}
	delete(q.segs, seq)
	return s, s.Tries > 0, true
}

// Poll 原子地取走所有 now-rto 时刻已超时的段：
// 每段 Tries 加一、SentAt 刷新为 now 后放回队列，返回段快照。
// 同一时刻并发调用，每个超时段只会被一个调用方拿到。
func (q *Queue) Poll(now, rto int) []Seg {
	q.mu.Lock()
	defer q.mu.Unlock()

	var due []int
	for seq, s := range q.segs {
		if now-s.SentAt >= rto {
			due = append(due, seq)
		}
	}
	sort.Ints(due)

	out := make([]Seg, 0, len(due))
	for _, seq := range due {
		s := q.segs[seq]
		s.Tries++
		s.SentAt = now
		q.segs[seq] = s
		out = append(out, s)
	}
	return out
}

// Snapshot 返回按序号排序的段快照，供测试与观测使用。
func (q *Queue) Snapshot() []Seg {
	q.mu.Lock()
	defer q.mu.Unlock()

	seqs := make([]int, 0, len(q.segs))
	for seq := range q.segs {
		seqs = append(seqs, seq)
	}
	sort.Ints(seqs)
	out := make([]Seg, 0, len(seqs))
	for _, seq := range seqs {
		out = append(out, q.segs[seq])
	}
	return out
}

// Due 返回已超时需重传的序号（纯函数，无副作用）。
func Due(segs []Seg, now, rto int) []int {
	var out []int
	for _, s := range segs {
		if now-s.SentAt >= rto {
			out = append(out, s.Seq)
		}
	}
	return out
}
