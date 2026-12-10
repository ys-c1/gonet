// Package backlog 实现连接建立路径上的等待队列（对应内核 accept backlog）。
//
// 队列是定容环形缓冲：容量在 New 时一次分配，入队与出队都是 O(1)，
// 队列满的边界上不做切片搬移、不触发扩容。所有共享状态由同一把互斥锁保护，
// 多个 goroutine 并发 Push/Pop 时，长度与各类丢弃计数严格一致。
//
// 计数口径：每次“队列已满仍有连接到达”的边界事件都让 Dropped/Rejected 加一，
// 与旧实现 Rejected 的语义一致。RejectNew 策略下被丢的是新握手（Push 返回 false）；
// DropOldest 策略下被丢的是队首最旧的已排队连接，新连接顶替入队（Push 仍返回 true）。
package backlog

import (
	"sort"
	"sync"
	"time"
	"unsafe"

	"gonet/internal/model"
)

// DefaultCapacity 是题目场景中的等待队列上限：128。
const DefaultCapacity = 128

// SLOLatency 是题目要求的建连耗时上限：20ms。
const SLOLatency = 20 * time.Millisecond

// Policy 决定队列满时如何处理新到达的连接。
type Policy int

const (
	// RejectNew 队列满时拒绝新到的握手，Push 返回 false 并计入丢弃。
	// 对应内核 accept backlog 满时丢弃新的握手请求。
	RejectNew Policy = iota
	// DropOldest 队列满时挤出队首最旧的已排队连接，再把新连接放入队尾。
	DropOldest
)

// waitBounds 是队列等待时延直方图的桶边界（纳秒），覆盖 1µs 到 100ms。
var waitBounds = [...]int64{
	1e3, 2e3, 5e3, 1e4, 2e4, 5e4, 1e5, 2e5, 5e5,
	1e6, 2e6, 5e6, 1e7, 2e7, 5e7, 1e8,
}

// Stats 是队列在某一时刻的一致快照，所有字段在同一把锁下读取。
type Stats struct {
	Capacity    int   // 队列槽位数
	Length      int   // 当前队列中的连接数
	Pushes      int64 // Push 调用总数（到达的连接/握手）
	Accepted    int64 // 成功进入队列的次数（DropOldest 下含顶替成功的新连接）
	Popped      int64 // 成功 Pop 的次数（被 accept 取走的连接）
	Dropped     int64 // 满边界丢弃的连接总数（= Rejected() 的 int64 形式）
	RejectedNew int64 // RejectNew 下被拒的新握手数（Push 返回 false 的次数）
	EvictedOld  int64 // DropOldest 下被挤出的最旧连接数
	WaitSamples int64 // 取得队列等待样本的 Pop 数
	WaitSumNS   int64 // 入队到出队的等待时长累计（纳秒）
	WaitMaxNS   int64 // 最大队列等待时长（纳秒）
	OverSLO     int64 // 队列等待超过 SLOLatency（20ms）的连接数
}

// Latency 是队列内等待时延的分布摘要。分位数来自固定桶直方图，为桶上界近似。
type Latency struct {
	Samples int64
	Avg     time.Duration
	Max     time.Duration
	P50     time.Duration
	P99     time.Duration
	OverSLO int64
}

// Queue 是定容、并发安全的连接等待队列。
type Queue struct {
	mu sync.Mutex

	cap    int
	policy Policy

	buf   []int       // 环形槽，存连接 ID
	since []time.Time // 与 buf 平行：入队时刻（time.Now 带单调钟读数）

	head int // 队首下标（最旧元素）
	tail int // 下一个写入下标
	n    int // 当前元素数

	pushes      int64
	accepted    int64
	popped      int64
	dropped     int64 // 每次满边界事件 +1：两种策略下都表示丢弃了一个连接
	rejectedNew int64
	evictedOld  int64

	waitSamples int64
	waitSumNS   int64
	waitMaxNS   int64
	overSLO     int64
	hist        [len(waitBounds) + 1]int64 // 最后一桶是超过最大边界的 +Inf 桶
}

// New 建队列。dropOld=false 表示队列满时拒绝新连接；true 表示挤出最旧连接。
// capacity 必须为正，否则返回 model.ErrBadOption（保持既有契约，返回的是哨兵本身）。
func New(capacity int, dropOld bool) (*Queue, error) {
	if capacity <= 0 {
		return nil, model.ErrBadOption
	}
	if dropOld {
		return NewWithPolicy(capacity, DropOldest), nil
	}
	return NewWithPolicy(capacity, RejectNew), nil
}

// NewWithPolicy 用显式溢出策略建队列；capacity 非正时回退到 DefaultCapacity。
func NewWithPolicy(capacity int, policy Policy) *Queue {
	if capacity <= 0 {
		capacity = DefaultCapacity
	}
	return &Queue{
		cap:    capacity,
		policy: policy,
		buf:    make([]int, capacity),
		since:  make([]time.Time, capacity),
	}
}

// Push 把一个连接放入等待队列。
//
// 返回 true 表示该连接最终留在队列中：RejectNew 下是正常入队；
// DropOldest 下是顶替最旧连接后入队。返回 false 仅发生在 RejectNew 且队列已满，
// 此时新握手被丢弃，Dropped/RejectedNew 均已加一。
func (q *Queue) Push(id int) bool {
	q.mu.Lock()
	defer q.mu.Unlock()

	q.pushes++
	if q.n < q.cap {
		q.buf[q.tail] = id
		q.since[q.tail] = time.Now()
		q.tail = (q.tail + 1) % q.cap
		q.n++
		q.accepted++
		return true
	}

	// 队列满：一个连接在边界上被丢弃。旧实现对两种策略都在分支前累加 rejected，
	// 因此 Rejected() 保持“满边界丢弃总数”的口径。
	q.dropped++
	if q.policy == RejectNew {
		q.rejectedNew++
		return false
	}

	// DropOldest：覆盖队首最旧槽位，新连接落在逻辑队尾；元素总数不变。
	q.evictedOld++
	q.buf[q.head] = id
	q.since[q.head] = time.Now()
	q.head = (q.head + 1) % q.cap
	q.tail = q.head
	q.accepted++
	return true
}

// Pop 取出最早入队的连接；队列空时返回 (0, false)。
// 每次成功弹出都会记录该连接在队列中的等待时延。
func (q *Queue) Pop() (int, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()

	if q.n == 0 {
		return 0, false
	}
	idx := q.head
	id := q.buf[idx]
	wait := time.Since(q.since[idx])

	// 清空槽位，避免旧值（以及 time.Time 内的位置指针）残留。
	q.buf[idx] = 0
	q.since[idx] = time.Time{}

	q.head = (q.head + 1) % q.cap
	q.n--
	q.popped++
	q.recordWaitLocked(wait)
	return id, true
}

// recordWaitLocked 记录一个等待样本；调用时必须持有 q.mu。
func (q *Queue) recordWaitLocked(wait time.Duration) {
	ns := wait.Nanoseconds()
	q.waitSamples++
	q.waitSumNS += ns
	if ns > q.waitMaxNS {
		q.waitMaxNS = ns
	}
	if wait > SLOLatency {
		q.overSLO++
	}
	// 第一个满足 ns <= waitBounds[i] 的桶；都不满足时落入 +Inf 桶。
	b := sort.Search(len(waitBounds), func(i int) bool { return ns <= waitBounds[i] })
	q.hist[b]++
}

// Len 返回当前队列长度。
func (q *Queue) Len() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.n
}

// Capacity 返回队列容量（构造后不变）。
func (q *Queue) Capacity() int { return q.cap }

// Rejected 返回满边界丢弃的连接总数。保持既有 API 与 TestOverflow 的语义：
// 两种溢出策略下，每发生一次队列满事件就计一次。
func (q *Queue) Rejected() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return int(q.dropped)
}

// Dropped 返回丢弃总数的 int64 形式，与 Rejected() 同口径。
func (q *Queue) Dropped() int64 {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.dropped
}

// Stats 返回长度与全部计数器的一致快照。
func (q *Queue) Stats() Stats {
	q.mu.Lock()
	defer q.mu.Unlock()
	return Stats{
		Capacity:    q.cap,
		Length:      q.n,
		Pushes:      q.pushes,
		Accepted:    q.accepted,
		Popped:      q.popped,
		Dropped:     q.dropped,
		RejectedNew: q.rejectedNew,
		EvictedOld:  q.evictedOld,
		WaitSamples: q.waitSamples,
		WaitSumNS:   q.waitSumNS,
		WaitMaxNS:   q.waitMaxNS,
		OverSLO:     q.overSLO,
	}
}

// Latency 返回队列内等待时延的分布摘要。
func (q *Queue) Latency() Latency {
	q.mu.Lock()
	defer q.mu.Unlock()

	l := Latency{
		Samples: q.waitSamples,
		Max:     time.Duration(q.waitMaxNS),
		OverSLO: q.overSLO,
	}
	if q.waitSamples > 0 {
		l.Avg = time.Duration(q.waitSumNS / q.waitSamples)
		l.P50 = time.Duration(q.percentileBoundLocked(50))
		l.P99 = time.Duration(q.percentileBoundLocked(99))
	}
	return l
}

// percentileBoundLocked 返回覆盖 p 百分位样本所需的最小桶上界（纳秒）。
// 直方图桶只给上界，因此结果是保守近似；调用时必须持有 q.mu。
func (q *Queue) percentileBoundLocked(p int) int64 {
	if q.waitSamples == 0 {
		return 0
	}
	target := (q.waitSamples*int64(p) + 99) / 100 // ceil(p% * n)
	var cum int64
	for i, c := range q.hist {
		cum += c
		if cum >= target {
			if i < len(waitBounds) {
				return waitBounds[i]
			}
			// 落入 +Inf 桶：没有真实上界，返回最大边界的 10 倍作为保守值。
			return waitBounds[len(waitBounds)-1] * 10
		}
	}
	return waitBounds[len(waitBounds)-1] * 10
}

// MemoryBytes 返回队列两块定容环形数组的固定字节占用。
// 该值只与容量有关，与累计连接数、运行时长无关：长期在满边界运行也不会增长。
func (q *Queue) MemoryBytes() int {
	slot := int(unsafe.Sizeof(int(0))) + int(unsafe.Sizeof(time.Time{}))
	return q.cap * slot
}
