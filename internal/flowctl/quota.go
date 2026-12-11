package flowctl

import (
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"gonet/internal/model"
)

// 验收口径（对应事故复盘）：
//   - 上限默认 64 KiB；
//   - 超过上限的单次申请必须当场拒绝，并留下回执；
//   - 任何申请都不能出现“被丢弃但没有回执”的情况；
//   - 单次判定不超过 0.05ms；
//   - 固定内存上界 16MiB。
const (
	// DefaultLimitBytes 是默认配额上限：64 KiB。
	DefaultLimitBytes = 64 << 10

	// DefaultReceiptCapacity 是回执缓冲的固定总容量。
	// 内存在建对象时一次分配，之后不再增长。
	DefaultReceiptCapacity = 4096

	// DecisionBudget 是单次判定（请求分类 + 记账 + 回执）的时间上限。
	DecisionBudget = 50 * time.Microsecond

	// MemoryBudgetBytes 是模块固定内存上界：16 MiB。
	MemoryBudgetBytes = 16 << 20

	// receiptShards 是回执环形缓冲的分片数。
	// 每次申请只锁自己那一片，避免高并发下所有申请在同一把锁上排队；
	// 判定主路径用原子操作，不依赖分片数。
	receiptShards = 16
)

// MaxReceiptCapacity 是单个 Quota 能配置的最大回执条数。
// 回执缓冲是模块里唯一随配置增长的分配，限制它即可保证单个 Quota
// 的固定成本（结构体 + 分片 + 回执缓冲）始终落在 MemoryBudgetBytes 以内。
var MaxReceiptCapacity = func() int {
	lo, hi := 1, MemoryBudgetBytes
	for lo < hi {
		mid := (lo + hi + 1) / 2
		if capacityCost(mid) <= MemoryBudgetBytes {
			lo = mid
		} else {
			hi = mid - 1
		}
	}
	return lo
}()

// capacityCost 返回回执总容量为 n 时的固定内存成本（字节）。
func capacityCost(n int) int {
	shards := receiptShards
	if n < shards {
		shards = n
	}
	per := (n + shards - 1) / shards
	return structOverheadBytes() + shards*(per*receiptBytes()+shardOverheadBytes())
}

// Status 是一次配额判定的结果。每次请求都会得到且只得到一个回执。
type Status uint8

const (
	// StatusGranted 表示配额已授予。
	StatusGranted Status = iota
	// StatusOverLimit 表示单次申请量本身就超过配额上限，当场拒绝。
	StatusOverLimit
	// StatusInsufficient 表示申请量未超上限，但剩余配额不足。
	StatusInsufficient
	// StatusInvalid 表示申请量非正，属于调用方参数错误。
	StatusInvalid
)

// String 返回状态的可读名。
func (s Status) String() string {
	switch s {
	case StatusGranted:
		return "granted"
	case StatusOverLimit:
		return "over-limit"
	case StatusInsufficient:
		return "insufficient"
	case StatusInvalid:
		return "invalid"
	default:
		return "unknown"
	}
}

// Receipt 是一次判定的回执。无论授予还是拒绝都会生成回执，
// 因此调用方和监控侧不会看到“被丢弃但没有回执”的申请。
//
// Receipt 按值传递，不持有任何引用，也不引入额外分配。
type Receipt struct {
	// Seq 从 1 开始单调递增，用作回执标识；为 0 表示没有回执。
	// Seq 反映申请进入判定的先后，不保证与授予顺序一致。
	Seq uint64
	// Status 是判定结果。
	Status Status
	// Requested 是本次申请量。
	Requested int
	// Used 是判定完成时观测到的已用量。
	Used int
	// Available 是判定完成时观测到的可用量，不会为负。
	Available int
	// Limit 是判定时观测到的配额上限。
	Limit int
}

// Granted 报告本次申请是否被授予。
func (r Receipt) Granted() bool { return r.Status == StatusGranted }

// Err 把判定结果映射为错误：授予为 nil，参数非法为 ErrBadOption，
// 其余拒绝（超限或余额不足）均为 ErrFull。
func (r Receipt) Err() error {
	switch r.Status {
	case StatusGranted:
		return nil
	case StatusInvalid:
		return model.ErrBadOption
	default:
		return model.ErrFull
	}
}

// Stats 是配额记账快照。一次申请恰好给 Requests 加一并生成一个回执，
// 所以 Requests 恒等于 Receipts；四个分类计数之和恒等于 Requests。
// 快照取自各原子计数，并发进行中可能看到某一项恰好处于更新途中的瞬时值；
// 负载静默后各项严格自洽。
type Stats struct {
	Requests      uint64
	Receipts      uint64
	Granted       uint64
	OverLimit     uint64
	Insufficient  uint64
	Invalid       uint64
	BytesGranted  uint64
	BytesReleased uint64
	OverReleases  uint64
	LimitUpdates  uint64
}

// Quota 是并发安全的流控配额。
//
// 热路径完全无共享锁：上限、已用量、序号与分类计数都是原子量，
// 授予用一次 CAS 完成，拒绝只做计数，不先记账再回滚。
// 因此超限申请在首次判定时就被拒绝，不会出现“越界接受导致后续
// 全部失败”的连锁事故；并发下单次判定也不会因锁排队而退化。
//
// 回执写入按 Seq 分片到固定容量的环形缓冲，每片一把短锁，
// 内存为 O(capacity)，与请求速率和并发度无关。
type Quota struct {
	limit atomic.Int64
	used  atomic.Int64
	seq   atomic.Uint64

	requests      atomic.Uint64
	granted       atomic.Uint64
	overLimit     atomic.Uint64
	insufficient  atomic.Uint64
	invalid       atomic.Uint64
	bytesGranted  atomic.Uint64
	bytesReleased atomic.Uint64
	overReleases  atomic.Uint64
	limitUpdates  atomic.Uint64

	shards []receiptShard
}

// receiptShard 是一段固定容量的回执环。
type receiptShard struct {
	mu    sync.Mutex
	buf   []Receipt
	next  int
	count int
}

// NewQuota 创建配额，limit 为上限字节数，回执缓冲用默认容量。
func NewQuota(limit int) (*Quota, error) {
	return NewQuotaWithReceipts(limit, DefaultReceiptCapacity)
}

// NewQuotaWithReceipts 创建配额并指定回执缓冲总容量。
// 总容量固定，内存为 O(capacity)，与请求速率和并发度无关。
func NewQuotaWithReceipts(limit, receiptCapacity int) (*Quota, error) {
	if limit <= 0 || receiptCapacity <= 0 {
		return nil, model.ErrBadOption
	}
	shards := receiptShards
	if receiptCapacity < shards {
		shards = receiptCapacity
	}
	per := (receiptCapacity + shards - 1) / shards
	// 回执缓冲是唯一随配置增长的分配；超出上界即无法保证 16MiB，直接拒绝。
	if capacityCost(receiptCapacity) > MemoryBudgetBytes {
		return nil, model.ErrFull
	}
	q := &Quota{shards: make([]receiptShard, shards)}
	q.limit.Store(int64(limit))
	for i := range q.shards {
		q.shards[i].buf = make([]Receipt, per)
	}
	return q, nil
}

// Request 申请 n 字节配额并返回回执。
//
// 分类顺序保证边界正确：
//   - n <= 0：StatusInvalid；
//   - n > limit：StatusOverLimit，当场拒绝，已用量不变；
//   - n > limit-used：StatusInsufficient；
//   - 其余（含 n == limit-used）：StatusGranted。
//
// 任何分支都会生成回执并计入 Stats，因此不存在无回执的丢弃。
func (q *Quota) Request(n int) Receipt {
	seq := q.seq.Add(1)
	limit := int(q.limit.Load())
	r := Receipt{Seq: seq, Requested: n, Limit: limit}

	switch {
	case n <= 0:
		r.Status = StatusInvalid
		q.invalid.Add(1)
	case n > limit:
		r.Status = StatusOverLimit
		q.overLimit.Add(1)
	default:
		// 授予路径：一次 CAS 完成“检查余额 + 扣减”，失败即重读重试。
		// 重试期间若余额被别的申请占走，会自然落入余额不足分支。
		for {
			cur := q.used.Load()
			if int64(n) > int64(limit)-cur {
				r.Status = StatusInsufficient
				q.insufficient.Add(1)
				break
			}
			if q.used.CompareAndSwap(cur, cur+int64(n)) {
				r.Status = StatusGranted
				q.granted.Add(1)
				q.bytesGranted.Add(uint64(n))
				break
			}
		}
	}

	q.requests.Add(1)
	r.Used = int(q.used.Load())
	r.Available = q.availableFrom(limit, r.Used)
	q.record(r)
	return r
}

// Release 归还 n 字节配额，返回实际归还的字节数。
// 归还量超过已用量时只归还到 0，并计入 OverReleases；
// 不产生申请回执，也不改变 Requests/Receipts 恒等式。
func (q *Quota) Release(n int) int {
	if n <= 0 {
		return 0
	}
	released := 0
	for {
		cur := q.used.Load()
		if cur <= 0 {
			break
		}
		take := int64(n)
		if take > cur {
			take = cur
			q.overReleases.Add(1)
		}
		if q.used.CompareAndSwap(cur, cur-take) {
			released = int(take)
			break
		}
	}
	q.bytesReleased.Add(uint64(released))
	return released
}

// Update 调整上限。已经授予的配额不会被追回：
// 若已用量超过新上限，可用量按 0 处理，后续申请被拒绝并留下回执。
func (q *Quota) Update(limit int) error {
	if limit <= 0 {
		return model.ErrBadOption
	}
	q.limit.Store(int64(limit))
	q.limitUpdates.Add(1)
	return nil
}

// Limit 返回当前上限。
func (q *Quota) Limit() int { return int(q.limit.Load()) }

// Used 返回当前已用量。
func (q *Quota) Used() int { return int(q.used.Load()) }

// Available 返回当前可用量，不会为负。
func (q *Quota) Available() int {
	return q.availableFrom(int(q.limit.Load()), int(q.used.Load()))
}

// Stats 返回记账快照。
func (q *Quota) Stats() Stats {
	req := q.requests.Load()
	return Stats{
		Requests:      req,
		Receipts:      req,
		Granted:       q.granted.Load(),
		OverLimit:     q.overLimit.Load(),
		Insufficient:  q.insufficient.Load(),
		Invalid:       q.invalid.Load(),
		BytesGranted:  q.bytesGranted.Load(),
		BytesReleased: q.bytesReleased.Load(),
		OverReleases:  q.overReleases.Load(),
		LimitUpdates:  q.limitUpdates.Load(),
	}
}

// ReceiptCapacity 返回回执缓冲的总容量。
func (q *Quota) ReceiptCapacity() int {
	n := 0
	for i := range q.shards {
		n += len(q.shards[i].buf)
	}
	return n
}

// ReceiptsRecorded 返回当前缓冲内保留的回执条数，封顶到总容量。
func (q *Quota) ReceiptsRecorded() int {
	n := 0
	for i := range q.shards {
		q.shards[i].mu.Lock()
		n += q.shards[i].count
		q.shards[i].mu.Unlock()
	}
	return n
}

// LastReceipts 按 Seq 升序返回缓冲内保留的回执副本，最多 capacity 条。
// 分片按 Seq 取模、每片容量为 capacity/分片数，所以在某一时刻冻结视角下，
// 连续 capacity 个序号在每片上的数量恰为该片容量，覆盖全局最近 capacity 次判定。
// 查询与并发写入同时发生时，结果可能跨过截断点，最多少几条，不会重复或乱序。
func (q *Quota) LastReceipts() []Receipt {
	capacity := q.ReceiptCapacity()
	out := make([]Receipt, 0, capacity)
	for i := range q.shards {
		sh := &q.shards[i]
		sh.mu.Lock()
		start := sh.next - sh.count
		if start < 0 {
			start += len(sh.buf)
		}
		for j := 0; j < sh.count; j++ {
			out = append(out, sh.buf[(start+j)%len(sh.buf)])
		}
		sh.mu.Unlock()
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Seq < out[j].Seq })
	if len(out) > capacity {
		out = out[len(out)-capacity:]
	}
	return out
}

func (q *Quota) availableFrom(limit, used int) int {
	v := limit - used
	if v < 0 {
		return 0
	}
	return v
}

func (q *Quota) record(r Receipt) {
	sh := &q.shards[r.Seq%uint64(len(q.shards))]
	sh.mu.Lock()
	sh.buf[sh.next] = r
	sh.next = (sh.next + 1) % len(sh.buf)
	if sh.count < len(sh.buf) {
		sh.count++
	}
	sh.mu.Unlock()
}
