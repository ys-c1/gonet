// Package retention 管理消息保留与清理边界。
//
// 清理同时受以下约束：
//   - 只删过期段：时间过期，或容量超限时从最旧端回收；
//   - 只从最旧端连续删除，不跳过未过期段制造空洞；
//   - 被消费者 Pin 的段（正在读）永不删除；
//   - 单次 Cleanup 受时间预算约束，硬上限为 MaxCleanupLatency；
//   - Freed/清理统计按字节去重，并发清理不会重复计数；
//   - 空集合、越界下标、0 阈值与长期运行均安全。
package retention

import (
	"math"
	"sort"
	"sync"
	"time"

	"gonet/internal/model"
)

// MaxCleanupLatency 是单次清理的硬性时间上限。
const MaxCleanupLatency = 10 * time.Second

// cleanupBatch 是单次加锁删除的最大段数。分段加锁既让并发 Pin 及时生效，
// 也把单次持锁时间控制在很小的范围内。
const cleanupBatch = 256

// Segment 是一段日志。
type Segment struct {
	Base int
	Size int64
	Age  int
}

// Expired 返回可删除的段下标：仅从最旧端开始的连续前缀，遇到第一条
// 不可删的段立即停止。maxAge<=0 关闭时间策略，maxBytes<=0 关闭容量策略。
func Expired(segs []Segment, maxAge int, maxBytes int64) []int {
	return ExpiredWith(segs, maxAge, maxBytes, nil)
}

// ExpiredPinned 与 Expired 相同，但遇到 pinned（以 Base 标识）的段时停止，
// 保证正在被读的数据不会被选中。pinnedBases 允许重复或含不存在的 Base。
func ExpiredPinned(segs []Segment, maxAge int, maxBytes int64, pinnedBases []int) []int {
	if len(pinnedBases) == 0 {
		return ExpiredWith(segs, maxAge, maxBytes, nil)
	}
	set := make(map[int]struct{}, len(pinnedBases))
	for _, b := range pinnedBases {
		set[b] = struct{}{}
	}
	return ExpiredWith(segs, maxAge, maxBytes, func(s Segment) bool {
		_, ok := set[s.Base]
		return ok
	})
}

// ExpiredWith 是 Expired 的通用形式。protect 返回 true 的段不能被删除，
// 其后的段也不能被跳过，从而保证删除结果始终是最旧端的一段连续前缀。
func ExpiredWith(segs []Segment, maxAge int, maxBytes int64, protect func(Segment) bool) []int {
	if maxAge <= 0 && maxBytes <= 0 {
		return nil
	}
	total := totalSize(segs)
	var out []int
	for i, s := range segs {
		if protect != nil && protect(s) {
			break
		}
		ageExpired := maxAge > 0 && s.Age > maxAge
		sizeExpired := maxBytes > 0 && total > maxBytes
		if !ageExpired && !sizeExpired {
			break
		}
		out = append(out, i)
		if s.Size > 0 {
			total = satSub(total, s.Size)
		}
	}
	return out
}

// Freed 返回可释放字节。重复下标只计一次，越界下标忽略，负尺寸按 0 处理。
func Freed(segs []Segment, idx []int) int64 {
	var n int64
	seen := make(map[int]struct{}, len(idx))
	for _, i := range idx {
		if i < 0 || i >= len(segs) {
			continue
		}
		if _, ok := seen[i]; ok {
			continue
		}
		seen[i] = struct{}{}
		n = satAdd(n, segs[i].Size)
	}
	return n
}

// Report 是单次 Cleanup 的结果。
type Report struct {
	Deleted          int           // 本次删除的段数
	FreedBytes       int64         // 本次释放字节
	EligibleBytes    int64         // 本次开始时可回收字节（已排除在读段）
	ReclaimRatio     float64       // FreedBytes/EligibleBytes；无可回收数据时为 1
	Elapsed          time.Duration // 实际耗时
	Complete         bool          // 是否已处理完当前所有可回收段
	BlockedByReaders bool          // 是否因在读段而停止
}

// Stats 是 Cleaner 的累计统计。
type Stats struct {
	RemainingSegments int
	RemainingBytes    int64
	FreedSegments     int64
	FreedBytes        int64
	Cleanups          int64
	PinnedBases       []int
}

// Cleaner 是可并发使用的保留管理器。调用方通过 Pin/Unpin 声明正在读取的段；
// Cleanup 只会删除未被 Pin 的过期前缀。所有状态都由内部互斥锁保护。
type Cleaner struct {
	mu sync.Mutex

	all        []Segment // 未删除段位于 all[head:]
	head       int
	totalBytes int64
	pinned     map[int]int // Base -> 在读引用数

	freedBytes    int64
	freedSegments int64
	cleanups      int64
}

// NewCleaner 建管理器。入参会被复制并做合法化，调用方后续修改原切片不影响它。
func NewCleaner(segs []Segment) *Cleaner {
	c := &Cleaner{
		all:    make([]Segment, len(segs)),
		pinned: make(map[int]int),
	}
	copy(c.all, segs)
	for i := range c.all {
		if c.all[i].Size < 0 {
			c.all[i].Size = 0
		}
	}
	c.totalBytes = totalSize(c.all)
	return c
}

// Pin 声明某 Base 的段正在被读。同一个段可被多个消费者 Pin，
// 全部 Unpin 之前不会被删除。段已被清理时返回 model.ErrNotFound。
func (c *Cleaner) Pin(base int) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	for i := c.head; i < len(c.all); i++ {
		if c.all[i].Base == base {
			if c.pinned[base] == math.MaxInt32 {
				return model.ErrFull
			}
			c.pinned[base]++
			return nil
		}
	}
	return model.ErrNotFound
}

// Unpin 释放一次读引用。重复 Unpin 返回 model.ErrNotFound。
func (c *Cleaner) Unpin(base int) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	n := c.pinned[base]
	if n <= 0 {
		return model.ErrNotFound
	}
	if n == 1 {
		delete(c.pinned, base)
	} else {
		c.pinned[base] = n - 1
	}
	return nil
}

// PinnedBases 返回当前有读引用的 Base，按升序排列。
func (c *Cleaner) PinnedBases() []int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.pinnedBasesLocked()
}

// AdvanceAge 把所有未删除段的 Age 增加 delta，用于模拟时间流逝。
// 非正 delta 被忽略；Age 饱和于 MaxInt32，长期运行不会溢出为负。
func (c *Cleaner) AdvanceAge(delta int) {
	if delta <= 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for i := c.head; i < len(c.all); i++ {
		if c.all[i].Age > math.MaxInt32-delta {
			c.all[i].Age = math.MaxInt32
		} else {
			c.all[i].Age += delta
		}
	}
}

// Append 追加新段（通常是新写入的日志）。追加后会在必要时压缩已删除前缀，
// 保证长期运行时 all 的底层数组不会无限增长。
func (c *Cleaner) Append(segs []Segment) {
	if len(segs) == 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()

	for _, s := range segs {
		if s.Size < 0 {
			s.Size = 0
		}
		c.all = append(c.all, s)
		c.totalBytes = satAdd(c.totalBytes, s.Size)
	}
	c.compactLocked()
}

// Segments 返回当前未删除段的快照。
func (c *Cleaner) Segments() []Segment {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]Segment, len(c.all)-c.head)
	copy(out, c.all[c.head:])
	return out
}

// Stats 返回累计统计快照。
func (c *Cleaner) Stats() Stats {
	c.mu.Lock()
	defer c.mu.Unlock()
	return Stats{
		RemainingSegments: len(c.all) - c.head,
		RemainingBytes:    c.totalBytes,
		FreedSegments:     c.freedSegments,
		FreedBytes:        c.freedBytes,
		Cleanups:          c.cleanups,
		PinnedBases:       c.pinnedBasesLocked(),
	}
}

// Cleanup 删除过期前缀，单次耗时不小于 budget 时提前返回（complete=false），
// 调用方可再次调用直至 complete；budget<=0 或超过 MaxCleanupLatency 时按
// MaxCleanupLatency 执行。并发调用安全，累计统计不会重复计数。
func (c *Cleaner) Cleanup(maxAge int, maxBytes int64, budget time.Duration) Report {
	budget = clampBudget(budget)
	start := time.Now()
	rep := Report{}

	c.mu.Lock()
	c.cleanups++
	_, rep.EligibleBytes, rep.BlockedByReaders = c.eligibleLocked(maxAge, maxBytes)
	c.mu.Unlock()

	for {
		c.mu.Lock()
		n, bytes, reason := c.deleteBatchLocked(maxAge, maxBytes)
		c.mu.Unlock()

		rep.Deleted += n
		rep.FreedBytes = satAdd(rep.FreedBytes, bytes)

		// 时间检查放在批次之间：每批最多 cleanupBatch 次 O(1) 删除，
		// 因此实际耗时最多超出 budget 一个极小的批次时间。
		if reason != stopLimit {
			rep.Complete = true
			if reason == stopBlocked {
				rep.BlockedByReaders = true
			}
			break
		}
		if time.Since(start) >= budget {
			break
		}
	}

	c.mu.Lock()
	if c.head < len(c.all) && c.pinned[c.all[c.head].Base] > 0 {
		rep.BlockedByReaders = true
	}
	c.mu.Unlock()

	rep.Elapsed = time.Since(start)
	if rep.EligibleBytes <= 0 {
		rep.ReclaimRatio = 1
	} else {
		rep.ReclaimRatio = float64(rep.FreedBytes) / float64(rep.EligibleBytes)
		if rep.ReclaimRatio > 1 {
			rep.ReclaimRatio = 1
		}
	}
	return rep
}

// clampBudget 把调用方传入的时间预算收敛到 (0, MaxCleanupLatency]。
func clampBudget(budget time.Duration) time.Duration {
	if budget <= 0 || budget > MaxCleanupLatency {
		return MaxCleanupLatency
	}
	return budget
}

// stopReason 描述一次批量删除为何停下。
type stopReason int

const (
	stopLimit   stopReason = iota // 达到单批上限，可能还有可删段
	stopNone                      // 当前已无可删段
	stopBlocked                   // 队首段正在被读
)

// eligibleLocked 计算队首连续可回收前缀的段数与字节。调用方必须持锁。
func (c *Cleaner) eligibleLocked(maxAge int, maxBytes int64) (int, int64, bool) {
	if maxAge <= 0 && maxBytes <= 0 {
		return 0, 0, false
	}
	total := c.totalBytes
	n := 0
	var bytes int64
	blocked := false
	for i := c.head; i < len(c.all); i++ {
		s := c.all[i]
		if c.pinned[s.Base] > 0 {
			blocked = true
			break
		}
		ageExpired := maxAge > 0 && s.Age > maxAge
		sizeExpired := maxBytes > 0 && total > maxBytes
		if !ageExpired && !sizeExpired {
			break
		}
		n++
		if s.Size > 0 {
			bytes = satAdd(bytes, s.Size)
			total = satSub(total, s.Size)
		}
	}
	return n, bytes, blocked
}

// deleteBatchLocked 从队首删除一批未被 Pin 的过期段。调用方必须持锁。
func (c *Cleaner) deleteBatchLocked(maxAge int, maxBytes int64) (int, int64, stopReason) {
	n := 0
	var bytes int64
	for n < cleanupBatch && c.head < len(c.all) {
		s := c.all[c.head]
		if c.pinned[s.Base] > 0 {
			return n, bytes, stopBlocked
		}
		ageExpired := maxAge > 0 && s.Age > maxAge
		sizeExpired := maxBytes > 0 && c.totalBytes > maxBytes
		if !ageExpired && !sizeExpired {
			return n, bytes, stopNone
		}

		c.head++
		n++
		c.freedSegments++
		if s.Size > 0 {
			c.totalBytes = satSub(c.totalBytes, s.Size)
			c.freedBytes = satAdd(c.freedBytes, s.Size)
			bytes = satAdd(bytes, s.Size)
		}
	}
	if n > 0 {
		return n, bytes, stopLimit
	}
	return n, bytes, stopNone
}

// compactLocked 压缩已删除前缀。只在 Append 时触发，摊销成本 O(1)；
// 清理本身只需要移动 head 下标，不会产生 O(n) 拷贝。
func (c *Cleaner) compactLocked() {
	if c.head == 0 {
		return
	}
	if c.head >= cleanupBatch && c.head*2 >= len(c.all) {
		next := make([]Segment, len(c.all)-c.head)
		copy(next, c.all[c.head:])
		c.all = next
		c.head = 0
	}
}

func (c *Cleaner) pinnedBasesLocked() []int {
	out := make([]int, 0, len(c.pinned))
	for b := range c.pinned {
		out = append(out, b)
	}
	sort.Ints(out)
	return out
}

func totalSize(segs []Segment) int64 {
	var total int64
	for _, s := range segs {
		total = satAdd(total, s.Size)
	}
	return total
}

// satAdd 对非负尺寸做饱和加法，避免大量段求和时溢出为负。
func satAdd(a, b int64) int64 {
	if b <= 0 {
		return a
	}
	if a >= math.MaxInt64-b {
		return math.MaxInt64
	}
	return a + b
}

// satSub 做饱和减法，结果不会为负。
func satSub(a, b int64) int64 {
	if b <= 0 {
		return a
	}
	if a <= b {
		return 0
	}
	return a - b
}
