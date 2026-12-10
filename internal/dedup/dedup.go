// Package dedup 做幂等去重滑动窗口。
//
// 判定契约：Seen(key, now) 的 now 与 New 的 ttl 使用同一种单调逻辑时间
// 单位（秒、毫秒或逻辑步数都可以，由调用方统一）。键第一次在当前窗口内
// 出现时返回 false，并记录首次投递时间 at；之后只要 now-at < ttl 就判定
// 为重复并返回 true，重复投递不会刷新 at；当 now-at >= ttl 时旧纪元过期，
// 本次投递按新窗口的首次出现处理，时间戳更新为 now。边界口径是“恰好等于
// ttl 即过期”，与骨架 TestWindow 的约定一致。
//
// 实现上按 key 的 FNV-1a 哈希分到 16 个分片，每片一把锁、一张精确映射
// map[string]int64（key -> 当前纪元的首次时间）和一条 FIFO 纪元队列。
// 过期淘汰沿队列队首增量进行，单次 Seen 只做有预算的连带淘汰，Prune 排空
// 全部过期纪元，所以长跑不会留下只增不减的键，也不需要周期性全表扫描。
// 判定热路径只有一次哈希、一次加锁映射查询和少量原子计数，没有堆分配。
//
// 持久化见 persist.go：NewFile/LoadFile 读写带魔数、版本与 CRC32 校验的
// 原子快照，Save/Close 落盘；进程重启后 LoadFile 重建窗口，窗口内的重复
// 投递仍然全部被拦住。
package dedup

import (
	"errors"
	"sync"
	"sync/atomic"

	"gonet/internal/model"
)

// shardCount 是分片数，必须是 2 的幂，哈希用位与取片。
const shardCount = 16

// evictBudget 是单次 Seen 内最多连带弹出的队列节点数。稳态下每个时间步
// 至多产生一个新纪元、同时只过期一个旧纪元，预算远大于实际需求；它保证
// 时间跳变时单次判定也不会因为一次淘汰上万条而超时，剩余过期项由后续
// Seen 与 Prune 继续排空。
const evictBudget = 32

// ErrNoSnapshotPath 表示窗口是用 New 创建的纯内存窗口，没有绑定快照路径，
// 此时不能调用 Save；需要持久化请用 NewFile 或先 SaveTo 指定路径。
var ErrNoSnapshotPath = errors.New("dedup: 窗口未绑定快照路径，请用 NewFile 或 SaveTo")

// Stats 是窗口的累计判定计数。所有字段都是原子维护的，可在并发投递时
// 直接读取；Checks 恒等于 Accepted 与 Duplicates 之和。
type Stats struct {
	Checks     int64 // Seen 调用总数
	Accepted   int64 // 首次投递（放行）累计数
	Duplicates int64 // 重复投递（拦截）累计数
	Pruned     int64 // 累计从映射中淘汰的过期键数
	Keys       int64 // 当前窗口内的键数（实时汇总各分片）
}

// qnode 是 FIFO 队列里的一个投递纪元。同一个 key 过期后再次出现会产生新
// 纪元；旧队列节点弹出时用 map 中该 key 的当前时间戳与 n.at 比对，纪元
// 已被新投递取代时只丢弃队列节点，不能删掉新状态。
type qnode struct {
	key string
	at  int64
}

// shard 是一个独立的哈希分片。mu 保护 seen 与 queue；计数器在 Window 上
// 用原子变量维护，不占分片锁。
type shard struct {
	mu    sync.Mutex
	seen  map[string]int64
	queue []qnode
	head  int // queue[:head] 已从队首弹出
}

// Window 是并发安全的滑动去重窗口。零值不可用，请用 New / NewFile / LoadFile。
type Window struct {
	ttl  int64
	path string

	shards [shardCount]*shard

	checks     atomic.Int64
	accepted   atomic.Int64
	duplicates atomic.Int64
	pruned     atomic.Int64

	closeOnce sync.Once
	closeErr  error
}

// New 建一个纯内存窗口。ttl 必须为正，时间单位与 Seen 传入的 now 一致。
func New(ttl int) (*Window, error) {
	if ttl <= 0 {
		return nil, model.ErrBadOption
	}
	return newWindow(int64(ttl), ""), nil
}

// newWindow 构造已初始化的窗口，不做参数校验，供快照加载复用。
func newWindow(ttl int64, path string) *Window {
	w := &Window{ttl: ttl, path: path}
	for i := range w.shards {
		w.shards[i] = &shard{seen: make(map[string]int64, 64)}
	}
	return w
}

// hashKey 返回 key 的 FNV-1a 64 位哈希。直接逐字节计算，避免
// []byte(key) 转换在判定热路径上产生分配。
func hashKey(key string) uint64 {
	const (
		offset64 = 14695981039346656037
		prime64  = 1099511628211
	)
	h := uint64(offset64)
	for i := 0; i < len(key); i++ {
		h ^= uint64(key[i])
		h *= prime64
	}
	return h
}

func (w *Window) shardOf(key string) *shard {
	return w.shards[hashKey(key)&(shardCount-1)]
}

// Seen 记录一次投递，返回 true 表示该 key 仍在滑动窗口内、属于重复投递，
// 调用方应当拦截；返回 false 表示首次出现（或旧纪元已过期后的新一轮），
// 调用方放行。并发调用安全，计数精确。
func (w *Window) Seen(key string, now int) bool {
	now64 := int64(now)
	s := w.shardOf(key)
	w.checks.Add(1)

	s.mu.Lock()
	at, exists := s.seen[key]
	dup := exists && now64-at < w.ttl
	if !dup {
		// 首次出现，或旧纪元已经过期：建立当前纪元并入队。
		s.seen[key] = now64
		s.queue = append(s.queue, qnode{key: key, at: now64})
	}
	deleted := w.drainLocked(s, now64, evictBudget)
	s.mu.Unlock()

	if dup {
		w.duplicates.Add(1)
	} else {
		w.accepted.Add(1)
	}
	if deleted > 0 {
		w.pruned.Add(int64(deleted))
	}
	return dup
}

// Prune 清理所有 now 时刻已过期的键，返回实际从映射删除的键数。
// 队列按纪元时间有序（调用方的 now 应单调不减），这里沿队首排空；
// 纪元守卫保证即使时间戳乱序或键已开启新纪元，也不会误删活状态。
func (w *Window) Prune(now int) int {
	now64 := int64(now)
	total := 0
	for _, s := range w.shards {
		s.mu.Lock()
		total += w.drainLocked(s, now64, 0)
		s.mu.Unlock()
	}
	if total > 0 {
		w.pruned.Add(int64(total))
	}
	return total
}

// Len 返回当前窗口内的键数（各分片映射长度之和，包含尚未被连带淘汰的
// 过期项；正常节奏下 Seen/Prune 会及时淘汰，Len 接近真实存活键数）。
func (w *Window) Len() int {
	n := 0
	for _, s := range w.shards {
		s.mu.Lock()
		n += len(s.seen)
		s.mu.Unlock()
	}
	return n
}

// Stats 返回累计判定计数与当前键数。
func (w *Window) Stats() Stats {
	return Stats{
		Checks:     w.checks.Load(),
		Accepted:   w.accepted.Load(),
		Duplicates: w.duplicates.Load(),
		Pruned:     w.pruned.Load(),
		Keys:       int64(w.Len()),
	}
}

// drainLocked 从队首淘汰过期纪元。maxNodes > 0 时最多弹出这么多队列节点
// （单次 Seen 的预算）；maxNodes == 0 表示不限量（Prune）。
// 返回真正从 seen 映射删除的键数。调用方必须持有 s.mu。
func (w *Window) drainLocked(s *shard, now int64, maxNodes int) int {
	deleted := 0
	drained := 0
	for {
		if maxNodes > 0 && drained >= maxNodes {
			break
		}
		n, ok := s.peekFront()
		if !ok {
			break
		}
		// 队首纪元仍在窗口内。队列按追加顺序排列，而追加的 at 来自
		// 单调逻辑时钟，常规情况下后面的纪元更新，无需继续扫描。
		if now-n.at < w.ttl {
			break
		}
		s.popFront()
		drained++
		if cur, exists := s.seen[n.key]; exists && cur == n.at {
			delete(s.seen, n.key)
			deleted++
		}
	}
	return deleted
}

// peekFront 查看队首节点而不弹出。
func (s *shard) peekFront() (qnode, bool) {
	if s.head >= len(s.queue) {
		return qnode{}, false
	}
	return s.queue[s.head], true
}

// popFront 弹出队首并在 head 过大时压缩底层数组，保证队列内存随存活纪元
// 数有界，而不是随历史投递次数无限增长。
func (s *shard) popFront() {
	popped := s.head
	s.head++
	// 清零已弹出槽位，释放 qnode 对 key 字符串头的引用，避免高 churn
	// 长跑中旧 key 的底层字节被队列数组滞留。
	s.queue[popped] = qnode{}
	if s.head >= len(s.queue) {
		// 全部弹出：复用底层数组。
		s.queue = s.queue[:0]
		s.head = 0
		return
	}
	// 已弹出过半且前缀超过阈值时，把未弹出部分挪回数组开头。
	if s.head >= 1024 && s.head*2 >= len(s.queue) {
		remain := s.queue[s.head:]
		copy(s.queue, remain)
		s.queue = s.queue[:len(remain)]
		s.head = 0
	}
}
