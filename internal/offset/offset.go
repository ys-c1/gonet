// Package offset 管理消费位点（committed offset）与提交。
//
// 核心契约（题面验收口径）：
//
//   - 位点只增不减：同一 topic（或 topic-partition 键）的已提交位点是单调
//     高水位。任何低于当前值的陈旧/乱序/迟到提交都被原子地拒绝并返回
//     model.ErrConflict，表内值保持不变；不存在“检查通过后被另一个提交
//     覆盖”的 TOCTOU 窗口。
//   - 并发一致：Commit/Committed 对同一张分片表的“检查-更新”在同一把
//     分片锁内完成，并发提交与并发读取不会读到中间态，go test -race 干净。
//   - 热路径低延迟：16 个 FNV-1a 哈希分片，每片一把 RWMutex 与一张精确
//     map[string]int；Commit 是一次哈希 + 一次加锁 + 一次映射访问，
//     热路径零堆分配，无历史提交记录、无后台队列，内存只随 topic 数有界
//     增长，百万次提交后延迟与内存不退化。
//
// 基线签名保持不变：New() *Store、Commit(topic string, off int) error、
// Committed(topic string) (int, bool)、Lag(topic string, high int) int；
// 另加 Len/Stats/Snapshot/Restore 供验收、观测与进程重启重建使用。
package offset

import (
	"sync"
	"sync/atomic"

	"gonet/internal/model"
)

// shardCount 是分片数，必须是 2 的幂，哈希用位与取片。分片让不同 topic
// 的提交互不阻塞；同一个热点 topic 的所有提交仍串行在同一把片锁上，但
// 临界区只有几十纳秒的映射读写，远低于 5ms 的提交往返预算。
const shardCount = 16

// Stats 是位点表的累计提交计数。字段为返回值快照，计数本身在 Store 上
// 用原子变量维护，并发提交后可直接读取。
type Stats struct {
	// Commits 是通过参数校验的 Commit 调用总数，恒等于 Advanced+Equal+Rejected。
	Commits int64
	// Advanced 是真正抬高位点的提交数（含首次插入）。
	Advanced int64
	// Equal 是与当前位点相等的幂等提交数（重复提交同一边界）。
	Equal int64
	// Rejected 是因 off < 当前位点而被拒绝的陈旧提交数（位点回退事件）。
	Rejected int64
}

// shard 是一个独立哈希分片。mu 保护 m；Commit 的单调判定与写入必须在
// 持有 mu（写锁）期间一次完成，Committed/Lag/Snapshot 用 RLock。
type shard struct {
	mu sync.RWMutex
	m  map[string]int
}

// Store 是并发安全的消费位点表。零值不可用，请用 New 构造。
type Store struct {
	shards [shardCount]*shard

	commits  atomic.Int64
	advanced atomic.Int64
	equal    atomic.Int64
	rejected atomic.Int64
}

// New 建表。
func New() *Store {
	s := &Store{}
	for i := range s.shards {
		s.shards[i] = &shard{m: make(map[string]int, 64)}
	}
	return s
}

// hashKey 返回 topic 键的 FNV-1a 64 位哈希。逐字节计算，避免
// []byte(key) 转换在热路径上产生分配。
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

func (s *Store) shardOf(topic string) *shard {
	return s.shards[hashKey(topic)&(shardCount-1)]
}

// Commit 提交 topic 的消费位点 off。
//
// 语义与基线测试一致：topic 为空或 off<0 返回 model.ErrBadOption；
// off 低于已提交位点返回 model.ErrConflict 且不改变现值；off 等于现值
// 视为幂等成功；off 高于现值时原子地推进到 off。整个“比较+写入”在分片
// 写锁内完成，因此并发或乱序提交都不可能让位点倒退。
func (s *Store) Commit(topic string, off int) error {
	if topic == "" || off < 0 {
		return model.ErrBadOption
	}
	s.commits.Add(1)

	sh := s.shardOf(topic)
	sh.mu.Lock()
	cur, exists := sh.m[topic]
	switch {
	case exists && off < cur:
		// 陈旧/迟到提交：拒绝回退。必须在锁内判定，否则 check-then-set
		// 的 TOCTOU 窗口会让旧值最后写入、覆盖新高水位（事故根因）。
		sh.mu.Unlock()
		s.rejected.Add(1)
		return model.ErrConflict
	case exists && off == cur:
		// 幂等重复提交同一边界：无需写 map。
		sh.mu.Unlock()
		s.equal.Add(1)
	default:
		sh.m[topic] = off
		sh.mu.Unlock()
		s.advanced.Add(1)
	}
	return nil
}

// Committed 返回 topic 已提交的位点；从未提交时 ok=false。读路径走分片
// 读锁，与 Commit 的写临界区互斥，保证读到的是某个完整提交后的一致值。
func (s *Store) Committed(topic string) (int, bool) {
	sh := s.shardOf(topic)
	sh.mu.RLock()
	v, ok := sh.m[topic]
	sh.mu.RUnlock()
	return v, ok
}

// Lag 返回 high（日志当前最大位点/水位）与已提交位点之间的积压条数。
// 未提交过的 topic 按全量 high 计；high 落后于已提交位点时返回 0。
func (s *Store) Lag(topic string, high int) int {
	v, ok := s.Committed(topic)
	if !ok {
		return high
	}
	if high < v {
		return 0
	}
	return high - v
}

// Len 返回当前表中跟踪的 topic（键）总数，跨分片求和。内存占用只与
// 键数相关，与提交次数无关。
func (s *Store) Len() int {
	n := 0
	for _, sh := range s.shards {
		sh.mu.RLock()
		n += len(sh.m)
		sh.mu.RUnlock()
	}
	return n
}

// Stats 返回累计提交计数快照。
func (s *Store) Stats() Stats {
	return Stats{
		Commits:  s.commits.Load(),
		Advanced: s.advanced.Load(),
		Equal:    s.equal.Load(),
		Rejected: s.rejected.Load(),
	}
}

// Snapshot 返回整张位点表的一致副本：逐分片加读锁拷贝，每个分片看到的
// 是该分片某个完整时刻的状态；调用方拿到的 map 可自由读写，不影响 Store。
// 可用于指标导出、定期快照或进程重启前的状态落盘。
func (s *Store) Snapshot() map[string]int {
	out := make(map[string]int)
	for _, sh := range s.shards {
		sh.mu.RLock()
		for k, v := range sh.m {
			out[k] = v
		}
		sh.mu.RUnlock()
	}
	return out
}

// Restore 用快照重建位点表（典型用途：进程重启后从持久化快照恢复）。
// 它按固定顺序锁住全部分片后清空并装载，与任何 Commit/Committed 都不会
// 产生竞争；建议在新进程刚启动、尚无并发提交时调用。快照中重复的键以
// 快照内最后出现的值为准（快照本身来自 Snapshot，不会有重复键）。
func (s *Store) Restore(snap map[string]int) {
	for i := range s.shards {
		s.shards[i].mu.Lock()
	}
	defer func() {
		for i := range s.shards {
			s.shards[i].mu.Unlock()
		}
	}()

	for i := range s.shards {
		s.shards[i].m = make(map[string]int, len(snap)/shardCount+1)
	}
	for topic, off := range snap {
		s.shardOf(topic).m[topic] = off
	}
}
