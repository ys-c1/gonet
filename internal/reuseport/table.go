package reuseport

import (
	"sort"
	"sync"

	"gonet/internal/model"
)

const (
	// DefaultCapacity 是连接表的默认条目上限（2^16，实测约 3.3MiB）。
	DefaultCapacity = 1 << 16

	// MaxCapacity 是单表条目上限。按每条约 64 字节的保守估算，
	// 2^18 条约 16MiB，仍在 32MB 预算之内。
	MaxCapacity = 1 << 18

	// MaxMembers 是监听者数量上限。归属用 uint16 槽位保存，故最多 2^16-1 个。
	MaxMembers = 1<<16 - 1

	// MaxMemoryBytes 是本题的内存预算：32MiB。
	MaxMemoryBytes = 32 << 20

	// entryBytes 是单条连接在表里的保守内存估算：键 16B、值 4B，
	// 加 map 桶与对齐开销。实测平摊约 53B/条，留出余量取 64B。
	entryBytes = 64
)

// Stats 是连接表的累计计数，全部在同一把锁内更新，读取时是一次快照。
type Stats struct {
	AdmitCalls int64 // Admit 调用次数（含重复四元组）
	Admitted   int64 // 新连接成功入表
	Existing   int64 // 同一四元组重复建连，复用已有归属
	Rejected   int64 // 因表满被拒绝的新连接
	Released   int64 // 连接关闭后从表中移除
	Migrated   int64 // 成员变化时累计迁移的连接数
	Rebalances int64 // 触发的成员变更次数
}

// FailureRate 返回新建连接的失败率，口径为 Rejected / AdmitCalls。
func (s Stats) FailureRate() float64 {
	if s.AdmitCalls == 0 {
		return 0
	}
	return float64(s.Rejected) / float64(s.AdmitCalls)
}

// entry 是成员变化时的一条待分配连接：连接键与锚定槽位（按新下标重映射，
// -1 表示锚定成员已离场）。
type entry struct {
	k    flowKey
	home int
}

// flowVal 是一条连接的归属：当前监听者槽位与锚定监听者槽位。
//
// 锚定槽位是连接在"成员集合最稳定的那一刻"所属的成员。新成员加入时，
// 被挤出份额的连接只改当前槽位、保留锚定槽位；该成员离开后连接就能
// 回到锚定成员，因此成员数在边界上反复抖动不会造成归属漂移。
type flowVal struct {
	cur, home uint16
}

// Table 是端口复用监听组共享的连接归属表。
//
// 关键性质：
//   - 散列键是完整四元组（源/目的地址与端口）加协议号，同一客户端反复建连
//     （源端口不同）会分散到不同监听者，而不是全落到一个；
//   - 新连接按"有界负载"分配：优先选与其亲和度最高的监听者，但同一时刻
//     各监听者连接数之差不超过 1，避免单个监听者被压满、其余空闲；
//   - 成员加入/移除时只迁移必须迁移的连接：离场监听者名下的连接，以及为了
//     达到均衡份额而从超载监听者挤出的最少连接；仍在场且未超载的连接不动；
//   - 被挤出的连接记住锚定成员，该成员重新出现或恢复缺口时回到锚上，
//     成员数在边界上反复抖动不会累积迁移或漂移；
//   - 同一四元组重复建连（重传、同端口重连）保持原有归属，不重新散列；
//   - 所有方法并发安全；Snapshot 在单次读锁内返回严格自洽的观测。
type Table struct {
	mu sync.RWMutex

	capacity int
	members  []string
	hashes   []uint64
	index    map[string]int
	counts   []int
	flows    map[flowKey]flowVal
	stats    Stats
}

// NewTable 建连接表：capacity 为条目上限，members 为初始监听者（至少一个）。
func NewTable(capacity int, members []string) (*Table, error) {
	if capacity <= 0 || capacity > MaxCapacity || EstimatedBytes(capacity) > MaxMemoryBytes {
		return nil, model.ErrBadOption
	}
	ids, err := normalizeMembers(members)
	if err != nil {
		return nil, err
	}
	t := &Table{
		capacity: capacity,
		flows:    make(map[flowKey]flowVal, capacity),
	}
	t.applyMembersLocked(ids)
	return t, nil
}

// normalizeMembers 校验成员列表：至少一个、ID 非空、互不重复、数量不超上限。
// 返回一份拷贝，避免调用方事后改动切片影响表状态。
func normalizeMembers(members []string) ([]string, error) {
	if len(members) == 0 || len(members) > MaxMembers {
		return nil, model.ErrBadOption
	}
	out := make([]string, len(members))
	seen := make(map[string]struct{}, len(members))
	for i, id := range members {
		if id == "" {
			return nil, model.ErrBadOption
		}
		if _, dup := seen[id]; dup {
			return nil, model.ErrBadOption
		}
		seen[id] = struct{}{}
		out[i] = id
	}
	return out, nil
}

// applyMembersLocked 用已校验的成员列表重置成员相关状态；调用方必须持有写锁。
func (t *Table) applyMembersLocked(members []string) {
	t.members = members
	t.hashes = make([]uint64, len(members))
	t.index = make(map[string]int, len(members))
	t.counts = make([]int, len(members))
	for i, id := range members {
		t.hashes[i] = memberHash(id, 0)
		t.index[id] = i
	}
}

// Admit 为一条新建连接确定监听者并记入表中。
//
// 返回该连接的监听者 ID。同一四元组重复调用返回同一监听者（计入 Existing），
// 不会占用新条目；表满时返回 model.ErrFull 并计入 Rejected，调用方应对
// 该失败做退避或扩容，而不是把连接悄悄丢掉。
func (t *Table) Admit(f Flow) (string, error) {
	k := keyOf(f)
	t.mu.Lock()
	defer t.mu.Unlock()

	t.stats.AdmitCalls++
	if v, ok := t.flows[k]; ok {
		t.stats.Existing++
		return t.members[v.cur], nil
	}
	if len(t.flows) >= t.capacity {
		t.stats.Rejected++
		return "", model.ErrFull
	}

	slot := t.chooseSlotLocked(k)
	t.flows[k] = flowVal{cur: uint16(slot), home: uint16(slot)}
	t.counts[slot]++
	t.stats.Admitted++
	return t.members[slot], nil
}

// Route 只做无状态散列，不占用表项、不改计数，用于跨进程/无共享表时的路由。
//
// 与 Admit 的差别：Route 使用 rendezvous 散列，成员不变时归属稳定，
// 成员变化时只有散列到该成员的连接会改归属；Admit 额外做有界负载校正，
// 保证表内各监听者计数之差不超过 1。
func (t *Table) Route(f Flow) (string, bool) {
	k := keyOf(f)
	t.mu.RLock()
	defer t.mu.RUnlock()
	if len(t.members) == 0 {
		return "", false
	}
	return t.members[hashPick(k, t.hashes)], true
}

// chooseSlotLocked 为新连接选槽位：优先取亲和度最高的监听者，
// 若它已多于当前最少连接数，则改选当前最少且亲和度最高的监听者。
// 这样既保留一致性散列的稳定性，又保证任意时刻 Skew(counts) ≤ 1。
func (t *Table) chooseSlotLocked(k flowKey) int {
	best := hashPick(k, t.hashes)
	min := t.counts[0]
	for _, c := range t.counts[1:] {
		if c < min {
			min = c
		}
	}
	if t.counts[best] == min {
		return best
	}
	chosen := -1
	var chosenScore uint64
	for i, c := range t.counts {
		if c != min {
			continue
		}
		score := affinity(k, t.hashes[i])
		if chosen < 0 || score > chosenScore {
			chosen, chosenScore = i, score
		}
	}
	return chosen
}

// hashPick 返回 rendezvous 散列分数最高的成员下标；分数相同取下标小者，保证确定性。
func hashPick(k flowKey, hashes []uint64) int {
	best := 0
	bestScore := affinity(k, hashes[0])
	for i := 1; i < len(hashes); i++ {
		if s := affinity(k, hashes[i]); s > bestScore {
			best, bestScore = i, s
		}
	}
	return best
}

// SetMembers 更新监听者列表并做最小迁移，返回本次改换归属的连接数。
//
// 迁移规则（搬迁数达到理论下界）：
//   - 离场监听者名下的连接必须迁出；
//   - 为满足均分份额，只从超出份额的监听者名下挤出最少数量的连接；
//   - 其余连接原地不动；被挤出的连接优先回到锚定成员，所以成员数在边界上
//     反复抖动时归属与计数都能复位，不累积漂移。
//
// 成员列表至少一个、ID 非空且互不重复，否则返回 model.ErrBadOption。
func (t *Table) SetMembers(members []string) (int, error) {
	ids, err := normalizeMembers(members)
	if err != nil {
		return 0, err
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.stats.Rebalances++

	if sameMembers(t.members, ids) {
		return 0, nil
	}

	oldMembers := t.members
	n := len(ids)
	newSlot := make(map[string]int, n)
	newHashes := make([]uint64, n)
	for i, id := range ids {
		newSlot[id] = i
		newHashes[i] = memberHash(id, 0)
	}
	oldToNew := make([]int, len(oldMembers))
	for i, id := range oldMembers {
		if ns, ok := newSlot[id]; ok {
			oldToNew[i] = ns
		} else {
			oldToNew[i] = -1
		}
	}

	owned := make([][]entry, n)
	pool := make([]entry, 0)
	for k, v := range t.flows {
		cur := oldToNew[v.cur]
		home := oldToNew[v.home]
		e := entry{k: k, home: home}
		if cur >= 0 {
			owned[cur] = append(owned[cur], e)
		} else {
			pool = append(pool, e)
		}
	}

	// 目标份额：连接在 n 个监听者间均分。余数优先给当前持有最多者，
	// 并列时按成员 ID 决定。这样成员集合不变而只是列表重排时，
	// 目标份额只取决于成员身份而非下标，不会产生任何迁移。
	targets := targetCounts(len(t.flows), n, ids, owned)

	// 超载的监听者按亲和度从低到高挤出连接；被挤出的连接保留锚定槽位。
	for i := range owned {
		if len(owned[i]) <= targets[i] {
			continue
		}
		excess := len(owned[i]) - targets[i]
		es := owned[i]
		mh := newHashes[i]
		sort.Slice(es, func(a, b int) bool {
			sa := affinity(es[a].k, mh)
			sb := affinity(es[b].k, mh)
			if sa != sb {
				return sa < sb
			}
			return keyLess(es[a].k, es[b].k)
		})
		pool = append(pool, es[:excess]...)
		owned[i] = es[excess:]
	}

	// 待分配连接按连接键排序，保证结果只由输入决定，与 map 迭代顺序无关。
	sort.Slice(pool, func(a, b int) bool { return keyLess(pool[a].k, pool[b].k) })

	deficit := make([]int, n)
	for i := range owned {
		deficit[i] = targets[i] - len(owned[i])
	}

	moved := 0
	for _, e := range pool {
		best := -1
		// 优先回到锚定成员（仍在场且有缺口），否则取缺口非零、亲和度最高的监听者。
		if e.home >= 0 && deficit[e.home] > 0 {
			best = e.home
		} else {
			var bestScore uint64
			for i := 0; i < n; i++ {
				if deficit[i] <= 0 {
					continue
				}
				score := affinity(e.k, newHashes[i])
				if best < 0 || score > bestScore {
					best, bestScore = i, score
				}
			}
		}
		if best < 0 {
			// 份额之和等于连接数，理论上不可达；保留错误而不是静默丢连接。
			return 0, model.ErrConflict
		}
		if e.home < 0 {
			// 锚定成员已离场，在新成员上重新锚定。
			e.home = best
		}
		deficit[best]--
		owned[best] = append(owned[best], e)
		moved++
	}

	// 写回归属并重建计数；旧槽位已全部被覆盖。
	for i := range owned {
		for _, e := range owned[i] {
			t.flows[e.k] = flowVal{cur: uint16(i), home: uint16(e.home)}
		}
	}
	t.members = ids
	t.hashes = newHashes
	t.index = newSlot
	t.counts = make([]int, n)
	for i := range owned {
		t.counts[i] = len(owned[i])
	}
	t.stats.Migrated += int64(moved)
	return moved, nil
}

// targetCounts 返回 total 条连接在 n 个监听者间的均分目标。
//
// 每人先得 total/n 条；余下的 total%n 条按"当前持有数从多到少、其次成员 ID
// 字典序"依次各补一条。把余数给持有最多者，需要迁出的连接数最少（达到下界）；
// 用成员 ID 而非下标做并列裁决，保证成员集合不变、仅列表重排时不产生迁移。
func targetCounts(total, n int, ids []string, owned [][]entry) []int {
	out := make([]int, n)
	base := total / n
	for i := range out {
		out[i] = base
	}
	rem := total % n
	if rem == 0 {
		return out
	}
	order := make([]int, n)
	for i := range order {
		order[i] = i
	}
	sort.Slice(order, func(a, b int) bool {
		ia, ib := order[a], order[b]
		if len(owned[ia]) != len(owned[ib]) {
			return len(owned[ia]) > len(owned[ib])
		}
		return ids[ia] < ids[ib]
	})
	for k := 0; k < rem; k++ {
		out[order[k]]++
	}
	return out
}

func sameMembers(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func keyLess(a, b flowKey) bool {
	if a.a != b.a {
		return a.a < b.a
	}
	return a.b < b.b
}

// Members 返回监听者 ID 快照，顺序即建表/SetMembers 传入的顺序。
func (t *Table) Members() []string {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return append([]string(nil), t.members...)
}

// Counts 返回各监听者当前连接数快照，下标与 Members 一一对应。
func (t *Table) Counts() []int {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return append([]int(nil), t.counts...)
}

// Count 返回某个监听者的当前连接数；不是成员时返回 (0, false)。
func (t *Table) Count(id string) (int, bool) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	i, ok := t.index[id]
	if !ok {
		return 0, false
	}
	return t.counts[i], true
}

// Distribution 返回监听者 ID → 连接数的快照。
func (t *Table) Distribution() map[string]int {
	t.mu.RLock()
	defer t.mu.RUnlock()
	out := make(map[string]int, len(t.members))
	for i, id := range t.members {
		out[id] = t.counts[i]
	}
	return out
}

// Snapshot 在同一把读锁内返回成员、各自连接数与总连接数，
// 三者严格自洽（Counts 之和恒等于 Len），供并发观测使用。
func (t *Table) Snapshot() (members []string, counts []int, total int) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	members = append([]string(nil), t.members...)
	counts = append([]int(nil), t.counts...)
	return members, counts, len(t.flows)
}

// Len 返回表中连接数。
func (t *Table) Len() int {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return len(t.flows)
}

// Capacity 返回条目上限。
func (t *Table) Capacity() int { return t.capacity }

// Stats 返回累计计数快照。
func (t *Table) Stats() Stats {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.stats
}

// Release 移除一条已关闭的连接，释放表项；连接不在表中时返回 false。
//
// 长期运行的监听组必须调用它，否则表项只增不减、最终建连全部失败。
func (t *Table) Release(f Flow) bool {
	k := keyOf(f)
	t.mu.Lock()
	defer t.mu.Unlock()
	v, ok := t.flows[k]
	if !ok {
		return false
	}
	delete(t.flows, k)
	t.counts[v.cur]--
	t.stats.Released++
	return true
}

// Owner 返回一条已登记连接的监听者；未登记时返回 ("", false)。
func (t *Table) Owner(f Flow) (string, bool) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	v, ok := t.flows[keyOf(f)]
	if !ok {
		return "", false
	}
	return t.members[v.cur], true
}

// EstimatedBytes 返回容量填满时的保守内存估算；成员表与元数据另计少许。
func EstimatedBytes(capacity int) int64 {
	return int64(capacity) * entryBytes
}
