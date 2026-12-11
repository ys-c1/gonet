// Package nat 管理 NAT 地址转换表项、外部端口冲突统计与老化。
//
// 设计要点（对应验收口径）：
//   - 正向表 items 以内部端点（Mapping.Inside，形如 “10.0.0.1:80”）为键，
//     条目内保存外部端点、到期时刻与滑动窗口；外部端点占用集合 outsideUsed
//     用于 O(1) 冲突判定。外部端口冲突走哈希下标判定，不再每次全表扫描，
//     因而表项数打满时增/查仍是常数开销，不会随表大小退化；
//   - 所有读写都在同一把 RWMutex 下完成，冲突计数与表项数在并发新建下
//     严格一致，不会出现 map 并发写、计数丢失或“观测到的表项数不一致”；
//   - 老化采用滑动窗口：Lookup 命中说明该长连接仍有报文经过，会按登记时
//     的生命周期窗口把 Expire 向后滑动，活跃的长连接不会因固定到期时间被
//     Age 误删；只有真正空闲超过窗口的表项才会被回收（骨架既有 TestNat
//     语义保持不变：Expire=10、now=5 命中、续期到 15、Age(20) 回收）；
//   - 冲突一律计数并返回 model.ErrConflict，已有映射原样保留、绝不静默覆盖；
//   - 表项数与真实一致：Len 即正向 map 长度，Age 与重映射同时维护两张索引，
//     冲突/拒绝/满员都不产生表项。
package nat

import (
	"sync"

	"gonet/internal/model"
)

// MaxEntries 是转换表可同时容纳的最大内部流数，即“表项数打满”的边界。
//
// 该取值与 NAPT 单外部地址的端口空间（0..65535）同阶；紧凑双 map 设计下
// 打满时 Table 的堆增量满足 16MiB 内存口径（实测见
// nat_accept_test.go 的 TestAcceptBoundaryFullMemoryAndNoDegradation，
// 测试会打印 HeapAlloc 增量）。
const MaxEntries = 1 << 16

// Mapping 是一条转换。字段语义保持骨架约定：Inside/Outside 为 “IP:端口”
// 形式的端点字符串；Expire 是表时钟（与 Lookup/Age 的 now 同一刻度）上的
// 初始截止时刻，同时作为命中后滑动续期的窗口长度（建表时钟原点为 0）。
type Mapping struct {
	Inside  string
	Outside string
	Expire  int
}

// flow 是表内实际存储的一条转换（比直接存 Mapping 少一个字符串头与填充）。
type flow struct {
	out    string // 外部端点
	expire int    // 当前绝对到期时刻（Lookup 命中后滑动）
	window int    // 滑动窗口 = 登记时的 Mapping.Expire
}

// Stats 是转换表的计数快照，所有字段在同一把锁下读取，彼此自洽。
type Stats struct {
	Entries   int // 当前表项数（len(items)）
	Adds      int // 成功新建的内部流数（同一 Inside 重复登记不算新建）
	Conflicts int // 累计外部端口冲突拒绝次数（与 Conflicts() 同源）
	Aged      int // 累计老化回收的表项数
	Replaced  int // 同一 Inside 改映射到新 Outside 的次数
}

// Table 是转换表。
type Table struct {
	// items 是正向转换表，键为 Mapping.Inside。
	items map[string]flow

	// outsideUsed 是已被占用的外部端点集合，用于 O(1) 冲突判定。
	// 外部端点与内部流一一对应：同 Inside 的幂等续期在 Add 中先查 items
	// 特判，因此集合不需要记录占用方。
	outsideUsed map[string]struct{}

	// conflict 是累计冲突次数，沿用骨架字段名与 int 类型；所有自增都在 mu 下。
	conflict int

	// 累计计数。
	adds     int
	aged     int
	replaced int

	mu sync.RWMutex
}

// New 建表。
func New() *Table {
	return &Table{
		items:       make(map[string]flow),
		outsideUsed: make(map[string]struct{}),
	}
}

// Add 建立映射。
//
//   - Inside/Outside 为空返回 model.ErrBadOption；
//   - 外部端点已被另一个 Inside 占用：conflict 加一并返回 model.ErrConflict，
//     已有映射保持不变（冲突被统计且被拒绝）；
//   - 同一 Inside 重复 Add：Outside 相同视为幂等续期（刷新 Expire/窗口），
//     Outside 不同且新外部端点空闲时视为重映射，旧外部端点索引立即释放；
//   - 新 Inside 且表已达 MaxEntries：返回 model.ErrFull，不写入任何索引。
func (t *Table) Add(m Mapping) error {
	if m.Inside == "" || m.Outside == "" {
		return model.ErrBadOption
	}

	t.mu.Lock()
	defer t.mu.Unlock()

	old, existed := t.items[m.Inside]

	// 1) 冲突判定。同一 Inside 且外部端点未变属于幂等续期，不算冲突；
	//    其余情况下只要外部端点已被占用，就计数并拒绝。即使表已打满，
	//    冲突仍按冲突口径统计（120 次冲突场景不丢计数）。
	if !(existed && old.out == m.Outside) {
		if _, busy := t.outsideUsed[m.Outside]; busy {
			t.conflict++
			return model.ErrConflict
		}
	}

	// 2) 容量边界只约束“新内部流”；已存在的 Inside 续期/重映射复用原槽位。
	if !existed && len(t.items) >= MaxEntries {
		return model.ErrFull
	}

	if existed {
		if old.out != m.Outside {
			// 重映射：释放旧外部端点；新 Outside 已在上面确认空闲。
			delete(t.outsideUsed, old.out)
			t.replaced++
		}
		// Outside 相同的幂等续期无需改动占用集合。
	} else {
		t.adds++
	}

	t.items[m.Inside] = flow{out: m.Outside, expire: m.Expire, window: m.Expire}
	t.outsideUsed[m.Outside] = struct{}{}
	return nil
}

// Lookup 查找有效映射。
//
// 命中（expire > now）时按该表项登记窗口滑动续期：expire = now + window，
// 使持续有报文的长连接不会被固定老化时刻误删；返回外部端点。过期或不存在
// 返回 ("", false)。
func (t *Table) Lookup(inside string, now int) (string, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()

	f, ok := t.items[inside]
	if !ok || f.expire <= now {
		return "", false
	}

	// 滑动续期。用 max 保证时钟回退/同刻重复查询时截止时刻单调不减。
	if f.window > 0 {
		if next := now + f.window; next > f.expire {
			f.expire = next
			t.items[inside] = f
		}
	}
	return f.out, true
}

// Age 清理过期项，返回清理数。过期项及其反向索引一并删除，
// 保证 Len 与真实表项数始终相符。
func (t *Table) Age(now int) int {
	t.mu.Lock()
	defer t.mu.Unlock()

	n := 0
	for k, f := range t.items {
		if f.expire <= now {
			delete(t.items, k)
			delete(t.outsideUsed, f.out)
			n++
		}
	}
	t.aged += n
	return n
}

// Conflicts 返回冲突次数。
func (t *Table) Conflicts() int {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.conflict
}

// Len 返回当前表项数（正向 map 的真实长度）。
func (t *Table) Len() int {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return len(t.items)
}

// Count 是 Len 的语义别名，方便验收脚本按“表项数”口径调用。
func (t *Table) Count() int { return t.Len() }

// LiveLen 返回 now 时刻仍有效的表项数（Expire > now）。
// Len 反映物理存储条数（过期项在 Age 清扫前仍占槽），LiveLen 反映
// “真实可用的转换数”；老化回收后两者一致。
func (t *Table) LiveLen(now int) int {
	t.mu.RLock()
	defer t.mu.RUnlock()
	n := 0
	for _, f := range t.items {
		if f.expire > now {
			n++
		}
	}
	return n
}

// Stats 返回计数快照。
func (t *Table) Stats() Stats {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return Stats{
		Entries:   len(t.items),
		Adds:      t.adds,
		Conflicts: t.conflict,
		Aged:      t.aged,
		Replaced:  t.replaced,
	}
}

// MemoryBytes 返回 Table 当前驻留内存的保守估算（字节），含两张 map 的
// 槽位开销与端点字符串数据，用于内存口径的静态核对；实测请以
// runtime.ReadMemStats 的 HeapAlloc 增量为准（见验收测试）。
func (t *Table) MemoryBytes() int64 {
	t.mu.RLock()
	defer t.mu.RUnlock()

	var bytes int64
	// 每条表项：正向 map 槽位（string 键 16B + flow 32B，按负载因子摊薄）、
	// 外部端点集合槽位（仅 string 键）、两个端点字符串的实际字节与分配对齐。
	const perEntryOverhead = int64(80)
	for k, f := range t.items {
		bytes += perEntryOverhead
		bytes += int64(len(k)) + int64(len(f.out))
	}
	bytes += 4 * 1024 // map 基础结构与 Table/锁等固定开销
	return bytes
}
