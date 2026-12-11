// Package nat 管理地址转换表项与老化。
package nat

import "gonet/internal/model"

// Mapping 是一条转换。
type Mapping struct {
	Inside  string
	Outside string
	Expire  int
}

// Table 是转换表。
type Table struct {
	items map[string]Mapping
	conflict int
}

// New 建表。
func New() *Table { return &Table{items: map[string]Mapping{}} }

// Add 建立映射，外部地址冲突计一次并拒绝。
func (t *Table) Add(m Mapping) error {
	if m.Inside == "" || m.Outside == "" {
		return model.ErrBadOption
	}
	for k, v := range t.items {
		if k != m.Inside && v.Outside == m.Outside {
			t.conflict++
			return model.ErrConflict
		}
	}
	t.items[m.Inside] = m
	return nil
}

// Lookup 查找有效映射。
func (t *Table) Lookup(inside string, now int) (string, bool) {
	m, ok := t.items[inside]
	if !ok || m.Expire <= now {
		return "", false
	}
	return m.Outside, true
}

// Age 清理过期项，返回清理数。
func (t *Table) Age(now int) int {
	n := 0
	for k, m := range t.items {
		if m.Expire <= now {
			delete(t.items, k)
			n++
		}
	}
	return n
}

// Conflicts 返回冲突次数。
func (t *Table) Conflicts() int { return t.conflict }
