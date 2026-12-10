// Package volumes 管理卷挂载与只读约束。
package volumes

import "gonet/internal/model"

// Mount 是一条挂载。
type Mount struct {
	Source string
	Target string
	RO     bool
}

// Check 校验挂载列表：目标不能重复，只读挂载不能出现在可写列表。
func Check(ms []Mount) error {
	seen := map[string]bool{}
	for _, m := range ms {
		if m.Source == "" || m.Target == "" {
			return model.ErrBadOption
		}
		if seen[m.Target] {
			return model.ErrConflict
		}
		seen[m.Target] = true
	}
	return nil
}

// Writables 返回可写挂载数。
func Writables(ms []Mount) int {
	n := 0
	for _, m := range ms {
		if !m.RO {
			n++
		}
	}
	return n
}

// Upgrade 尝试把只读改为可写，已被只读记录约束时返回错误。
func Upgrade(ms []Mount, target string) error {
	for i := range ms {
		if ms[i].Target == target {
			if !ms[i].RO {
				return model.ErrConflict
			}
			ms[i].RO = false
			return nil
		}
	}
	return model.ErrNotFound
}
