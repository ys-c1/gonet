// Package volumes 管理卷挂载与只读约束。
package volumes

import (
	"path"
	"sync"

	"gonet/internal/model"
)

// Mount 是一条挂载。
type Mount struct {
	Source string
	Target string
	RO     bool
	// Files 是挂载源包含的文件数，用于评估一次写入式挂载会覆盖的文件量。
	Files int
}

// key 归一化挂载点：同一目标路径的不同写法（冗余分隔符、.、末尾 /）视为同一挂载。
// 采用 path（始终以 / 为分隔符），与宿主平台无关，匹配容器内挂载点语义。
func key(target string) string {
	k := path.Clean(target)
	if k == "/" {
		return "/"
	}
	// Clean 已去掉末尾分隔符，根路径单独保留。
	return k
}

// sameOrUnder 判断 child 是否就是 parent 或位于 parent 子树内，按路径段判定边界，
// 例如 /a 与 /a/b 同树，但 /a 与 /ab 互不相关。
func sameOrUnder(parent, child string) bool {
	if parent == "/" || parent == child {
		return true
	}
	return len(child) > len(parent) && child[:len(parent)] == parent && child[len(parent)] == '/'
}

// Check 校验挂载列表：源与目标不能为空，目标不能重复（按归一化路径判定）。
func Check(ms []Mount) error {
	seen := map[string]bool{}
	for _, m := range ms {
		if m.Source == "" || m.Target == "" {
			return model.ErrBadOption
		}
		k := key(m.Target)
		if seen[k] {
			return model.ErrConflict
		}
		seen[k] = true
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

// Upgrade 尝试把只读改为可写。
//
// 只读约束是安全边界：任何把 RO 挂载升级为可写的请求都必须被拒绝（ErrConflict），
// 只有已经可写的目标返回 ErrConflict 表示无需升级；目标不存在返回 ErrNotFound。
// 该函数不会修改入参，只读挂载永远不会被升级。
func Upgrade(ms []Mount, target string) error {
	for _, m := range ms {
		if m.Target == target {
			// 只读挂载拒绝升级；已是可写也不存在“升级”的语义。
			return model.ErrConflict
		}
	}
	return model.ErrNotFound
}

// entry 是 Manager 内部记录的一条挂载。
type entry struct {
	source string
	ro     bool
	files  int
}

// Manager 是并发安全的挂载表。
//
// 挂载点保存在 map 中，挂载/卸载/查询均为 O(1)，表只持有当前有效挂载，
// 因此在路径边界上长期反复挂载/卸载不会积累条目，耗时不退化。
type Manager struct {
	mu sync.RWMutex
	// mounts 的键是归一化后的目标路径。
	mounts map[string]entry
	// overwritten 记录被覆盖的文件总数；冲突在写入前即被拒绝，故恒为 0。
	overwritten int
}

// New 创建挂载管理器。
func New() *Manager {
	return &Manager{mounts: map[string]entry{}}
}

// NewManager 是 New 的别名，便于按领域语义命名的调用方使用。
func NewManager() *Manager { return New() }

// Mount 挂载一条卷。
//
//   - 源或目标为空：ErrBadOption；
//   - 目标已被占用（含归一化后等价的重复路径）：ErrConflict，拒绝挂载，
//     已存在的挂载（含只读挂载）原样保留，不覆盖任何文件；
//   - 成功返回 nil。
func (m *Manager) Mount(mt Mount) error {
	if mt.Source == "" || mt.Target == "" {
		return model.ErrBadOption
	}
	k := key(mt.Target)

	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.mounts[k]; ok {
		// 同一目标的第二次挂载直接拒绝，只读挂载也不会被可写请求顶替。
		return model.ErrConflict
	}
	m.mounts[k] = entry{source: mt.Source, ro: mt.RO, files: mt.Files}
	return nil
}

// Unmount 卸载目标挂载，不存在返回 ErrNotFound。
func (m *Manager) Unmount(target string) error {
	k := key(target)
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.mounts[k]; !ok {
		return model.ErrNotFound
	}
	delete(m.mounts, k)
	return nil
}

// Get 查询挂载。
func (m *Manager) Get(target string) (Mount, bool) {
	k := key(target)
	m.mu.RLock()
	defer m.mu.RUnlock()
	e, ok := m.mounts[k]
	if !ok {
		return Mount{}, false
	}
	return Mount{Source: e.source, Target: k, RO: e.ro, Files: e.files}, true
}

// ReadOnly 报告目标是否为只读挂载；不存在返回 false。
func (m *Manager) ReadOnly(target string) bool {
	k := key(target)
	m.mu.RLock()
	defer m.mu.RUnlock()
	e, ok := m.mounts[k]
	return ok && e.ro
}

// Len 返回当前挂载数。
func (m *Manager) Len() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.mounts)
}

// Count 返回当前挂载数，是 Len 的语义别名。
func (m *Manager) Count() int { return m.Len() }

// WritableCount 返回当前可写挂载数。
func (m *Manager) WritableCount() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	n := 0
	for _, e := range m.mounts {
		if !e.ro {
			n++
		}
	}
	return n
}

// Overwritten 返回自管理器创建以来被覆盖的文件数。
// 重复目标在写入前即被拒绝，该值恒为 0。
func (m *Manager) Overwritten() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.overwritten
}

// Upgrade 拒绝把只读挂载升级为可写：只读约束不允许在运行期被放开。
// 目标不存在返回 ErrNotFound，其余情况（只读或已可写）返回 ErrConflict，
// 挂载表不发生任何变更。
func (m *Manager) Upgrade(target string) error {
	k := key(target)
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.mounts[k]; !ok {
		return model.ErrNotFound
	}
	return model.ErrConflict
}

// WithinBoundary 报告 child 是否落在 root 挂载子树内（含 root 本身），按路径段判定。
func WithinBoundary(root, child string) bool {
	return sameOrUnder(key(root), key(child))
}
