package nscheck

import (
	"fmt"
	"sort"
	"sync"

	"gonet/internal/model"
)

// Manager 是并发安全的命名空间身份分配与注册中心。
//
// 它把“检测”和“保证”分开：Audit 是纯函数，负责检出任意拓扑里的共享
// 维度；Manager 在启动路径上负责生成/准入身份，并通过每个维度的
// “标识 -> 容器”唯一索引保证：凡是成功注册的命名空间，四个维度的
// 标识在全体已注册集合中两两不同，即共享维度恒为 0。
//
// 所有状态由同一把 RWMutex 保护：Provision/Register/Release 持写锁，
// Get/Snapshot/Stats 持读锁；关键区只有 map 读写与几个计数器，
// 单次引导为微秒级，远低于 100ms 启动预算。
type Manager struct {
	mu      sync.RWMutex
	seq     uint64
	records map[string]Namespace
	// owners[k] 是第 k 个维度上 标识值 -> 容器 ID 的唯一索引。
	owners [4]map[string]string
	stats  ManagerStats
}

// ManagerStats 是注册中心的计数快照，用于并发与长期运行的自洽校验。
type ManagerStats struct {
	// Provisions 成功分配（Provision）或登记（Register）的命名空间数。
	Provisions int64
	// Releases 成功释放的命名空间数。
	Releases int64
	// Rejections 被拒绝的变更操作数（空 ID、重复 ID、标识冲突等）。
	Rejections int64
	// Audits 通过 Manager.Audit 发起的审计次数。
	Audits int64
}

// NewManager 创建一个空的命名空间注册中心。
func NewManager() *Manager {
	m := &Manager{records: make(map[string]Namespace)}
	for k := range m.owners {
		m.owners[k] = make(map[string]string)
	}
	return m
}

// Provision 为容器分配一组全新的、四维各自唯一的命名空间标识并注册。
// 同一容器 ID 重复分配返回包装了 model.ErrConflict 的错误；空 ID 返回
// 包装了 model.ErrBadOption 的错误。
func (m *Manager) Provision(containerID string) (Namespace, error) {
	if containerID == "" {
		m.reject()
		return Namespace{}, fmt.Errorf("%w: 容器 ID 不能为空", model.ErrBadOption)
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	if _, exists := m.records[containerID]; exists {
		m.stats.Rejections++
		return Namespace{}, fmt.Errorf("%w: 容器 %q 已注册命名空间", model.ErrConflict, containerID)
	}

	m.seq++
	seq := m.seq
	ns := Namespace{
		PID:   fmt.Sprintf("ns-pid-%06d", seq),
		Net:   fmt.Sprintf("ns-net-%06d", seq),
		Mount: fmt.Sprintf("ns-mount-%06d", seq),
		UTS:   fmt.Sprintf("ns-uts-%06d", seq),
	}
	m.putLocked(containerID, ns)
	m.stats.Provisions++
	return ns, nil
}

// Register 登记调用方自带的命名空间标识（例如从真实
// /proc/<pid>/ns 读到的 inode 字符串）。登记前做四维非空与全局唯一
// 校验：任一维度标识已被别的容器占用就整体拒绝，不留下半条记录。
func (m *Manager) Register(containerID string, ns Namespace) error {
	if containerID == "" {
		m.reject()
		return fmt.Errorf("%w: 容器 ID 不能为空", model.ErrBadOption)
	}
	values := ns.Values()
	for k, v := range values {
		if v == "" {
			m.reject()
			return fmt.Errorf("%w: 容器 %q 的 %s 维度标识为空",
				model.ErrBadOption, containerID, Dimensions[k])
		}
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	if _, exists := m.records[containerID]; exists {
		m.stats.Rejections++
		return fmt.Errorf("%w: 容器 %q 已注册命名空间", model.ErrConflict, containerID)
	}
	for k, v := range values {
		if owner, ok := m.owners[k][v]; ok && owner != containerID {
			m.stats.Rejections++
			return fmt.Errorf("%w: 维度 %s 的标识 %q 已被容器 %q 占用",
				model.ErrConflict, Dimensions[k], v, owner)
		}
	}

	m.putLocked(containerID, ns)
	m.stats.Provisions++
	return nil
}

// putLocked 写入记录与四维唯一索引；调用方必须持有写锁。
func (m *Manager) putLocked(id string, ns Namespace) {
	m.records[id] = ns
	values := ns.Values()
	for k, v := range values {
		m.owners[k][v] = id
	}
}

// Release 注销容器并释放其四个维度的标识索引（标识序列本身不复用，
// 保证长期 churn 后也不会把新容器分配到仍可能被旧引用观察到的 ID）。
// 容器不存在返回包装了 model.ErrNotFound 的错误。
func (m *Manager) Release(containerID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	ns, ok := m.records[containerID]
	if !ok {
		m.stats.Rejections++
		return fmt.Errorf("%w: 容器 %q 未注册", model.ErrNotFound, containerID)
	}
	delete(m.records, containerID)
	for k, v := range ns.Values() {
		delete(m.owners[k], v)
	}
	m.stats.Releases++
	return nil
}

// Get 返回容器已注册的命名空间。
func (m *Manager) Get(containerID string) (Namespace, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	ns, ok := m.records[containerID]
	return ns, ok
}

// Len 返回当前注册的容器数。
func (m *Manager) Len() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.records)
}

// Stats 返回计数快照。
func (m *Manager) Stats() ManagerStats {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.stats
}

// Snapshot 返回当前注册集合的稳定快照，按容器 ID 排序，
// 使审计输入顺序确定、并发结论可逐字比较。
func (m *Manager) Snapshot() []Named {
	m.mu.RLock()
	out := make([]Named, 0, len(m.records))
	for id, ns := range m.records {
		out = append(out, Named{Name: id, NS: ns})
	}
	m.mu.RUnlock()
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// Audit 对当前注册快照执行确定性全量审计，并累加审计计数。
// Manager 的准入唯一性保证返回 Report 始终 Isolated==true；
// 该方法仍走完整 Audit 逻辑，使“检测”与“保证”互相独立、可交叉验证。
func (m *Manager) Audit() Report {
	snap := m.Snapshot()
	m.mu.Lock()
	m.stats.Audits++
	m.mu.Unlock()
	return Audit(snap)
}

// reject 在未持锁的非法参数路径上累加拒绝计数。
func (m *Manager) reject() {
	m.mu.Lock()
	m.stats.Rejections++
	m.mu.Unlock()
}
