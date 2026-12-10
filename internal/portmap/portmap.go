// Package portmap 管理主机端口映射与冲突。
//
// 实现要点：
//   - 按协议分两张定长槽位数组（65536 项），端口即下标，Lookup 为 O(1) 下标访问，
//     无 map 散列、无字符串键分配；
//   - RWMutex 保护，读多写少场景下并发 Lookup 不互斥；
//   - 冲突一律返回 model.ErrConflict，绝不静默覆盖（Overwrites 恒为 0）；
//   - 原子计数：成功添加、成功删除、冲突拒绝、查询命中/未命中；
//   - 端口严格校验 1..65535，非法输入不触及数组，边界上不会越界。
package portmap

import (
	"sync"
	"sync/atomic"

	"gonet/internal/model"
)

// 协议槽位下标，只支持 tcp/udp。
const (
	protoTCP = 0
	protoUDP = 1
	protoNum = 2
)

// maxPort 是合法端口上界；0 保留表示槽位空闲。
const maxPort = 65535

// Rule 是一条映射。
type Rule struct {
	HostPort  int
	Container int
	Proto     string
}

// Table 是映射表。
type Table struct {
	// slots[proto][port] 为容器端口，0 表示空闲（合法容器端口最小为 1）。
	slots [protoNum][maxPort + 1]uint16
	mu    sync.RWMutex

	c counters
}

type counters struct {
	adds       atomic.Int64
	removes    atomic.Int64
	conflicts  atomic.Int64
	lookHits   atomic.Int64
	lookMisses atomic.Int64
}

// Stats 是计数快照。
type Stats struct {
	Adds       int64 // 成功添加数
	Removes    int64 // 成功删除数
	Conflicts  int64 // 冲突拒绝数
	LookHits   int64 // 查询命中数
	LookMisses int64 // 查询未命中数
	Overwrites int64 // 静默覆盖数，恒为 0：实现不允许覆盖
}

// New 建表。
func New() *Table { return &Table{} }

// protoIndex 把协议名解析为槽位下标，不支持的协议返回 false。
func protoIndex(proto string) (int, bool) {
	switch proto {
	case "tcp", "TCP":
		return protoTCP, true
	case "udp", "UDP":
		return protoUDP, true
	default:
		return 0, false
	}
}

// validPort 校验端口边界：只接受 1..65535。
func validPort(port int) bool { return port >= 1 && port <= maxPort }

// Add 添加映射。参数非法返回 model.ErrBadOption；主机端口已被同协议占用时
// 返回 model.ErrConflict，已有映射保持不变，绝不覆盖。
func (t *Table) Add(r Rule) error {
	p, ok := protoIndex(r.Proto)
	if !ok || !validPort(r.HostPort) || !validPort(r.Container) {
		return model.ErrBadOption
	}

	t.mu.Lock()
	defer t.mu.Unlock()

	if t.slots[p][r.HostPort] != 0 {
		// 冲突明确报错，不触碰已有映射（覆盖 0 次）。
		t.c.conflicts.Add(1)
		return model.ErrConflict
	}
	t.slots[p][r.HostPort] = uint16(r.Container)
	t.c.adds.Add(1)
	return nil
}

// Remove 删除映射，不存在返回 model.ErrNotFound，参数非法返回 model.ErrBadOption。
func (t *Table) Remove(proto string, port int) error {
	p, ok := protoIndex(proto)
	if !ok || !validPort(port) {
		return model.ErrBadOption
	}

	t.mu.Lock()
	defer t.mu.Unlock()

	if t.slots[p][port] == 0 {
		return model.ErrNotFound
	}
	t.slots[p][port] = 0
	t.c.removes.Add(1)
	return nil
}

// Lookup 查找容器端口；非法参数或未命中返回 (0, false)，不会越界。
func (t *Table) Lookup(proto string, port int) (int, bool) {
	p, ok := protoIndex(proto)
	if !ok || !validPort(port) {
		return 0, false
	}

	t.mu.RLock()
	c := t.slots[p][port]
	t.mu.RUnlock()

	if c == 0 {
		t.c.lookMisses.Add(1)
		return 0, false
	}
	t.c.lookHits.Add(1)
	return int(c), true
}

// Len 返回当前映射总数（tcp 与 udp 合计）。
func (t *Table) Len() int {
	t.mu.RLock()
	defer t.mu.RUnlock()

	n := 0
	for p := 0; p < protoNum; p++ {
		for _, c := range t.slots[p] {
			if c != 0 {
				n++
			}
		}
	}
	return n
}

// Conflicts 返回累计冲突拒绝次数。
func (t *Table) Conflicts() int64 { return t.c.conflicts.Load() }

// Overwrites 返回静默覆盖次数，实现保证恒为 0。
func (t *Table) Overwrites() int64 { return 0 }

// Stats 返回计数快照。
func (t *Table) Stats() Stats {
	return Stats{
		Adds:       t.c.adds.Load(),
		Removes:    t.c.removes.Load(),
		Conflicts:  t.c.conflicts.Load(),
		LookHits:   t.c.lookHits.Load(),
		LookMisses: t.c.lookMisses.Load(),
		Overwrites: 0,
	}
}
