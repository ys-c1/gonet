// Package partition 做分区分配与再均衡。
package partition

import (
	"sync"

	"gonet/internal/model"
)

// Stats 是协调器的累计计数，全部在锁内更新，读取时是一次快照。
type Stats struct {
	Adds       int64 // 成功加入次数
	Removes    int64 // 成功移除次数
	Rebalances int64 // 触发的再均衡次数
	Moved      int64 // 累计搬迁的分区数
}

// Coordinator 持有成员列表与分区归属，串行化成员上下线。
//
// 所有对外方法都在同一把锁内完成"改成员 + 重算归属 + 更新计数"，
// 因此并发 Add/Remove 时，任一调用返回的 Counts 都是自洽快照：
// 计数之和等于分区数，且任意两个成员之差不超过 1。
type Coordinator struct {
	mu      sync.Mutex
	owners  []int
	members []int
	nextID  int
	stats   Stats
}

// NewCoordinator 以 n 个分区和初始成员建协调器；成员 ID 由协调器自增分配。
func NewCoordinator(n int, memberCount int) (*Coordinator, error) {
	if n < 0 || n > MaxPartitions || memberCount < 0 {
		return nil, model.ErrBadOption
	}
	before := make([]int, n)
	for i := range before {
		before[i] = -1
	}
	members := make([]int, memberCount)
	for i := range members {
		members[i] = i
	}
	c := &Coordinator{members: members, nextID: memberCount}
	if memberCount > 0 {
		owners, _, err := Rebalance(n, before, members)
		if err != nil {
			return nil, err
		}
		c.owners = owners
	}
	return c, nil
}

// Add 加入一个新成员（ID 自增），返回加入后的计数与本次搬迁数。
func (c *Coordinator) Add() (counts []int, moved int, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	id := c.nextID
	members := append(append([]int(nil), c.members...), id)
	owners, moved, err := Rebalance(len(c.owners), c.owners, members)
	if err != nil {
		return nil, 0, err
	}
	c.nextID++
	c.members = members
	c.owners = owners
	c.stats.Adds++
	c.stats.Rebalances++
	c.stats.Moved += int64(moved)
	counts, _ = Counts(owners, c.members)
	return counts, moved, nil
}

// Remove 移除成员 id；成员不存在返回 ErrNotFound，移除最后一个成员返回 ErrConflict。
func (c *Coordinator) Remove(id int) (counts []int, moved int, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	idx := -1
	for i, m := range c.members {
		if m == id {
			idx = i
			break
		}
	}
	if idx < 0 {
		return nil, 0, model.ErrNotFound
	}
	if len(c.members) == 1 {
		return nil, 0, model.ErrConflict
	}
	members := make([]int, 0, len(c.members)-1)
	members = append(members, c.members[:idx]...)
	members = append(members, c.members[idx+1:]...)
	owners, moved, err := Rebalance(len(c.owners), c.owners, members)
	if err != nil {
		return nil, 0, err
	}
	c.members = members
	c.owners = owners
	c.stats.Removes++
	c.stats.Rebalances++
	c.stats.Moved += int64(moved)
	counts, _ = Counts(owners, c.members)
	return counts, moved, nil
}

// Members 返回当前成员 ID 的快照；Counts 返回各成员分区数快照。
func (c *Coordinator) Members() []int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]int(nil), c.members...)
}

// Counts 返回各成员分区数快照（下标与 Members 一一对应）与不属于任何成员的分区数。
func (c *Coordinator) Counts() ([]int, int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return Counts(c.owners, c.members)
}

// Owners 返回分区归属快照。
func (c *Coordinator) Owners() []int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]int(nil), c.owners...)
}

// Stats 返回累计计数快照。
func (c *Coordinator) Stats() Stats {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.stats
}
