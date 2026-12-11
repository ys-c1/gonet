// Package reuseport 模拟端口复用（SO_REUSEPORT）监听组下的连接散列。
//
// 端口复用让多个监听者绑定同一地址与端口，由内核把新连接分给其中一个。
// 内核的朴素做法是按四元组取模，存在两个问题：
//   - 只按源地址散列（或客户端源端口复用）时，同一客户端反复建连会全部
//     落到同一个监听者，其余监听者长期空闲；
//   - 监听者数量变化后全量重散列，几乎所有连接都要迁移。
//
// 本包给出两层能力：
//   - 无状态的 Table.Route：rendezvous 散列，成员变化时只改散列到变化成员的连接；
//   - 有状态的 Table.Admit：在散列的基础上记录每条连接的归属并做有界负载校正，
//     保证各监听者连接数之差不超过 1，成员变化时迁移数取到下界。
//
// 下面的 Balance / Skew / AfterMemberChange 是对"连接数分布"的纯函数视图，
// 便于在不建表的情况下做容量评估。
package reuseport

import "gonet/internal/model"

// Balance 返回把 conns 条连接均分给 listeners 个监听者时，每个监听者的连接数。
//
// 差额不超过 1：前 conns%listeners 个监听者各多分一条。listeners 必须为正，
// conns 不得为负，否则返回 model.ErrBadOption。
func Balance(conns, listeners int) ([]int, error) {
	if conns < 0 || listeners <= 0 {
		return nil, model.ErrBadOption
	}
	out := make([]int, listeners)
	base := conns / listeners
	rem := conns % listeners
	for i := range out {
		out[i] = base
		if i < rem {
			out[i]++
		}
	}
	return out, nil
}

// Skew 返回计数列表的极差（最多与最少之差）。
func Skew(c []int) int {
	if len(c) == 0 {
		return 0
	}
	min, max := c[0], c[0]
	for _, x := range c {
		if x < min {
			min = x
		}
		if x > max {
			max = x
		}
	}
	return max - min
}

// AfterMemberChange 按成员级计数差估算成员变化后需要迁移的连接数。
//
// 口径：某个监听者的连接数从 before[i] 降到 after[i] 时，差额必须迁出；
// 计数上升的监听者接收这些连接，不额外产生迁移；after 中不存在的旧监听者
// 名下连接全部迁出；新增监听者只是接收方，不直接增加迁移数。
//
// 返回的是该分布下的迁移数下界（每条连接只算一次迁出），用于容量评估；
// 若需要逐连接的精确迁移数，使用 Table.SetMembers 的返回值，它按连接
// 归属逐条比对。
func AfterMemberChange(before, after []int) int {
	n := 0
	common := len(before)
	if len(after) < common {
		common = len(after)
	}
	for i := 0; i < common; i++ {
		if before[i] > after[i] {
			n += before[i] - after[i]
		}
	}
	for i := common; i < len(before); i++ {
		n += before[i]
	}
	return n
}
