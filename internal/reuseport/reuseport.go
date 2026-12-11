// Package reuseport 模拟端口复用下的连接散列。
package reuseport

import "gonet/internal/model"

// Balance 返回每个监听者分到的连接数。
func Balance(conns, listeners int) ([]int, error) {
	if conns < 0 || listeners <= 0 {
		return nil, model.ErrBadOption
	}
	out := make([]int, listeners)
	for i := 0; i < conns; i++ {
		out[i%listeners]++
	}
	return out, nil
}

// Skew 返回极差。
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

// AfterMemberChange 返回成员变化后需要迁移的连接数。
func AfterMemberChange(before, after []int) int {
	n := 0
	for i := range before {
		if i >= len(after) {
			n += before[i]
			continue
		}
		if before[i] > after[i] {
			n += before[i] - after[i]
		}
	}
	return n
}
