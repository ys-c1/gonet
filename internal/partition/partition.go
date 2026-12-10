// Package partition 做分区分配与再均衡。
package partition

import "gonet/internal/model"

// Assign 把 n 个分区尽量均分给 members，返回每个成员的分区数。
func Assign(n, members int) ([]int, error) {
	if n < 0 || members <= 0 {
		return nil, model.ErrBadOption
	}
	out := make([]int, members)
	for i := 0; i < n; i++ {
		out[i%members]++
	}
	return out, nil
}

// Skew 返回最多与最少之差。
func Skew(counts []int) int {
	if len(counts) == 0 {
		return 0
	}
	min, max := counts[0], counts[0]
	for _, c := range counts {
		if c < min {
			min = c
		}
		if c > max {
			max = c
		}
	}
	return max - min
}

// Moved 返回再均衡时需要搬迁的分区数。
func Moved(before, after []int) int {
	n := 0
	for i := range before {
		if i >= len(after) {
			n += before[i]
			continue
		}
		if after[i] < before[i] {
			n += before[i] - after[i]
		}
	}
	return n
}
