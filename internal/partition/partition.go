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

// Moved 按成员级计数差估算搬迁的分区数。
//
// 口径：对每个成员，before 与 after 中较少的一半视为原地保留，
// 差额即需要迁移的分区数。这给出了搬迁数的必然下界，但看不到具体归属，
// 对"同一成员内部换分区"和"成员 ID 重排"会低估；需要精确值时用
// MovedOwners，或直接取 Rebalance 的返回值，它按分区逐条比对。
//
// 保留本函数是为了兼容既有调用：原实现只遍历 before 的下标，
// 且把 after[i] > before[i] 的成员多出的分区当成负搬迁凭空扣减，两者都已修正。
func Moved(before, after []int) int {
	n := 0
	for i := 0; i < len(before) && i < len(after); i++ {
		if before[i] > after[i] {
			n += before[i] - after[i]
		}
	}
	// before 中多出来的成员（对应 after 里没有的成员）视为全部迁出。
	for i := len(after); i < len(before); i++ {
		n += before[i]
	}
	// after 中多出来的成员（新加入）不产生搬迁，缺口由上面迁出的分区填补。
	return n
}

// MovedOwners 逐分区比对归属，返回真正换了主人的分区数。
// 首次分配（before[i] 为 -1）不算搬迁。
func MovedOwners(before, after []int) int {
	n := 0
	for i := 0; i < len(before) && i < len(after); i++ {
		if before[i] != -1 && after[i] != before[i] {
			n++
		}
	}
	return n
}

// Counts 统计每个成员名下的分区数，下标与 members 一一对应。
// 不属于任何当前成员的分区计入 extra，返回 extra 便于对账。
func Counts(owners, members []int) (counts []int, extra int) {
	pos := make(map[int]int, len(members))
	for i, m := range members {
		pos[m] = i
	}
	counts = make([]int, len(members))
	for _, o := range owners {
		if p, ok := pos[o]; ok {
			counts[p]++
		} else {
			extra++
		}
	}
	return counts, extra
}
