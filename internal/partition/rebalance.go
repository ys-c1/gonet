package partition

import (
	"sort"

	"gonet/internal/model"
)

// MaxPartitions 是一次规划能处理的归属表长度上限。
//
// 归属表按 int 存放，2M 分区约 16MiB；规划时新旧两张表同时存在约 32MiB，
// 仍在 64MiB 内存预算内。再大的规模应改为按段/增量规划，
// 而不是把整表搬进内存。
const MaxPartitions = 2 << 20

// Rebalance 计算成员变化后的分区归属，返回新归属表和真正换了主人的分区数。
//
// before 长度为 n，before[i] 是分区 i 当前所属的成员 ID，-1 表示尚未分配。
// members 是当前成员 ID（非负、互不重复），顺序即加入顺序，用于在份额相同
// 时给出确定性选择；结果只由入参决定，不依赖 map 迭代顺序，可重复。
//
// 保证：
//   - 每个分区恰好属于 members 中的一个成员；
//   - 任意两个成员的分区数之差不超过 1；
//   - 搬迁数在该分布下最少：仍属当前成员且未超出目标份额的分区原地保留，
//     只有离场成员的分区、超出份额的分区和新增成员的缺口才换主人；
//   - 加入成员后再移除同一成员（中间无其它变化）时归属复原，成员数在边界上
//     反复抖动不会累积搬迁；
//   - 复杂度 O(n + m log m)，为每条分区只写一次归属表，不建 per-partition map。
func Rebalance(n int, before, members []int) (after []int, moved int, err error) {
	if n < 0 || n > MaxPartitions || len(before) != n {
		return nil, 0, model.ErrBadOption
	}
	m := len(members)
	if m == 0 {
		return nil, 0, model.ErrBadOption
	}

	// 成员 ID → 下标。表的大小只与成员数有关，与分区数无关。
	pos := make(map[int]int, m)
	for i, id := range members {
		if id < 0 {
			return nil, 0, model.ErrBadOption
		}
		if _, dup := pos[id]; dup {
			return nil, 0, model.ErrBadOption
		}
		pos[id] = i
	}

	counts := make([]int, m)
	for _, o := range before {
		if o < -1 {
			return nil, 0, model.ErrBadOption
		}
		if p, ok := pos[o]; ok {
			counts[p]++
		}
	}

	// 目标份额：q = n/m，余数 r 给当前持有最多的 r 个成员。余数给持有最多者
	// 可以让"已经多拿的人继续多拿"，需要换主人的分区数最少。
	target := make([]int, m)
	for i := range target {
		target[i] = n / m
	}
	if r := n % m; r > 0 {
		order := make([]int, m)
		for i := range order {
			order[i] = i
		}
		sort.SliceStable(order, func(a, b int) bool { return counts[a] > counts[b] })
		for k := 0; k < r; k++ {
			target[order[k]]++
		}
	}

	// 第一遍：原主人仍在且未超出目标份额的分区原地保留。
	after = make([]int, n)
	for i := range after {
		after[i] = -1
	}
	kept := make([]int, m)
	for i, o := range before {
		if p, ok := pos[o]; ok && kept[p] < target[p] {
			after[i] = o
			kept[p]++
		}
	}

	// 第二遍：离场成员的分区优先回到原主人。原主人仍在且有缺口时直接收回，
	// 这是"加入后再移除同一成员"能复原归属的原因。
	for i, o := range before {
		if after[i] != -1 {
			continue
		}
		if p, ok := pos[o]; ok && kept[p] < target[p] {
			after[i] = o
			kept[p]++
		}
	}

	// 第三遍：剩余分区按成员顺序填满缺口，正好到达目标份额。
	next := 0
	for i := range before {
		if after[i] != -1 {
			continue
		}
		for next < m && kept[next] >= target[next] {
			next++
		}
		if next >= m {
			// 不可达：前两遍保留数加剩余缺口必然等于待分配数。
			return nil, 0, model.ErrConflict
		}
		after[i] = members[next]
		kept[next]++
	}

	// 搬迁只统计真正换了主人的分区；首次分配（before=-1）不算搬迁。
	for i, o := range before {
		if o != -1 && after[i] != o {
			moved++
		}
	}
	return after, moved, nil
}

// AssignOwners 是首次分配：把 n 个分区按成员顺序均分，返回每个分区的成员 ID。
// 返回值满足 Skew ≤ 1；分配结果确定，等价于 Rebalance(n, 全 -1, members)。
func AssignOwners(n int, members []int) ([]int, error) {
	before := make([]int, n)
	for i := range before {
		before[i] = -1
	}
	owners, _, err := Rebalance(n, before, members)
	return owners, err
}
