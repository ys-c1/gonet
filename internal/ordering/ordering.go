// Package ordering 检查分区内顺序与乱序。
package ordering

// Event 是一条事件。
type Event struct {
	Seq      int
	Partition int
}

// OutOfOrder 返回乱序发生的次数。
func OutOfOrder(evs []Event) int {
	last := map[int]int{}
	n := 0
	for _, e := range evs {
		if p, ok := last[e.Partition]; ok && e.Seq < p {
			n++
		}
		last[e.Partition] = e.Seq
	}
	return n
}

// PerPartitionOK 判断每个分区是否严格递增。
func PerPartitionOK(evs []Event) bool { return OutOfOrder(evs) == 0 }

// Gaps 返回分区内缺失的序号数。
func Gaps(evs []Event, partition int) int {
	seen := map[int]bool{}
	max := 0
	for _, e := range evs {
		if e.Partition != partition {
			continue
		}
		seen[e.Seq] = true
		if e.Seq > max {
			max = e.Seq
		}
	}
	n := 0
	for i := 1; i <= max; i++ {
		if !seen[i] {
			n++
		}
	}
	return n
}
