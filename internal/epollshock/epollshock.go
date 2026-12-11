// Package epollshock 检测惊群与连接分配不均。
package epollshock

// Stat 是一次统计。
type Stat struct {
	Worker  int
	Wake    int
	Handled int
}

// Imbalance 返回处理量极差。
func Imbalance(stats []Stat) int {
	if len(stats) == 0 {
		return 0
	}
	min, max := stats[0].Handled, stats[0].Handled
	for _, s := range stats {
		if s.Handled < min {
			min = s.Handled
		}
		if s.Handled > max {
			max = s.Handled
		}
	}
	return max - min
}

// Thundering 返回唤醒次数超过处理次数 ratio 倍的 worker 数。
func Thundering(stats []Stat, ratio int) int {
	n := 0
	for _, s := range stats {
		if ratio > 0 && s.Wake > s.Handled*ratio {
			n++
		}
	}
	return n
}

// Useful 返回唤醒利用率。
func Useful(stats []Stat) float64 {
	wake, handled := 0, 0
	for _, s := range stats {
		wake += s.Wake
		handled += s.Handled
	}
	if wake == 0 {
		return 0
	}
	return float64(handled) / float64(wake)
}
