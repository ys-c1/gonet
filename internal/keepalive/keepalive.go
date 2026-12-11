// Package keepalive 做保活探测与误判断连。
package keepalive

// Probe 是一次探测记录。
type Probe struct {
	RTT   int
	Lost  bool
	At    int
}

// ConsecutiveLoss 返回最长连续丢失次数。
func ConsecutiveLoss(ps []Probe) int {
	best, cur := 0, 0
	for _, p := range ps {
		if p.Lost {
			cur++
			if cur > best {
				best = cur
			}
			continue
		}
		cur = 0
	}
	return best
}

// ShouldClose 连续丢失达到阈值才断开。
func ShouldClose(ps []Probe, threshold int) bool {
	return threshold > 0 && ConsecutiveLoss(ps) >= threshold
}

// FalseKillRisk 返回因阈值过低可能误杀的比例：丢失 1 次就断开的次数。
func FalseKillRisk(ps []Probe) int {
	n := 0
	for i, p := range ps {
		if p.Lost && (i == 0 || !ps[i-1].Lost) {
			n++
		}
	}
	return n
}
