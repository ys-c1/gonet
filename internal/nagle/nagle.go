// Package nagle 做小包合并与延迟发送决策。
package nagle

// State 是发送侧状态。
type State struct {
	Unacked int
	Pending int
}

// CanSend 判断当前小包能否立即发送：无未确认或待发足够大。
func CanSend(s State, mss int) bool {
	if mss <= 0 {
		return true
	}
	if s.Unacked == 0 {
		return true
	}
	return s.Pending >= mss
}

// Wait 返回需要等待的毫秒数，无需等待返回 0。
func Wait(s State, mss, delayMS int) int {
	if CanSend(s, mss) {
		return 0
	}
	if delayMS < 0 {
		return 0
	}
	return delayMS
}

// Merged 返回合并后可减少的包数。
func Merged(sizes []int, mss int) int {
	n := 0
	buf := 0
	for _, s := range sizes {
		if buf+s > mss && buf > 0 {
			n++
			buf = 0
		}
		buf += s
	}
	return n
}
