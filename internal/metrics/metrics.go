// Package metrics 汇总连接指标口径。
package metrics

// Counter 是连接计数。
type Counter struct {
	Accepted int
	Closed   int
	Reset    int
	Failed   int
	// Rejected 是被限速器拒绝的建连尝试，拒绝路径必须落账，
	// 否则报表拒绝率会与真实值脱节（如真实 6% 却显示 0.1%）。
	Rejected int
}

// Open 返回当前打开连接数。
func Open(c Counter) int {
	n := c.Accepted - c.Closed - c.Reset
	if n < 0 {
		return 0
	}
	return n
}

// SuccessRate 返回成功建立比例。
func SuccessRate(c Counter) float64 {
	total := c.Accepted + c.Failed
	if total <= 0 {
		return 0
	}
	return float64(c.Accepted) / float64(total)
}

// RejectRate 返回限速拒绝率：被拒尝试 / 建连尝试总数（放行 + 拒绝）。
// 口径必须与限速器观测一致，拒绝数不统计会让该值系统性偏低。
func RejectRate(c Counter) float64 {
	total := c.Accepted + c.Rejected
	if total <= 0 {
		return 0
	}
	return float64(c.Rejected) / float64(total)
}

// Mismatch 判断口径是否自洽：关闭类事件多于接受。
func Mismatch(c Counter) bool {
	return c.Closed+c.Reset > c.Accepted
}
