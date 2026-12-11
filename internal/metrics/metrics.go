// Package metrics 汇总连接指标口径。
package metrics

// Counter 是连接计数。
type Counter struct {
	Accepted   int
	Closed     int
	Reset      int
	Failed     int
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

// Mismatch 判断口径是否自洽：关闭类事件多于接受。
func Mismatch(c Counter) bool {
	return c.Closed+c.Reset > c.Accepted
}
