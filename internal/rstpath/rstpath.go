// Package rstpath 处理异常关闭与资源回收。
package rstpath

// Conn 是一条连接。
type Conn struct {
	ID      int
	Buffered int
	Reset   bool
}

// Reset 立即断开，返回被丢弃的待发字节。
func Reset(c Conn) int {
	if c.Reset {
		return 0
	}
	return c.Buffered
}

// Graceful 正常关闭，返回是否仍有残留缓冲。
func Graceful(c Conn) bool { return c.Buffered > 0 }

// LeakRisk 判断异常关闭后是否可能泄漏：仍有缓冲且未重置。
func LeakRisk(c Conn) bool { return c.Buffered > 0 && !c.Reset }
