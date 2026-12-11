// Package pmtu 做路径 MTU 探测与分片规避。
package pmtu

// Probe 是一次探测。
type Probe struct {
	Size int
	OK   bool
}

// Best 返回探测成功的最大尺寸。
func Best(ps []Probe) int {
	best := 0
	for _, p := range ps {
		if p.OK && p.Size > best {
			best = p.Size
		}
	}
	return best
}

// Fits 判断报文是否可整包发出。
func Fits(size, mtu int) bool {
	if mtu <= 0 {
		return false
	}
	return size <= mtu
}

// Fragments 返回按 mtu 需要的分片数。
func Fragments(size, mtu int) int {
	if mtu <= 0 || size <= 0 {
		return 0
	}
	return (size + mtu - 1) / mtu
}
