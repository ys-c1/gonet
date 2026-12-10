// Package retention 管理消息保留与清理边界。
package retention

// Segment 是一段日志。
type Segment struct {
	Base int
	Size int64
	Age  int
}

// Expired 返回可删除的段下标。
func Expired(segs []Segment, maxAge int, maxBytes int64) []int {
	var out []int
	var total int64
	for _, s := range segs {
		total += s.Size
	}
	for i, s := range segs {
		if maxAge > 0 && s.Age > maxAge {
			out = append(out, i)
			total -= s.Size
			continue
		}
		if maxBytes > 0 && total > maxBytes {
			out = append(out, i)
			total -= s.Size
		}
	}
	return out
}

// Freed 返回可释放字节。
func Freed(segs []Segment, idx []int) int64 {
	var n int64
	for _, i := range idx {
		if i >= 0 && i < len(segs) {
			n += segs[i].Size
		}
	}
	return n
}
