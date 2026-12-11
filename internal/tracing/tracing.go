// Package tracing 做请求追踪采样与截断。
package tracing

// Span 是一次追踪片段。
type Span struct {
	TraceID string
	Name    string
	CostMS  int
}

// Sample 按每 n 个采样 1 个，n<=0 表示全采。
func Sample(spans []Span, n int) []Span {
	if n <= 0 {
		return append([]Span(nil), spans...)
	}
	var out []Span
	for i, s := range spans {
		if i%n == 0 {
			out = append(out, s)
		}
	}
	return out
}

// Slowest 返回耗时最长的片段名。
func Slowest(spans []Span) (string, int) {
	best := ""
	max := -1
	for _, s := range spans {
		if s.CostMS > max {
			max = s.CostMS
			best = s.Name
		}
	}
	if max < 0 {
		max = 0
	}
	return best, max
}

// Broken 返回缺少 TraceID 的片段数。
func Broken(spans []Span) int {
	n := 0
	for _, s := range spans {
		if s.TraceID == "" {
			n++
		}
	}
	return n
}
