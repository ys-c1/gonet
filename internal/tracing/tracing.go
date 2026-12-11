// Package tracing 做请求追踪采样与截断。
package tracing

import (
	"crypto/rand"
	"encoding/binary"
	"sync/atomic"
	"time"
)

// Span 是一次追踪片段。
type Span struct {
	TraceID string
	Name    string
	CostMS  int
}

// Sampler 以 1/n 的固定比例做流式采样，并发安全。
//
// 判定只依赖一个原子计数器：不按请求批次取模，因此采样率
// 与请求如何分批、如何并发无关；不缓冲任何片段，内存占用恒定。
type Sampler struct {
	n      uint64 // 采样分母；0 表示全采
	seen   atomic.Uint64
	idSeq  atomic.Uint64
	prefix [8]byte
}

// NewSampler 返回每 n 个采样 1 个的 Sampler；n<=1 表示全采。
func NewSampler(n int) *Sampler {
	s := &Sampler{}
	if n > 1 {
		s.n = uint64(n)
	}
	if _, err := rand.Read(s.prefix[:]); err != nil {
		binary.BigEndian.PutUint64(s.prefix[:], uint64(time.Now().UnixNano()))
	}
	return s
}

// ShouldSample 报告当前片段是否应被采样。
// 采样数严格为 ceil(总量/n)，与并发、分批无关；n<=1 时全部采样。
func (s *Sampler) ShouldSample() bool {
	if s.n == 0 {
		return true
	}
	return s.seen.Add(1)%s.n == 1
}

// Observe 处理一个流入的片段：为空 TraceID 补齐追踪号，并返回采样判定。
func (s *Sampler) Observe(sp *Span) bool {
	if sp.TraceID == "" {
		sp.TraceID = s.newTraceID()
	}
	return s.ShouldSample()
}

const hexdigits = "0123456789abcdef"

// newTraceID 生成 32 位十六进制追踪号：实例前缀 + 单调序号，
// 无需加锁即可保证唯一，单次仅一次字符串分配。
func (s *Sampler) newTraceID() string {
	var raw [16]byte
	copy(raw[:8], s.prefix[:])
	binary.BigEndian.PutUint64(raw[8:], s.idSeq.Add(1))
	var buf [32]byte
	for i, b := range raw {
		buf[i*2] = hexdigits[b>>4]
		buf[i*2+1] = hexdigits[b&0x0f]
	}
	return string(buf[:])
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
