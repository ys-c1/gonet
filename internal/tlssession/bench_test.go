package tlssession

import (
	"fmt"
	"testing"
)

// 基准覆盖三条热路径：单路复用命中、并发争用同一票据、到顶后的边界拒绝，
// 以及带 LRU 上限的签发淘汰。结果同时写进 reports/tlssession/verify.log。

func newBenchStore(b *testing.B, max int) *Store {
	b.Helper()
	s := New()
	if err := s.Put(Ticket{ID: "bench", Max: max, Expire: 1 << 30}); err != nil {
		b.Fatal(err)
	}
	return s
}

func BenchmarkResumeHit(b *testing.B) {
	s := newBenchStore(b, 1<<30)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if !s.Resume("bench", 0) {
			b.Fatal("基准票据不应过期或到顶")
		}
	}
}

func BenchmarkResumeParallel(b *testing.B) {
	s := newBenchStore(b, 1<<30)
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_ = s.Resume("bench", 0)
		}
	})
}

func BenchmarkResumeExhaustedBoundary(b *testing.B) {
	s := New()
	if err := s.Put(Ticket{ID: "dead", Max: 1, Expire: 1 << 30}); err != nil {
		b.Fatal(err)
	}
	if !s.Resume("dead", 0) {
		b.Fatal("预热复用应成功")
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if s.Resume("dead", 0) {
			b.Fatal("到顶票据必须拒绝")
		}
	}
}

func BenchmarkPutWithLRU(b *testing.B) {
	s := New(WithCap(4096))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		id := fmt.Sprintf("t-%d", i)
		_ = s.Put(Ticket{ID: id, Max: 1, Expire: 1 << 30})
	}
}
