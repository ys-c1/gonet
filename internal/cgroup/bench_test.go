package cgroup_test

import (
	"testing"

	"gonet/internal/cgroup"
)

// BenchmarkQuotaAcquireRelease 测量一对同步准入/归还的开销。
func BenchmarkQuotaAcquireRelease(b *testing.B) {
	q := cgroup.NewDefaultQuota()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := q.Acquire(1); err != nil {
			b.Fatal(err)
		}
		if err := q.Release(1); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkQuotaStats 测量一致快照读取的开销。
func BenchmarkQuotaStats(b *testing.B) {
	q := cgroup.NewDefaultQuota()
	if err := q.Acquire(mib(64)); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = q.Stats()
	}
}

// BenchmarkQuotaConcurrent 是 16 goroutine 并发申请/归还的吞吐。
func BenchmarkQuotaConcurrent(b *testing.B) {
	q := cgroup.NewDefaultQuota()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if err := q.Acquire(mib(1)); err != nil {
				b.Fatal(err)
			}
			if err := q.Release(mib(1)); err != nil {
				b.Fatal(err)
			}
		}
	})
}
