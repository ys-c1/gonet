package dedup

import (
	"fmt"
	"sync/atomic"
	"testing"
)

// BenchmarkSeenHit 测量最关键的重复投递热路径：键已在窗口内，
// 每次判定只有哈希、分片锁、映射查询和原子计数，无分配。
func BenchmarkSeenHit(b *testing.B) {
	w, err := New(1_000_000_000)
	if err != nil {
		b.Fatal(err)
	}
	keys := make([]string, 4096)
	for i := range keys {
		keys[i] = fmt.Sprintf("hot-key-%04d", i)
		w.Seen(keys[i], 0)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		w.Seen(keys[i%len(keys)], 1)
	}
}

// BenchmarkSeenHitParallel 测量并发重复判定下的均摊开销，
// 对应并发投递场景与单次 1ms SLA。
func BenchmarkSeenHitParallel(b *testing.B) {
	w, err := New(1_000_000_000)
	if err != nil {
		b.Fatal(err)
	}
	keys := make([]string, 4096)
	for i := range keys {
		keys[i] = fmt.Sprintf("parallel-hot-%04d", i)
		w.Seen(keys[i], 0)
	}
	b.ReportAllocs()
	b.ResetTimer()
	var idx atomic.Uint64
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			n := idx.Add(1)
			w.Seen(keys[n%uint64(len(keys))], 1)
		}
	})
}

// BenchmarkSeenNew 测量全新键首次判定（含建纪元、入队）的开销。
func BenchmarkSeenNew(b *testing.B) {
	w, err := New(1_000_000_000)
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		w.Seen(fmt.Sprintf("new-key-%d", i), 0)
	}
}

// BenchmarkPrunePeriodic 测量周期性 Prune 在没有过期项时的成本：
// 每个分片加锁、查看队首即返回，不做全表扫描。
func BenchmarkPrunePeriodic(b *testing.B) {
	w, err := New(1000)
	if err != nil {
		b.Fatal(err)
	}
	for i := 0; i < 100_000; i++ {
		w.Seen(fmt.Sprintf("prune-%d", i), 0)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		w.Prune(100) // 所有纪元年龄 100 < ttl 1000
	}
}
