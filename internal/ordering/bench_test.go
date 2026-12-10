package ordering

import (
	"fmt"
	"math/rand"
	"sync/atomic"
	"testing"
)

// BenchmarkPushInOrder 测量严格有序到达（无缓冲）的交付热路径：
// 每次 Push 只有分区状态锁、一次比较、一次自增和回调。
func BenchmarkPushInOrder(b *testing.B) {
	sq, err := NewSequencer(Config{})
	if err != nil {
		b.Fatal(err)
	}
	var sink int64
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, err := sq.PushAndDeliver(Event{Seq: i + 1, Partition: 0}, func(Event) {
			atomic.AddInt64(&sink, 1)
		})
		if err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkPushReorderBurst 测量 1200 条乱序突发到达后的补齐交付：
// 首条缺口到达时一次性按序释放整段，摊销成本与缓冲规模线性。
func BenchmarkPushReorderBurst(b *testing.B) {
	const group = 1200
	sq, err := NewSequencer(Config{MaxPendingPerPartition: group * 2})
	if err != nil {
		b.Fatal(err)
	}
	rng := rand.New(rand.NewSource(1))
	order := rng.Perm(group) // 固定的乱序到达模板
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		base := i*group + 1
		// 先投递除 base 外的全部序号，最后补缺口触发一次性按序释放。
		for _, k := range order {
			if k == 0 {
				continue
			}
			if _, err := sq.Push(Event{Seq: base + k, Partition: 0}); err != nil {
				b.Fatal(err)
			}
		}
		if _, err := sq.Push(Event{Seq: base, Partition: 0}); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkPushParallelPartitions 测量跨分区并发下的吞吐与锁竞争：
// 每个分区的序号由各自的原子计数器分配，保证分区内严格递增，
// 不同 goroutine 落在不同分区，全局结构只读共享。
func BenchmarkPushParallelPartitions(b *testing.B) {
	const parts = 64
	sq, err := NewSequencer(Config{MaxPendingPerPartition: 1 << 16})
	if err != nil {
		b.Fatal(err)
	}
	var partitions [parts]atomic.Int64
	var smile atomic.Int64
	for i := range partitions {
		partitions[i].Store(1)
	}
	var turn atomic.Int64
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			p := int(turn.Add(1) % parts)
			seq := partitions[p].Add(1) - 1
			if _, err := sq.PushAndDeliver(Event{Seq: int(seq), Partition: p}, func(Event) {
				smile.Add(1)
			}); err != nil {
				b.Fatal(fmt.Errorf("partition %d seq %d: %w", p, seq, err))
			}
		}
	})
}
