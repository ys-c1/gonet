package offset

import (
	"fmt"
	"sync/atomic"
	"testing"
)

// BenchmarkCommitExistingKey 测量稳态热路径：4096 个已存在的键轮转，
// 每个键的位点单调递增。键字符串与位点切片都复用，Commit 本身应零分配。
func BenchmarkCommitExistingKey(b *testing.B) {
	const keyCount = 4096
	keys := make([]string, keyCount)
	for i := range keys {
		keys[i] = fmt.Sprintf("bench-hot-%04d", i)
	}
	s := New()
	offs := make([]int, keyCount)
	for i, k := range keys {
		offs[i] = i
		if err := s.Commit(k, offs[i]); err != nil {
			b.Fatal(err)
		}
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		k := i % keyCount
		offs[k]++
		if err := s.Commit(keys[k], offs[k]); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkCommitHotKeyParallel 测量最极端的争用：所有 goroutine 提交同一个
// 热点 topic，位点来自全局原子序列、到达顺序任意（大量陈旧提交被拒），
// 对应题面“并发提交同一消费位点”的场景与 5ms 往返预算。
func BenchmarkCommitHotKeyParallel(b *testing.B) {
	s := New()
	var seq atomic.Int64
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			off := int(seq.Add(1))
			_ = s.Commit("single-hot-topic", off)
		}
	})
}

// BenchmarkCommitShardedParallel 测量多键分片下的并发提交：原子轮转选键、
// 每键独立原子递增，锁竞争被 16 个分片摊薄。
func BenchmarkCommitShardedParallel(b *testing.B) {
	const keyCount = 4096
	keys := make([]string, keyCount)
	for i := range keys {
		keys[i] = fmt.Sprintf("bench-shard-%04d", i)
	}
	s := New()
	var idx atomic.Uint64
	var offs [keyCount]atomic.Int64
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			k := int(idx.Add(1)-1) % keyCount
			off := int(offs[k].Add(1))
			_ = s.Commit(keys[k], off)
		}
	})
}

// BenchmarkCommittedParallel 测量并发读路径（RLock + map 查询）。
func BenchmarkCommittedParallel(b *testing.B) {
	const keyCount = 4096
	keys := make([]string, keyCount)
	s := New()
	for i := range keys {
		keys[i] = fmt.Sprintf("bench-read-%04d", i)
		_ = s.Commit(keys[i], i)
	}
	var idx atomic.Uint64
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			k := int(idx.Add(1)-1) % keyCount
			_, _ = s.Committed(keys[k])
		}
	})
}

// BenchmarkCommitNewTopic 测量全新键首次提交（含 map 插入与字符串键保留），
// 该路径天然有分配，用于对照热路径。
func BenchmarkCommitNewTopic(b *testing.B) {
	s := New()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = s.Commit(fmt.Sprintf("bench-new-%d", i), i)
	}
}

// BenchmarkSnapshot 测量全表一致快照在 10 万键规模下的拷贝成本。
func BenchmarkSnapshot(b *testing.B) {
	s := New()
	for i := 0; i < 100_000; i++ {
		_ = s.Commit(fmt.Sprintf("bench-snap-%06d", i), i)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = s.Snapshot()
	}
}
