package backlog

import "testing"

// BenchmarkQueuePushPop 测单次入队+出队的稳态开销（定容环形缓冲，无分配）。
func BenchmarkQueuePushPop(b *testing.B) {
	q, _ := New(DefaultCapacity, false)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		q.Push(i)
		q.Pop()
	}
}

// BenchmarkQueueOverflow 测队列满后拒绝路径的开销（计数 + 锁，无切片搬移）。
func BenchmarkQueueOverflow(b *testing.B) {
	q, _ := New(DefaultCapacity, false)
	for i := 0; i < DefaultCapacity; i++ {
		q.Push(i)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		q.Push(i)
	}
}

// BenchmarkQueueParallel 测多 goroutine 竞争下的 Push/Pop 开销。
func BenchmarkQueueParallel(b *testing.B) {
	q, _ := New(DefaultCapacity, false)
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			q.Push(1)
			q.Pop()
		}
	})
}
