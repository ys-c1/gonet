package connpool

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"
)

// BenchmarkGetPut 单 goroutine 取用/归还，衡量复用热路径开销与分配。
func BenchmarkGetPut(b *testing.B) {
	p, _ := New(200)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		id, err := p.Get()
		if err != nil {
			b.Fatal(err)
		}
		p.Put(id)
	}
}

// BenchmarkGetPutParallel 多 goroutine 并发取用/归还，竞争同一把锁与名额。
func BenchmarkGetPutParallel(b *testing.B) {
	p, _ := New(200)
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			id, err := p.Get()
			if err != nil {
				b.Fatal(err)
			}
			p.Put(id)
		}
	})
}

// BenchmarkAcquireHandoff 名额耗尽的边界：固定 16 个借用者，其余取用全部走
// 排队-移交路径，衡量等待唤醒与记账开销（不离线轮询）。
func BenchmarkAcquireHandoff(b *testing.B) {
	const max = 16
	p, _ := New(max)
	// 先建立并归还 max 条连接，使后续取用全部走空闲复用与排队移交。
	for i := 0; i < max; i++ {
		id, err := p.Get()
		if err != nil {
			b.Fatal(err)
		}
		p.Put(id)
	}
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			id, err := p.Acquire(ctx)
			if err != nil {
				b.Fatal(err)
			}
			p.Put(id)
		}
	})
}

// Example 演示典型用法：并发取用、名额受控、复用率可观测。
func Example() {
	p, _ := NewWithIdleCap(4, 4)
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 10; j++ {
				id, err := p.AcquireTimeout(time.Second)
				if err != nil {
					continue
				}
				p.Put(id)
			}
		}()
	}
	wg.Wait()
	st := p.Stats()
	fmt.Printf("live<=max: %v, reused: %v\n", st.Live <= st.Max, st.Reused > 0)
	// Output:
	// live<=max: true, reused: true
}
