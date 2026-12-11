package acceptdist

import (
	"testing"

	"gonet/internal/model"
)

// dispatchBench 在基准循环中派发 b.N 条连接；若突发耗尽有界队列（共享主机
// 调度抖动时可能发生），按 Pool 的背压契约等待排空后重试，而不是把 ErrFull
// 当作失败——这正是生产路径上的过载行为。
func dispatchBench(b *testing.B, p *Pool, n int) {
	b.Helper()
	for i := 0; i < n; i++ {
		for {
			_, err := p.Dispatch(i)
			if err == nil {
				break
			}
			if err != model.ErrFull {
				b.Fatal(err)
			}
			p.WaitConns()
		}
	}
}

// BenchmarkDefaultHandle 度量单连接微处理成本（应在数十纳秒量级）。
func BenchmarkDefaultHandle(b *testing.B) {
	for i := 0; i < b.N; i++ {
		DefaultHandle(i)
	}
}

// BenchmarkPoolDispatch 度量“分发 + 定向唤醒”路径的吞吐。
// worker 使用空处理器并持续排空；基准结束后等待全部连接完成再关闭。
func BenchmarkPoolDispatch(b *testing.B) {
	p, err := NewPool(Config{
		Workers:  DefaultWorkers,
		QueueCap: 1 << 16,
		Handler:  func(int) {},
	})
	if err != nil {
		b.Fatal(err)
	}
	b.ResetTimer()
	dispatchBench(b, p, b.N)
	b.StopTimer()
	p.WaitConns()
	// 基准的 b.N 远大于队列容量，期间可能触发背压跳过/重试；分配均衡由
	// TestPool_RoundRobinBalanced 等确定性测试覆盖（其队列容量按 N/worker 留足）。
	if err := p.Close(); err != nil {
		b.Fatal(err)
	}
}

// BenchmarkPoolEndToEnd 度量 8 worker 真实处理（含默认处理器与计时记账）的吞吐。
func BenchmarkPoolEndToEnd(b *testing.B) {
	p, err := NewPool(Config{
		Workers:  DefaultWorkers,
		QueueCap: 1 << 16,
		Handler:  DefaultHandle,
	})
	if err != nil {
		b.Fatal(err)
	}
	b.ResetTimer()
	dispatchBench(b, p, b.N)
	b.StopTimer()
	p.WaitConns()
	b.ReportMetric(float64(p.Stats().Latency.P99MS), "p99-ms")
	if err := p.Close(); err != nil {
		b.Fatal(err)
	}
}
