package tcpwindow

import "testing"

// BenchmarkControllerGrantAck 测量窗口记账热路径：Grant + AckExact 各一次
// 64KiB 段，无竞争时应在几十纳秒量级，远低于任何发送调度预算。
func BenchmarkControllerGrantAck(b *testing.B) {
	c, err := NewController(1<<20, 1<<20)
	if err != nil {
		b.Fatal(err)
	}
	const n = 64 << 10
	b.SetBytes(n)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		g := c.Grant(n)
		if g != n {
			b.Fatalf("grant=%d want %d", g, n)
		}
		if err := c.AckExact(g); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkByteRingWriteRead 测量批量环形缓冲的双向拷贝吞吐。
func BenchmarkByteRingWriteRead(b *testing.B) {
	r, err := newByteRing(1 << 20)
	if err != nil {
		b.Fatal(err)
	}
	const n = 64 << 10
	p := make([]byte, n)
	out := make([]byte, n)
	b.SetBytes(2 * n)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := r.Write(p); err != nil {
			b.Fatal(err)
		}
		if got := r.Read(out); got != n {
			b.Fatalf("read=%d want %d", got, n)
		}
	}
}

// BenchmarkPipelineThroughput 跑不限速端到端流水线（64MiB），
// 给出整栈（分段/记账/环拷贝/校验/同步）的吞吐基线。
func BenchmarkPipelineThroughput(b *testing.B) {
	cfg := DefaultPipelineConfig()
	cfg.TotalBytes = 64 << 20
	cfg.LinkRateMBps = 0
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rep := RunPipeline(cfg)
		if !rep.Pass {
			b.Fatalf("流水线验收门失败：%+v", rep.Gates)
		}
		b.ReportMetric(rep.Metrics.GoodputMBps, "MB/s")
	}
}
