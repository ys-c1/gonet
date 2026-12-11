package tracing

import (
	"math"
	"sync"
	"sync/atomic"
	"testing"
)

func TestSample(t *testing.T) {
	sp := []Span{{TraceID: "t", Name: "a", CostMS: 5}, {TraceID: "t", Name: "b", CostMS: 9}, {Name: "c", CostMS: 1}}
	if len(Sample(sp, 2)) != 2 {
		t.Fatalf("每 2 个采 1 应得 2：%d", len(Sample(sp, 2)))
	}
	if len(Sample(sp, 0)) != 3 {
		t.Fatal("全采应返回全部")
	}
	if n, c := Slowest(sp); n != "b" || c != 9 {
		t.Fatalf("最慢不对：%s %d", n, c)
	}
	if Broken(sp) != 1 {
		t.Fatalf("缺 ID 应为 1：%d", Broken(sp))
	}
}

// 验收：采样率偏差低于 10%（配置 1/100，实测须落在 1/100 ±10%）。
func TestSamplerRateAccuracy(t *testing.T) {
	s := NewSampler(100)
	const total = 100000
	got := 0
	for i := 0; i < total; i++ {
		if s.ShouldSample() {
			got++
		}
	}
	want := float64(total) / 100
	dev := math.Abs(float64(got)-want) / want
	if dev >= 0.10 {
		t.Fatalf("采样率偏差 %.2f%% 超阈值：got %d want %.0f", dev*100, got, want)
	}
}

// 验收：缺追踪号的片段为 0。
func TestObserveFillsTraceID(t *testing.T) {
	s := NewSampler(100)
	spans := make([]Span, 1200)
	for i := range spans {
		s.Observe(&spans[i])
	}
	if b := Broken(spans); b != 0 {
		t.Fatalf("补齐后仍缺追踪号：%d", b)
	}
	seen := make(map[string]struct{}, len(spans))
	for _, sp := range spans {
		if len(sp.TraceID) != 32 {
			t.Fatalf("追踪号长度应为 32：%q", sp.TraceID)
		}
		if _, dup := seen[sp.TraceID]; dup {
			t.Fatalf("追踪号重复：%q", sp.TraceID)
		}
		seen[sp.TraceID] = struct{}{}
	}
	// 已有追踪号不得被覆盖
	keep := Span{TraceID: "orig"}
	s.Observe(&keep)
	if keep.TraceID != "orig" {
		t.Fatalf("已有追踪号被覆盖：%q", keep.TraceID)
	}
}

// 验收：并发请求观测到的采样数一致（严格等于 ceil(总量/n)）。
func TestSamplerConcurrent(t *testing.T) {
	s := NewSampler(100)
	const workers = 16
	const perWorker = 10000
	var got atomic.Int64
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < perWorker; i++ {
				if s.ShouldSample() {
					got.Add(1)
				}
			}
		}()
	}
	wg.Wait()
	total := workers * perWorker
	want := int64((total + 99) / 100)
	if got.Load() != want {
		t.Fatalf("并发采样数不一致：got %d want %d", got.Load(), want)
	}
}

// 验收：采样分母为 1（及 0、负数）边界不退化，全部采样。
func TestSamplerDenominatorOne(t *testing.T) {
	for _, n := range []int{1, 0, -5} {
		s := NewSampler(n)
		for i := 0; i < 1000; i++ {
			if !s.ShouldSample() {
				t.Fatalf("n=%d 应全采，第 %d 个被拒", n, i)
			}
		}
	}
}

// 验收：采样开销低于请求耗时 2%（基准：判定路径零分配、纳秒级）。
func BenchmarkSamplerOverhead(b *testing.B) {
	s := NewSampler(100)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		s.ShouldSample()
	}
}

func BenchmarkSamplerConcurrent(b *testing.B) {
	s := NewSampler(100)
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			s.ShouldSample()
		}
	})
}

// 判定路径不得分配内存（内存占用恒定，远低于 32MB）。
func TestShouldSampleNoAlloc(t *testing.T) {
	s := NewSampler(100)
	if a := testing.AllocsPerRun(1000, func() { s.ShouldSample() }); a != 0 {
		t.Fatalf("判定路径应零分配，实际 %.1f", a)
	}
}
