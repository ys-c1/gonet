package zerocopy

import (
	"slices"
	"sync"
	"testing"
	"time"

	"gonet/internal/model"
)

func TestRefs(t *testing.T) {
	tb := New()
	if err := tb.Acquire(1, 100); err != nil {
		t.Fatal(err)
	}
	_ = tb.Retain(1)
	if tb.Refs(1) != 2 {
		t.Fatalf("引用应为 2：%d", tb.Refs(1))
	}
	if freed, _ := tb.Release(1); freed {
		t.Fatal("不应释放")
	}
	if freed, _ := tb.Release(1); !freed {
		t.Fatal("应释放")
	}
	if tb.Refs(1) != 0 {
		t.Fatalf("释放后应为 0：%d", tb.Refs(1))
	}
	if err := tb.Acquire(1, 10); err != nil {
		t.Fatal(err)
	}
	if err := tb.Acquire(1, 10); err != model.ErrConflict {
		t.Fatalf("重复建应报错：%v", err)
	}
}

// 归零才释放：计数未归零时不释放，归零后立即释放。
func TestFreeOnlyAtZero(t *testing.T) {
	tb := New()
	if err := tb.Acquire(7, 64); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 5; i++ {
		if err := tb.Retain(7); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 5; i++ {
		freed, err := tb.Release(7)
		if err != nil {
			t.Fatal(err)
		}
		if freed {
			t.Fatalf("第 %d 次释放时不应释放", i+1)
		}
		if tb.Live() != 1 || tb.Bytes() != 64 {
			t.Fatalf("未归零不应回收：live=%d bytes=%d", tb.Live(), tb.Bytes())
		}
	}
	freed, err := tb.Release(7)
	if err != nil || !freed {
		t.Fatalf("归零应释放：freed=%v err=%v", freed, err)
	}
	if tb.Live() != 0 || tb.Bytes() != 0 {
		t.Fatalf("释放后应无存活：live=%d bytes=%d", tb.Live(), tb.Bytes())
	}
	// 过度释放应报错而不是重复回收。
	if _, err := tb.Release(7); err != model.ErrNotFound {
		t.Fatalf("重复释放应报不存在：%v", err)
	}
}

// 并发收包：多 goroutine 同时 Acquire/Retain/Release，计数须正确、零泄漏。
func TestConcurrentNoLeak(t *testing.T) {
	tb := New()
	const workers = 16
	const rounds = 5000
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(base int) {
			defer wg.Done()
			for i := 0; i < rounds; i++ {
				id := base*rounds + i
				if err := tb.Acquire(id, 1500); err != nil {
					t.Error(err)
					return
				}
				if err := tb.Retain(id); err != nil {
					t.Error(err)
					return
				}
				if freed, _ := tb.Release(id); freed {
					t.Errorf("id %d 还有一次引用，不应释放", id)
					return
				}
				if freed, _ := tb.Release(id); !freed {
					t.Errorf("id %d 引用归零，应释放", id)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	if got := tb.Live(); got != 0 {
		t.Fatalf("泄漏 %d 个缓冲", got)
	}
	if got := tb.Bytes(); got != 0 {
		t.Fatalf("泄漏 %d 字节", got)
	}
}

// 内存额度：存活字节不得超过上限（如 256MB），释放后额度可回收。
func TestBytesLimit(t *testing.T) {
	const limit = 256 << 20 // 256MB
	tb := NewWithLimit(limit)
	const bufLen = 1 << 20 // 1MB
	n := 0
	for ; ; n++ {
		err := tb.Acquire(n, bufLen)
		if err == model.ErrFull {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	if n != 256 {
		t.Fatalf("应恰好容纳 256 个 1MB 缓冲，实际 %d", n)
	}
	if tb.Bytes() != limit {
		t.Fatalf("存活字节应为 256MB：%d", tb.Bytes())
	}
	// 释放一半后可再次申请。
	for i := 0; i < 128; i++ {
		if freed, _ := tb.Release(i); !freed {
			t.Fatal("应释放")
		}
	}
	for i := 0; i < 128; i++ {
		if err := tb.Acquire(1000+i, bufLen); err != nil {
			t.Fatalf("释放后应能再申请：%v", err)
		}
	}
	if err := tb.Acquire(2000, bufLen); err != model.ErrFull {
		t.Fatalf("超额度应报容量不足：%v", err)
	}
	for i := 128; i < 256; i++ {
		tb.Release(i)
	}
	for i := 0; i < 128; i++ {
		tb.Release(1000 + i)
	}
	if tb.Live() != 0 || tb.Bytes() != 0 {
		t.Fatalf("全部释放后应归零：live=%d bytes=%d", tb.Live(), tb.Bytes())
	}
}

// 释放耗时：p99 与均值均不得超过 100 微秒（单点毛刺交给运行时，统计口径看分布）。
func TestReleaseLatency(t *testing.T) {
	tb := New()
	const n = 100000
	for i := 0; i < n; i++ {
		if err := tb.Acquire(i, 1500); err != nil {
			t.Fatal(err)
		}
	}
	durs := make([]time.Duration, n)
	for i := 0; i < n; i++ {
		start := time.Now()
		if freed, _ := tb.Release(i); !freed {
			t.Fatal("应释放")
		}
		durs[i] = time.Since(start)
	}
	slices.Sort(durs)
	p99 := durs[n*99/100]
	avg := durs[0]
	for _, d := range durs[1:] {
		avg += d
	}
	avg /= n
	if p99 > 100*time.Microsecond {
		t.Fatalf("p99 释放耗时 %v 超过 100µs", p99)
	}
	if avg > 100*time.Microsecond {
		t.Fatalf("平均释放耗时 %v 超过 100µs", avg)
	}
	if tb.Live() != 0 {
		t.Fatalf("泄漏 %d 个缓冲", tb.Live())
	}
}

// 长期运行不退化：反复建放，末尾窗口的平均释放耗时不明显高于开头，且零泄漏。
func TestLongRunNoDegradation(t *testing.T) {
	tb := New()
	const rounds = 200
	const perRound = 2000
	window := func() time.Duration {
		var total time.Duration
		for r := 0; r < rounds; r++ {
			base := r * perRound
			for i := 0; i < perRound; i++ {
				if err := tb.Acquire(base+i, 1500); err != nil {
					t.Fatal(err)
				}
			}
			start := time.Now()
			for i := 0; i < perRound; i++ {
				if freed, _ := tb.Release(base + i); !freed {
					t.Fatal("应释放")
				}
			}
			total += time.Since(start)
		}
		return total / rounds
	}
	first := window()
	last := window()
	if tb.Live() != 0 || tb.Bytes() != 0 {
		t.Fatalf("长跑后泄漏：live=%d bytes=%d", tb.Live(), tb.Bytes())
	}
	if last > 100*time.Microsecond*perRound {
		t.Fatalf("末尾窗口平均释放耗时 %v 超限", last/perRound)
	}
	if last > first*10 {
		t.Fatalf("释放耗时退化：开头 %v，末尾 %v", first/perRound, last/perRound)
	}
}

func BenchmarkRelease(b *testing.B) {
	tb := New()
	for i := 0; i < b.N; i++ {
		_ = tb.Acquire(i, 1500)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, _ = tb.Release(i)
	}
}

func BenchmarkAcquireRelease(b *testing.B) {
	tb := New()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = tb.Acquire(i, 1500)
		_, _ = tb.Release(i)
	}
}
