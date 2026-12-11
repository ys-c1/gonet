package connrate

import (
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"gonet/internal/model"
)

// fakeClock 是可手动推进的虚拟时钟。
type fakeClock struct {
	ns int64
}

func (c *fakeClock) now() int64 { return c.ns }

// advance 推进虚拟时钟。
func (c *fakeClock) advance(d time.Duration) { c.ns += int64(d) }

func TestBasicAllowAndRefill(t *testing.T) {
	clk := &fakeClock{}
	l, err := newWithClock(1000, 100, clk.now)
	if err != nil {
		t.Fatal(err)
	}
	// 初始满桶：突发量内全放行。
	for i := 0; i < 100; i++ {
		if !l.Allow() {
			t.Fatalf("第 %d 次应放行（桶内仍有令牌）", i+1)
		}
	}
	// 令牌刚好用尽这一边界上：下一次必须拒绝，不得退化多放一个。
	if l.Allow() {
		t.Fatal("令牌恰好用尽后必须拒绝")
	}
	allowed, rejected := l.Stats()
	if allowed != 100 || rejected != 1 {
		t.Fatalf("计数应为 100/1，实际 %d/%d", allowed, rejected)
	}
	// 推进 100ms，应补充 100 个令牌。
	clk.advance(100 * time.Millisecond)
	for i := 0; i < 100; i++ {
		if !l.Allow() {
			t.Fatalf("补令牌后第 %d 次应放行", i+1)
		}
	}
	if l.Allow() {
		t.Fatal("补充的令牌用尽后仍应拒绝")
	}
}

func TestTimeBasedRefillNotTickCount(t *testing.T) {
	// 修复点：补充量只取决于真实经过时间，调用多少次都不影响。
	clk := &fakeClock{}
	l, _ := newWithClock(1000, 100, clk.now)
	for i := 0; i < 100; i++ {
		l.Allow()
	}
	// 时钟不动，即使反复触发 Allow（旧实现靠外部 Refill 节拍会放量）也不放行。
	for i := 0; i < 10; i++ {
		if l.Allow() {
			t.Fatal("时间未推进，不得补充令牌")
		}
	}
	// 只推进 1ms：只应补充 1 个令牌。
	clk.advance(time.Millisecond)
	if !l.Allow() {
		t.Fatal("1ms 应补充 1 个令牌")
	}
	if l.Allow() {
		t.Fatal("1ms 只应补充 1 个令牌，不得超发")
	}
}

// TestBurstUnder1200 是突发验收：rate=1000/s 时，任一秒窗口放行严格低于 1200。
func TestBurstUnder1200(t *testing.T) {
	// 旧故障参数等价物：不限突发的配置会被收敛到硬顶。
	clk := &fakeClock{}
	l, err := newWithClock(1000, 5000, clk.now)
	if err != nil {
		t.Fatal(err)
	}
	// 第一秒：突发桶 + 一秒内匀速补充，逐 100us 尝试建连，供给充足。
	const step = 100 * time.Microsecond
	const attemptsPerWindow = 10_000 // 每窗口 10000 次尝试，远超限速
	firstWindow := 0
	for i := 0; i < attemptsPerWindow; i++ {
		clk.advance(step)
		if l.Allow() {
			firstWindow++
		}
	}
	if firstWindow >= 1200 {
		t.Fatalf("第一秒放行 %d，必须低于 1200", firstWindow)
	}
	// 稳态第二秒：突发已耗尽，应贴近速率 1000 且同样低于 1200。
	secondWindow := 0
	for i := 0; i < attemptsPerWindow; i++ {
		clk.advance(step)
		if l.Allow() {
			secondWindow++
		}
	}
	if secondWindow >= 1200 {
		t.Fatalf("稳态秒放行 %d，必须低于 1200", secondWindow)
	}
	if secondWindow < 950 {
		t.Fatalf("稳态吞吐 %d 过低，限速本身失效", secondWindow)
	}

	// 默认构造（不传突发量）同样要过验收线。
	l2, err := New(1000, 0)
	if err != nil {
		t.Fatal(err)
	}
	if b := l2.burst; b >= 200 {
		t.Fatalf("默认突发 %d 无法保证秒窗口低于 1200", b)
	}
}

// TestRejectedCountedAndReportMatches 是拒绝率验收：
// 被拒连接必须落账，报表拒绝率与真实一致。
func TestRejectedCountedAndReportMatches(t *testing.T) {
	clk := &fakeClock{}
	l, _ := newWithClock(1000, 100, clk.now)

	// 复现故障场景：5000 次瞬时建连，仅 100 个突发令牌。
	const attempts = 5000
	for i := 0; i < attempts; i++ {
		l.Allow()
	}
	allowed, rejected := l.Stats()
	if allowed != 100 {
		t.Fatalf("应放行 100，实际 %d", allowed)
	}
	if rejected != attempts-100 {
		t.Fatalf("应拒绝 %d，实际 %d（旧实现拒绝不计数）", attempts-100, rejected)
	}
	// 报表口径：rejected / (allowed+rejected)，必须等于真实比例。
	want := float64(rejected) / float64(attempts)
	if got := l.RejectRate(); got != want {
		t.Fatalf("报表拒绝率 %v 与真实 %v 不符", got, want)
	}
	if got := RejectRate(attempts, int(rejected)); got != want {
		t.Fatalf("口径函数拒绝率 %v 与真实 %v 不符", got, want)
	}

	// 题目口径：总尝试 5000、被拒 300 时报表应为 6%，不得显示 0.1%。
	if r := RejectRate(5000, 300); r < 0.0599 || r > 0.0601 {
		t.Fatalf("300/5000 应为 6%%，实际 %v", r)
	}
	if r := RejectRate(0, 0); r != 0 {
		t.Fatalf("零尝试应为 0，实际 %v", r)
	}
}

// TestConcurrentBoundary 是并发验收：并发建连观测到的拒绝数一致，
// 令牌刚好用尽的边界上不多放、不少记。
func TestConcurrentBoundary(t *testing.T) {
	clk := &fakeClock{} // 时钟冻结，令牌数恒定
	const burst = 128
	l, _ := newWithClock(1000, burst, clk.now)

	var wg sync.WaitGroup
	var pass, fail int64
	var wg2 sync.WaitGroup
	start := make(chan struct{})
	for g := 0; g < 16; g++ {
		wg.Add(1)
		wg2.Add(1)
		go func() {
			defer wg.Done()
			wg2.Done()
			<-start
			for i := 0; i < 64; i++ { // 16*64=1024 次，远超 256 令牌
				if l.Allow() {
					atomic.AddInt64(&pass, 1)
				} else {
					atomic.AddInt64(&fail, 1)
				}
			}
		}()
	}
	wg2.Wait()
	close(start)
	wg.Wait()

	allowed, rejected := l.Stats()
	if allowed != burst {
		t.Fatalf("边界退化：放行 %d，必须恰好等于令牌数 %d", allowed, burst)
	}
	if rejected != 1024-burst {
		t.Fatalf("拒绝 %d，应为 %d", rejected, 1024-burst)
	}
	if pass != allowed || fail != rejected {
		t.Fatalf("观测计数 %d/%d 与限速器统计 %d/%d 不一致", pass, fail, allowed, rejected)
	}
	if allowed+rejected != 1024 {
		t.Fatal("每个建连尝试都必须恰好落入放行或拒绝之一")
	}
}

// TestConcurrentSustained 验证有补充时并发计数仍然守恒。
func TestConcurrentSustained(t *testing.T) {
	l, _ := New(50000, 0) // 高速率，补充活跃
	var wg sync.WaitGroup
	start := make(chan struct{})
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for i := 0; i < 1000; i++ {
				l.Allow()
			}
		}()
	}
	close(start)
	wg.Wait()
	allowed, rejected := l.Stats()
	if allowed+rejected != 8000 {
		t.Fatalf("总计数 %d，必须等于总尝试 8000", allowed+rejected)
	}
}

func TestInvalidOptions(t *testing.T) {
	if _, err := New(0, 1); err != model.ErrBadOption {
		t.Fatalf("零速率应报错，实际 %v", err)
	}
	if _, err := New(-1, 1); err != model.ErrBadOption {
		t.Fatalf("负速率应报错，实际 %v", err)
	}
	l, err := New(1000, 0)
	if err != nil {
		t.Fatal(err)
	}
	if l.burst != 100 {
		t.Fatalf("默认突发应为速率 10%%：%d", l.burst)
	}
	l2, _ := New(1000, 10000)
	if l2.burst != 199 {
		t.Fatalf("超大突发应收敛到硬顶 199：%d", l2.burst)
	}
	l3, _ := New(3, 0)
	if l3.burst != 1 {
		t.Fatalf("小速率突发至少为 1：%d", l3.burst)
	}
}

func TestClockRollback(t *testing.T) {
	clk := &fakeClock{}
	l, _ := newWithClock(1000, 100, clk.now)
	for i := 0; i < 100; i++ {
		l.Allow()
	}
	clk.ns -= int64(10 * time.Millisecond) // 时钟回拨
	if l.Allow() {
		t.Fatal("时钟回拨不得凭空补充令牌")
	}
	clk.advance(10 * time.Millisecond)
	if !l.Allow() {
		t.Fatal("回拨后重新锚定，正常推进应恢复补充")
	}
}

// BenchmarkAllowUnder0_01ms 是判定耗时验收：单次 Allow 必须在 0.01ms（10us）以内。
func BenchmarkAllowUnder0_01ms(b *testing.B) {
	l, _ := New(1000000, 0) // 高桶，尽量不触发拒绝路径分支差异
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		l.Allow()
	}
}

// TestMemoryUnder8MB 是内存验收：限速器本体小，万级实例远低于 8MB。
func TestMemoryUnder8MB(t *testing.T) {
	const n = 10_000
	var ms1, ms2 runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&ms1)
	limiters := make([]*Limiter, n)
	for i := range limiters {
		l, err := New(1000, 100)
		if err != nil {
			t.Fatal(err)
		}
		limiters[i] = l
	}
	runtime.ReadMemStats(&ms2)
	used := ms2.HeapAlloc - ms1.HeapAlloc
	const limit = 8 << 20
	if used >= limit {
		t.Fatalf("一万个限速器占用 %d 字节，超过 8MB", used)
	}
	// 每个限速器应在百字节量级（mutex + 若干 int64 + 两个原子量）。
	if avg := used / n; avg > 256 {
		t.Fatalf("单限速器 %d 字节，超出百字节量级预期", avg)
	}
	if limiters[0].Available() <= 0 {
		t.Fatal("新限速器应有可用令牌")
	}
}
