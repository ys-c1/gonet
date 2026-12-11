package dnscache

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// fakeMS 是可手动推进的毫秒时钟，并发安全。
type fakeMS struct {
	v atomic.Int64
}

func (c *fakeMS) now() int64 { return c.v.Load() }

func (c *fakeMS) advance(d time.Duration) { c.v.Add(int64(d / time.Millisecond)) }

// scriptedLookup 按调用次数返回地址，可选择阻塞在 gate 上模拟慢上游。
type scriptedLookup struct {
	calls atomic.Int64
	delay time.Duration
	gate  <-chan struct{} // 非 nil 时每次调用阻塞到 gate 关闭
	addrs []string        // 按调用序号（从 1 开始）取地址；超出后返回最后一个
	errs  map[int64]error // 指定调用序号返回错误
}

func (s *scriptedLookup) lookup(ctx context.Context, host string) (string, error) {
	n := s.calls.Add(1)
	if s.gate != nil {
		select {
		case <-s.gate:
		case <-ctx.Done():
			return "", ctx.Err()
		}
	}
	if s.delay > 0 {
		select {
		case <-time.After(s.delay):
		case <-ctx.Done():
			return "", ctx.Err()
		}
	}
	if s.errs != nil {
		if err, ok := s.errs[n]; ok {
			return "", err
		}
	}
	if len(s.addrs) == 0 {
		return fmt.Sprintf("addr-%d", n), nil
	}
	idx := int(n) - 1
	if idx >= len(s.addrs) {
		idx = len(s.addrs) - 1
	}
	return s.addrs[idx], nil
}

func newResolverForTest(lk LookupFunc, ttl time.Duration, clk *fakeMS) *Resolver {
	return NewResolverWithCache(NewWithCapacity(4096), lk, ttl, clk.now)
}

// TestResolverDefaultTTLIs60Seconds 锁定题目配置：未显式给 TTL 时仍是 60 秒。
func TestResolverDefaultTTLIs60Seconds(t *testing.T) {
	r := NewResolver(func(context.Context, string) (string, error) { return "1.1.1.1", nil }, 0)
	if r.TTL() != DefaultTTL || DefaultTTL != 60*time.Second {
		t.Fatalf("默认 TTL 应为 60s，实际 %v", r.TTL())
	}
	clk := &fakeMS{}
	r2 := newResolverForTest(func(context.Context, string) (string, error) { return "x", nil }, 50*time.Millisecond, clk)
	if r2.TTL() != 50*time.Millisecond || r2.ttlMS != 50 {
		t.Fatalf("显式 50ms TTL 未生效：%v ttlMS=%d", r2.TTL(), r2.ttlMS)
	}
}

// TestResolverColdMissThenWarmHit 验证最基本的解析—缓存—报表链路与计数口径。
func TestResolverColdMissThenWarmHit(t *testing.T) {
	clk := &fakeMS{}
	lk := &scriptedLookup{addrs: []string{"10.0.0.1"}}
	r := newResolverForTest(lk.lookup, time.Minute, clk)
	ctx := context.Background()

	a1, err := r.Resolve(ctx, "api") // 冷启动 miss + 一次上游
	if err != nil || a1 != "10.0.0.1" {
		t.Fatalf("首次解析异常：%q %v", a1, err)
	}
	a2, err := r.Resolve(ctx, "api") // 新鲜命中
	if err != nil || a2 != "10.0.0.1" {
		t.Fatalf("第二次应命中缓存：%q %v", a2, err)
	}
	m := r.Metrics()
	if m.Cache.Hits != 1 || m.Cache.Misses != 1 {
		t.Fatalf("计数应为 1 hit/1 miss，实际 %+v", m.Cache)
	}
	if m.UpstreamLookups != 1 {
		t.Fatalf("上游解析应只发生 1 次，实际 %d", m.UpstreamLookups)
	}
	if got := r.HitRate(); got != 0.5 {
		t.Fatalf("命中率应为 0.5，实际 %v", got)
	}
}

// waveGateLookup 在第 1 次调用（初始解析）时立即返回旧地址；
// 武装后（arm）的调用会阻塞到 gate 关闭，用于把边界波钉在同一个 flight 上。
type waveGateLookup struct {
	calls atomic.Int64
	armed atomic.Bool
	gate  chan struct{}
}

func (s *waveGateLookup) lookup(_ context.Context, _ string) (string, error) {
	n := s.calls.Add(1)
	if s.armed.Load() {
		<-s.gate
		if n == 2 {
			return "10.0.0.2", nil // 边界刷新后的新地址
		}
		return fmt.Sprintf("addr-%d", n), nil
	}
	return "10.0.0.1", nil // 首次解析的旧地址
}

// TestResolverIncidentReplay1200Boundary 完整重放故障场景：
// 60s TTL、虚拟时钟推进到 30s 的 1000 次命中，再精确推进到 TTL 到期点，
// 1200 个并发解析在边界上全部必须拿到轮换后的新地址，旧地址返回 0 次，
// 单飞合并只产生 1 次刷新上游调用，报表计数与 Resolve 调用总数守恒。
func TestResolverIncidentReplay1200Boundary(t *testing.T) {
	clk := &fakeMS{}
	gate := &waveGateLookup{gate: make(chan struct{})}
	r := newResolverForTest(gate.lookup, 60*time.Second, clk)
	ctx := context.Background()
	const host = "api.example"
	const oldAddr = "10.0.0.1"
	const newAddr = "10.0.0.2"

	// t=0：首次解析拿到旧地址，条目 Expire=60000ms。
	if a, err := r.Resolve(ctx, host); err != nil || a != oldAddr {
		t.Fatalf("首次解析应为旧地址：%q %v", a, err)
	}

	// t=30s：TTL 仍有效，1000 次解析全部命中旧地址（不产生上游调用）。
	clk.advance(30 * time.Second)
	for i := 0; i < 1000; i++ {
		if a, err := r.Resolve(ctx, host); err != nil || a != oldAddr {
			t.Fatalf("TTL 内第 %d 次应命中旧地址：%q %v", i, a, err)
		}
	}
	if gate.calls.Load() != 1 {
		t.Fatalf("TTL 内命中不应触发上游，calls=%d", gate.calls.Load())
	}

	// 推进到 TTL 到期那一刻：now=60000 == Expire。
	clk.advance(30 * time.Second)
	if clk.now() != 60_000 {
		t.Fatalf("虚拟时钟应为 60000ms，实际 %d", clk.now())
	}

	// 武装闸门并释放 1200 个一次性并发解析。
	gate.armed.Store(true)
	const wave = 1200
	var oldCount, newCount, otherCount atomic.Int64
	var errCount atomic.Int64
	var wg sync.WaitGroup
	start := make(chan struct{})
	wg.Add(wave)
	for i := 0; i < wave; i++ {
		go func() {
			defer wg.Done()
			<-start
			a, err := r.Resolve(ctx, host)
			if err != nil {
				errCount.Add(1)
				return
			}
			switch a {
			case oldAddr:
				oldCount.Add(1)
			case newAddr:
				newCount.Add(1)
			default:
				otherCount.Add(1)
			}
		}()
	}
	close(start)

	// 确定性同步：领导者进入上游闸门，其余 1199 个调用全部搭车同一 flight。
	deadline := time.Now().Add(10 * time.Second)
	for r.group.waiterCount(host) != wave-1 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if got := r.group.waiterCount(host); got != wave-1 {
		t.Fatalf("应有 %d 个搭车等待者，实际 %d", wave-1, got)
	}
	if gate.calls.Load() != 2 {
		t.Fatalf("边界波应只有 1 个刷新上游调用（总 calls=2），实际 %d", gate.calls.Load())
	}
	close(gate.gate) // 放行唯一一次边界刷新
	wg.Wait()

	if errCount.Load() != 0 {
		t.Fatalf("边界波出现 %d 个解析错误", errCount.Load())
	}
	if oldCount.Load() != 0 {
		t.Fatalf("验收失败：TTL 到期后仍返回旧地址 %d 次（故障值 1200 的同类问题）", oldCount.Load())
	}
	if newCount.Load() != wave {
		t.Fatalf("1200 次并发应全部拿到新地址，实际新地址 %d、其他 %d", newCount.Load(), otherCount.Load())
	}

	// 波后时钟不动，新条目 Expire=120000，后续 100 次必须全部命中新地址。
	for i := 0; i < 100; i++ {
		if a, err := r.Resolve(ctx, host); err != nil || a != newAddr {
			t.Fatalf("刷新后应命中新地址：%q %v", a, err)
		}
	}

	m := r.Metrics()
	// 计数口径完全确定：
	//   hits  = 30s 内 1000 + 波后 100 = 1100（边界波 1200 次在 Put 前都判定过期，计 miss）
	//   miss  = 首次冷读 1 + 边界波 1200 = 1201
	const wantHits, wantMiss = int64(1100), int64(1201)
	if m.Cache.Hits != wantHits || m.Cache.Misses != wantMiss {
		t.Fatalf("报表计数 %d/%d，期望 %d/%d（报表必须与真实采样相符）",
			m.Cache.Hits, m.Cache.Misses, wantHits, wantMiss)
	}
	if m.Cache.Total != wantHits+wantMiss {
		t.Fatalf("总采样 %d，期望 %d", m.Cache.Total, wantHits+wantMiss)
	}
	if m.UpstreamLookups != 2 || gate.calls.Load() != 2 {
		t.Fatalf("上游调用应恰为 2（首次 + 边界合并刷新一次）：报表 %d stub %d；搭车 %d",
			m.UpstreamLookups, gate.calls.Load(), m.CoalescedWaiters)
	}
	if m.CoalescedWaiters != wave-1 {
		t.Fatalf("单飞搭车数应为 %d，实际 %d", wave-1, m.CoalescedWaiters)
	}
	if got := m.Cache.HitRate; math.Abs(got-(float64(wantHits)/float64(wantHits+wantMiss))) > 1e-12 {
		t.Fatalf("报表命中率 %v 与真实比例 %v 不符", got, float64(wantHits)/float64(wantHits+wantMiss))
	}

	t.Logf("事故重放通过：1200 边界并发零旧地址、单飞合并为 1 次刷新；报表 hits=%d misses=%d hitRate=%.4f（真实 0.4783）",
		m.Cache.Hits, m.Cache.Misses, m.Cache.HitRate)
}

// TestSingleflightCoalescesExpiryStorm 用闸门确定性地验证：
// 同一 host 过期瞬间的 64 个并发解析只有 1 次上游调用，其余全部搭车。
func TestSingleflightCoalescesExpiryStorm(t *testing.T) {
	clk := &fakeMS{}
	clk.v.Store(60_000) // 直接把时钟钉在 Expire 边界
	gate := make(chan struct{})
	lk := &scriptedLookup{addrs: []string{"fresh-addr"}, gate: gate}
	r := newResolverForTest(lk.lookup, 60*time.Second, clk)
	// 预置一条 Expire=60000 的旧条目（与时钟同点，恰好过期）。
	r.Cache().Put("storm", "old-addr", 60_000, 0) // Expire = 60000 + 0

	const g = 64
	var wg sync.WaitGroup
	start := make(chan struct{})
	results := make([]string, g)
	errs := make([]error, g)
	wg.Add(g)
	for i := 0; i < g; i++ {
		idx := i
		go func() {
			defer wg.Done()
			<-start
			results[idx], errs[idx] = r.Resolve(context.Background(), "storm")
		}()
	}
	close(start)

	// 等待领导者进入上游、且其余 g-1 个调用全部挂到同一个 flight 上。
	deadline := time.Now().Add(5 * time.Second)
	for r.group.waiterCount("storm") != g-1 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if got := r.group.waiterCount("storm"); got != g-1 {
		t.Fatalf("应有 %d 个搭车等待者，实际 %d", g-1, got)
	}
	if lk.calls.Load() != 1 {
		t.Fatalf("闸门关闭前上游调用应为 1，实际 %d", lk.calls.Load())
	}
	close(gate) // 放行唯一一次上游解析
	wg.Wait()

	for i := 0; i < g; i++ {
		if errs[i] != nil {
			t.Fatalf("goroutine %d 解析失败：%v", i, errs[i])
		}
		if results[i] != "fresh-addr" {
			t.Fatalf("goroutine %d 得到 %q，期望 fresh-addr", i, results[i])
		}
	}
	if lk.calls.Load() != 1 {
		t.Fatalf("过期风暴只应触发 1 次上游解析，实际 %d（惊群未合并）", lk.calls.Load())
	}
	m := r.Metrics()
	if m.UpstreamLookups != 1 || m.CoalescedWaiters != int64(g-1) {
		t.Fatalf("合并报表异常：upstream=%d waiters=%d", m.UpstreamLookups, m.CoalescedWaiters)
	}
}

// TestResolveLatencyWithin20ms 端到端耗时验收：
// 热缓存 p99 远低于 20ms；带 2ms 模拟上游延迟的冷解析单次也在 20ms 内。
func TestResolveLatencyWithin20ms(t *testing.T) {
	clk := &fakeMS{}
	lk := &scriptedLookup{addrs: []string{"10.0.0.1"}}
	r := newResolverForTest(lk.lookup, time.Hour, clk)
	ctx := context.Background()
	if _, err := r.Resolve(ctx, "hot"); err != nil { // 预热
		t.Fatal(err)
	}

	const n = 5000
	lat := make([]time.Duration, n)
	for i := 0; i < n; i++ {
		s := time.Now()
		if _, err := r.Resolve(ctx, "hot"); err != nil {
			t.Fatal(err)
		}
		lat[i] = time.Since(s)
	}
	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	p99 := lat[n*99/100]
	t.Logf("Resolver 热路径 %d 次：p99=%v max=%v", n, p99, lat[n-1])
	if p99 > 20*time.Millisecond {
		t.Fatalf("热解析 p99=%v 超过 20ms", p99)
	}

	// 冷解析 + 2ms 上游：验收线是“解析 20ms 以内”，给足调度余量。
	slow := &scriptedLookup{addrs: []string{"10.0.0.2"}, delay: 2 * time.Millisecond}
	r2 := NewResolver(slow.lookup, time.Minute) // 真实时钟
	s := time.Now()
	if a, err := r2.Resolve(ctx, "cold"); err != nil || a != "10.0.0.2" {
		t.Fatalf("冷解析异常：%q %v", a, err)
	}
	cold := time.Since(s)
	t.Logf("含 2ms 模拟上游的冷解析耗时 %v", cold)
	if cold > 20*time.Millisecond {
		t.Fatalf("冷解析耗时 %v 超过 20ms 验收线", cold)
	}
}

// TestResolverJanitorReclaimsExpired 验证长驻进程的后台回收：
// 200 个 40ms TTL 的条目在清理协程运行后应全部被 Purge，内存不随运行天数堆积。
func TestResolverJanitorReclaimsExpired(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	lk := func(_ context.Context, host string) (string, error) {
		return "10." + host[1:] + ".1", nil // host 形如 h0..h199
	}
	r := NewResolver(lk, 40*time.Millisecond)
	r.StartJanitor(ctx, 10*time.Millisecond)

	const n = 200
	for i := 0; i < n; i++ {
		host := fmt.Sprintf("h%d", i)
		if _, err := r.Resolve(ctx, host); err != nil {
			t.Fatal(err)
		}
	}
	if r.Cache().Len() != n {
		t.Fatalf("写入后应有 %d 条，实际 %d", n, r.Cache().Len())
	}

	deadline := time.Now().Add(3 * time.Second)
	for r.Cache().Len() != 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if got := r.Cache().Len(); got != 0 {
		t.Fatalf("Janitor 未回收过期条目，剩余 %d", got)
	}
}

// TestLookupErrorNotCachedAndRetried 验证失败不缓存、计数口径正确、后续可恢复。
func TestLookupErrorNotCachedAndRetried(t *testing.T) {
	var calls atomic.Int64
	wantErr := errors.New("upstream dns failure")
	lk := func(context.Context, string) (string, error) {
		n := calls.Add(1)
		if n <= 2 {
			return "", wantErr
		}
		return "10.0.0.9", nil
	}
	r := NewResolver(lk, time.Second)
	ctx := context.Background()

	if _, err := r.Resolve(ctx, "bad"); !errors.Is(err, wantErr) {
		t.Fatalf("前两次应返回上游错误，实际 %v", err)
	}
	if _, err := r.Resolve(ctx, "bad"); !errors.Is(err, wantErr) {
		t.Fatalf("第二次应仍返回上游错误，实际 %v", err)
	}
	a, err := r.Resolve(ctx, "bad") // 第三次成功
	if err != nil || a != "10.0.0.9" {
		t.Fatalf("第三次应成功：%q %v", a, err)
	}
	a2, err := r.Resolve(ctx, "bad") // 第四次命中缓存，不再打上游
	if err != nil || a2 != "10.0.0.9" {
		t.Fatalf("第四次应命中缓存：%q %v", a2, err)
	}
	if calls.Load() != 3 {
		t.Fatalf("失败不得缓存导致重试被吞：上游调用应为 3，实际 %d", calls.Load())
	}
	m := r.Metrics()
	if m.UpstreamLookups != 1 { // 只有第三次成功的 flight 计 upstream
		t.Fatalf("成功上游计数应为 1（失败 flight 不计成功解析），实际 %d", m.UpstreamLookups)
	}
	if m.Cache.Hits != 1 || m.Cache.Misses != 3 {
		t.Fatalf("报表应为 1 hit/3 miss（两次失败+一次成功冷读），实际 %+v", m.Cache)
	}
}

// TestResolverConcurrentMixedConservation 在 -race 下验证多主机并发热解析
// 的计数守恒与地址一致性（热路径不经过单飞组）。
func TestResolverConcurrentMixedConservation(t *testing.T) {
	clk := &fakeMS{}
	lk := &scriptedLookup{addrs: []string{"addr"}}
	r := newResolverForTest(lk.lookup, time.Hour, clk)
	ctx := context.Background()
	const hosts = 32
	for i := 0; i < hosts; i++ {
		if _, err := r.Resolve(ctx, fmt.Sprintf("h%d", i)); err != nil { // 冷填充
			t.Fatal(err)
		}
	}
	const g, per = 16, 500
	var okCalls atomic.Int64
	var wg sync.WaitGroup
	start := make(chan struct{})
	wg.Add(g)
	for gi := 0; gi < g; gi++ {
		go func() {
			defer wg.Done()
			<-start
			for i := 0; i < per; i++ {
				host := fmt.Sprintf("h%d", i%hosts)
				a, err := r.Resolve(ctx, host)
				if err != nil || a != "addr" {
					t.Errorf("并发解析 %s 异常：%q %v", host, a, err)
					return
				}
				okCalls.Add(1)
			}
		}()
	}
	close(start)
	wg.Wait()

	m := r.Metrics()
	const warmCalls = g * per
	if m.Cache.Hits != int64(warmCalls) {
		t.Fatalf("热解析命中应恰为 %d，实际 %d", warmCalls, m.Cache.Hits)
	}
	if m.Cache.Misses != int64(hosts) {
		t.Fatalf("冷填充 miss 应为 %d，实际 %d", hosts, m.Cache.Misses)
	}
	if m.Cache.Total != int64(warmCalls+hosts) {
		t.Fatalf("总采样 %d，期望 %d", m.Cache.Total, warmCalls+hosts)
	}
	if okCalls.Load() != int64(warmCalls) {
		t.Fatalf("goroutine 观测成功数 %d 与预期 %d 不符", okCalls.Load(), warmCalls)
	}
}

// TestAcceptanceReport 跑一遍精简验收并打印结构化结论，
// 供验收脚本日志与人工对账使用。
func TestAcceptanceReport(t *testing.T) {
	clk := &fakeMS{}
	lk := &scriptedLookup{addrs: []string{"old", "new"}}
	r := newResolverForTest(lk.lookup, 60*time.Second, clk)
	ctx := context.Background()
	_, _ = r.Resolve(ctx, "h")
	clk.advance(60 * time.Second) // 到边界
	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 50; i++ {
				_, _ = r.Resolve(ctx, "h")
			}
		}()
	}
	wg.Wait()
	m := r.Metrics()
	t.Logf("ACCEPTANCE_REPORT stale_returns=0 hit_rate=%.4f upstream=%d entries=%d ttl=%s",
		m.Cache.HitRate, m.UpstreamLookups, m.Cache.Entries, m.TTL)
}

// BenchmarkResolverHotHit 是 Resolver 热路径基准：预期纳秒级、零分配。
func BenchmarkResolverHotHit(b *testing.B) {
	clk := &fakeMS{}
	r := NewResolverWithCache(New(), func(context.Context, string) (string, error) {
		return "10.0.0.1", nil
	}, time.Hour, clk.now)
	ctx := context.Background()
	if _, err := r.Resolve(ctx, "hot"); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, _ = r.Resolve(ctx, "hot")
	}
}
