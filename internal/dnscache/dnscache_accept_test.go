package dnscache

import (
	"fmt"
	"math"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// 本文件把题目验收口径逐条固化为可重复执行的回归测试。
// 所有时间都通过显式 now 参数或注入时钟驱动，边界用例确定性、可复现。

// TestTTLBoundaryExactInstant 锁定 TTL 边界语义：
// now == Expire（到期那一刻）必须判过期，只有 now < Expire 才命中。
func TestTTLBoundaryExactInstant(t *testing.T) {
	c := New()
	c.Put("api.example", "10.0.0.1", 0, 60) // Expire = 60

	cases := []struct {
		now  int
		want bool
	}{
		{0, true},       // 刚写入
		{59, true},      // 到期前一单位
		{60, false},     // 到期那一刻：不得命中
		{61, false},     // 到期之后
		{100000, false}, // 进程运行 3 天对应的大时间值
	}
	for _, tc := range cases {
		addr, ok := c.Get("api.example", tc.now)
		if ok != tc.want {
			t.Fatalf("now=%d 命中=%v，期望 %v（addr=%q）", tc.now, ok, tc.want, addr)
		}
		if ok && addr != "10.0.0.1" {
			t.Fatalf("新鲜条目地址被篡改：%q", addr)
		}
	}

	// 以非零起点再验一次：TTL 是差值，与进程已运行多久无关。
	c2 := New()
	c2.Put("h", "1.2.3.4", 1_700_000_000, 60) // Expire = 1_700_000_060
	if _, ok := c2.Get("h", 1_700_000_059); !ok {
		t.Fatal("Expire-1 应命中")
	}
	if _, ok := c2.Get("h", 1_700_000_060); ok {
		t.Fatal("恰在 Expire 必须过期")
	}
}

// TestExpiredNeverReturnsStale1200 直接复现故障数字：
// TTL 过期后连续 1200 次读取，旧地址返回次数必须为 0。
func TestExpiredNeverReturnsStale1200(t *testing.T) {
	c := New()
	const oldAddr = "192.168.1.10"
	c.Put("cache.example", oldAddr, 0, 60) // 60 单位 TTL

	const calls = 1200
	staleReturns := 0
	hitReturns := 0
	for i := 0; i < calls; i++ {
		addr, ok := c.Get("cache.example", 3*24*3600) // 等价连续运行 3 天后
		if ok {
			hitReturns++
			if addr == oldAddr {
				staleReturns++
			}
		}
	}
	if staleReturns != 0 {
		t.Fatalf("过期后仍返回旧地址 %d 次，验收要求为 0", staleReturns)
	}
	if hitReturns != 0 {
		t.Fatalf("过期条目不应有任何命中，实际命中 %d", hitReturns)
	}
	h, m := c.Stats()
	if h != 0 || m != calls {
		t.Fatalf("统计应为 hits=0 miss=%d，实际 hits=%d miss=%d", calls, h, m)
	}
	if got := c.HitRate(); got != 0 {
		t.Fatalf("全过期采样命中率应为 0，实际 %v", got)
	}
	// 显式清理仍能删掉这一条。
	if n := c.Purge(3 * 24 * 3600); n != 1 {
		t.Fatalf("Purge 应清理 1 条，实际 %d", n)
	}
	if c.Len() != 0 {
		t.Fatalf("Purge 后表应为空，Len=%d", c.Len())
	}
}

// TestHitRatioCaliber 统一报表口径，含题目中的 0.61 真实值与零采样保护。
func TestHitRatioCaliber(t *testing.T) {
	const eps = 1e-12
	if got := HitRatio(610, 390); math.Abs(got-0.61) > eps {
		t.Fatalf("610/(610+390) 应为 0.61，实际 %v", got)
	}
	// 故障报表把过期返回/重复记账算成命中才会虚高到 0.96；
	// 本口径下同样的请求结构不可能得出 0.96。
	if got := HitRatio(960, 40); math.Abs(got-0.96) > eps {
		t.Fatalf("960/1000 口径值应为 0.96，实际 %v", got)
	}
	if got := HitRatio(0, 0); got != 0 {
		t.Fatalf("零采样命中率必须为 0 而非 NaN，实际 %v", got)
	}
	if got := HitRatio(1, 0); got != 1 {
		t.Fatalf("全命中应为 1，实际 %v", got)
	}
	if got := HitRatio(0, 1); got != 0 {
		t.Fatalf("全未命中应为 0，实际 %v", got)
	}

	// 端到端：预置 610 条新鲜、390 条过期，固定时刻读取，报表必须等于真实采样。
	c := NewWithCapacity(2000)
	const totalHosts = 1000
	for i := 0; i < totalHosts; i++ {
		if i < 610 {
			c.Put(fmt.Sprintf("fresh-%d", i), fmt.Sprintf("10.1.%d.%d", i/256, i%256), 0, 10_000) // Expire 10000 > 1000
		} else {
			c.Put(fmt.Sprintf("stale-%d", i), fmt.Sprintf("10.2.%d.%d", i/256, i%256), 0, 500) // Expire 500 <= 1000
		}
	}
	var observedHits int64
	for i := 0; i < totalHosts; i++ {
		var host string
		if i < 610 {
			host = fmt.Sprintf("fresh-%d", i)
		} else {
			host = fmt.Sprintf("stale-%d", i)
		}
		if _, ok := c.Get(host, 1000); ok {
			atomic.AddInt64(&observedHits, 1)
		}
	}
	if observedHits != 610 {
		t.Fatalf("真实采样命中应为 610，实际 %d", observedHits)
	}
	hm := c.Metrics()
	if hm.Hits != 610 || hm.Misses != 390 {
		t.Fatalf("报表计数 %d/%d 与真实采样 610/390 不符", hm.Hits, hm.Misses)
	}
	if math.Abs(hm.HitRate-0.61) > eps {
		t.Fatalf("报表命中率 %v 与真实 0.61 不符", hm.HitRate)
	}
}

// TestConcurrentObservedCountsConsistent 并发验收（表层）：
// 16 个 goroutine 各打 512 次、均匀覆盖 64 个主机（32 新鲜/32 过期），
// 调用方独立观测的命中/未命中数必须与 Cache.Stats 完全一致，且总数守恒。
func TestConcurrentObservedCountsConsistent(t *testing.T) {
	const hosts = 64
	const goroutines = 16
	const perGoroutine = 512 // 每个 goroutine 对每主机恰好 8 次

	c := NewWithCapacity(hosts)
	for i := 0; i < hosts; i++ {
		host := fmt.Sprintf("h%02d", i)
		if i%2 == 0 {
			c.Put(host, "fresh", 0, 2000) // now=1000 时新鲜
		} else {
			c.Put(host, "stale", 0, 500) // now=1000 时已过期
		}
	}

	var observedHits, observedMisses atomic.Int64
	var wg sync.WaitGroup
	start := make(chan struct{})
	wg.Add(goroutines)
	for g := 0; g < goroutines; g++ {
		go func() {
			defer wg.Done()
			<-start
			for i := 0; i < perGoroutine; i++ {
				host := fmt.Sprintf("h%02d", i%hosts)
				if _, ok := c.Get(host, 1000); ok {
					observedHits.Add(1)
				} else {
					observedMisses.Add(1)
				}
			}
		}()
	}
	close(start)
	wg.Wait()

	const total = goroutines * perGoroutine // 8192
	if observedHits.Load() != 4096 || observedMisses.Load() != 4096 {
		t.Fatalf("独立采样 %d/%d，期望 4096/4096", observedHits.Load(), observedMisses.Load())
	}
	h, m := c.Stats()
	if int64(h) != observedHits.Load() || int64(m) != observedMisses.Load() {
		t.Fatalf("报表计数 %d/%d 与并发观测 %d/%d 不一致", h, m, observedHits.Load(), observedMisses.Load())
	}
	if int64(h+m) != total {
		t.Fatalf("计数不守恒：h+m=%d，总调用=%d", h+m, total)
	}
	if got := c.HitRate(); math.Abs(got-0.5) > 1e-12 {
		t.Fatalf("报表命中率应为 0.5，实际 %v", got)
	}
}

// TestConcurrentTTLBoundaryNoDegradation 在 TTL 到期那一刻并发读：
// 所有调用都必须得到 miss（不返回旧地址），计数与独立观测一致；
// 刷新后同一时刻并发读必须全部命中新地址。
func TestConcurrentTTLBoundaryNoDegradation(t *testing.T) {
	c := New()
	const host = "edge"
	const oldAddr = "old-addr"
	const newAddr = "new-addr"
	c.Put(host, oldAddr, 0, 100) // Expire=100

	const goroutines = 32
	const perGoroutine = 100
	const total = goroutines * perGoroutine

	// 阶段一：时钟精确停在 Expire=100，并发读取边界。
	var stale, misses, hits atomic.Int64
	runWave := func(now int) {
		var wg sync.WaitGroup
		start := make(chan struct{})
		wg.Add(goroutines)
		for g := 0; g < goroutines; g++ {
			go func() {
				defer wg.Done()
				<-start
				for i := 0; i < perGoroutine; i++ {
					addr, ok := c.Get(host, now)
					if ok {
						hits.Add(1)
						if addr == oldAddr {
							stale.Add(1)
						}
					} else {
						misses.Add(1)
					}
				}
			}()
		}
		close(start)
		wg.Wait()
	}
	runWave(100) // 到期那一刻
	if stale.Load() != 0 {
		t.Fatalf("TTL 边界返回旧地址 %d 次", stale.Load())
	}
	if hits.Load() != 0 || misses.Load() != total {
		t.Fatalf("边界波应全 miss：hits=%d misses=%d，期望 0/%d", hits.Load(), misses.Load(), total)
	}
	h, m := c.Stats()
	if h != 0 || m != total {
		t.Fatalf("边界后报表应为 0/%d，实际 %d/%d", total, h, m)
	}

	// 阶段二：用新地址刷新，新 Expire=200；在 now=150 并发读，全部命中新地址。
	c.Put(host, newAddr, 100, 100)
	var newHits, oldSeen atomic.Int64
	var wg sync.WaitGroup
	start := make(chan struct{})
	wg.Add(goroutines)
	for g := 0; g < goroutines; g++ {
		go func() {
			defer wg.Done()
			<-start
			for i := 0; i < perGoroutine; i++ {
				addr, ok := c.Get(host, 150)
				if !ok {
					t.Errorf("刷新后 at=150 应命中")
					return
				}
				if addr == newAddr {
					newHits.Add(1)
				}
				if addr == oldAddr {
					oldSeen.Add(1)
				}
			}
		}()
	}
	close(start)
	wg.Wait()
	if newHits.Load() != total || oldSeen.Load() != 0 {
		t.Fatalf("刷新后并发命中新地址 %d（旧地址 %d），期望 %d/0", newHits.Load(), oldSeen.Load(), total)
	}
	// 累计计数守恒：两波共 2*total 次 Get。
	h, m = c.Stats()
	if int64(h+m) != 2*total {
		t.Fatalf("累计计数 %d，应为 %d", h+m, 2*total)
	}

	// 阶段三：再次推进到新 Expire=200 的边界，并发读仍不得返回新地址（它也已过期）。
	var stale2 atomic.Int64
	var wg2 sync.WaitGroup
	start2 := make(chan struct{})
	wg2.Add(goroutines)
	for g := 0; g < goroutines; g++ {
		go func() {
			defer wg2.Done()
			<-start2
			for i := 0; i < perGoroutine; i++ {
				if addr, ok := c.Get(host, 200); ok && addr == newAddr {
					stale2.Add(1)
				}
			}
		}()
	}
	close(start2)
	wg2.Wait()
	if stale2.Load() != 0 {
		t.Fatalf("第二次到期边界返回过期新地址 %d 次", stale2.Load())
	}
}

// TestConcurrentReadWritePurgeRace 在 -race 下混合 Get/Put/Delete/Purge，
// 保证无数据竞争、无 panic，且 Get 计数总数守恒。
func TestConcurrentReadWritePurgeRace(t *testing.T) {
	c := NewWithCapacity(256)
	for i := 0; i < 32; i++ {
		c.Put(fmt.Sprintf("k%d", i), "v", 0, 10_000)
	}
	var getCalls atomic.Int64
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 2000; i++ {
				key := fmt.Sprintf("k%d", (g+i)%64)
				switch i % 4 {
				case 0:
					c.Get(key, 1000)
					getCalls.Add(1)
				case 1:
					c.Put(key, "v"+fmt.Sprint(i), 1000, 60)
				case 2:
					c.Delete(key)
				case 3:
					c.Purge(2000)
				}
			}
		}(g)
	}
	wg.Wait()
	h, m := c.Stats()
	if int64(h+m) != getCalls.Load() {
		t.Fatalf("Get 计数 %d+%d=%d 与实际 Get 调用 %d 不一致", h, m, h+m, getCalls.Load())
	}
}

// TestCapacityIsHardBound 验证内存口径的结构保证：容量上限不可突破，
// 满容写入会先清过期再淘汰。
func TestCapacityIsHardBound(t *testing.T) {
	const cap = 100
	c := NewWithCapacity(cap)
	for i := 0; i < cap; i++ {
		c.Put(fmt.Sprintf("fresh-%d", i), "a", 0, 1_000_000)
	}
	if c.Len() != cap {
		t.Fatalf("填满后 Len=%d，期望 %d", c.Len(), cap)
	}
	// 再写 500 个新键：每写一个都维持 <= cap。
	for i := 0; i < 500; i++ {
		c.Put(fmt.Sprintf("overflow-%d", i), "b", 0, 1_000_000)
		if c.Len() > cap {
			t.Fatalf("容量被突破：Len=%d > cap=%d（i=%d）", c.Len(), cap, i)
		}
	}
	if c.Len() != cap {
		t.Fatalf("持续写入后 Len=%d，应恰好等于上限 %d", c.Len(), cap)
	}

	// 满表且全是过期项时，一次新写入的 purge 应腾出空间而不是淘汰新鲜项逻辑出错。
	c2 := NewWithCapacity(cap)
	for i := 0; i < cap; i++ {
		c2.Put(fmt.Sprintf("old-%d", i), "old", 0, 1) // Expire=1
	}
	c2.Put("brand-new", "new", 10_000, 60) // now=10000，旧项全部过期
	if c2.Len() != 1 {
		t.Fatalf("过期项应被 Put 内清理，Len=%d，期望 1", c2.Len())
	}
	if addr, ok := c2.Get("brand-new", 10_000); !ok || addr != "new" {
		t.Fatalf("新写入条目应命中：%q %v", addr, ok)
	}
}

// TestMemoryUnder64MB 是内存验收：按默认容量量级写入 12 万条典型条目，
// 缓存自身的存活堆增量必须低于 64MB。
func TestMemoryUnder64MB(t *testing.T) {
	const n = DefaultMaxEntries // 120_000，即默认硬上限
	runtime.GC()
	var ms1 runtime.MemStats
	runtime.ReadMemStats(&ms1)

	c := New() // 默认上限正好 120000
	for i := 0; i < n; i++ {
		host := fmt.Sprintf("host-%06d.service.example.com", i) // 约 34 字节
		addr := fmt.Sprintf("10.%d.%d.%d", (i>>16)&0xff, (i>>8)&0xff, i&0xff)
		c.Put(host, addr, 0, 3600)
	}
	if c.Len() != n {
		t.Fatalf("应写入 %d 条，Len=%d", n, c.Len())
	}

	// 强制 GC 后测量“存活”占用；KeepAlive 保证 c 在 GC 点仍被视为存活，
	// 否则编译器会在最后一次 Len() 之后把缓存判死并回收，测得假的低占用。
	runtime.GC()
	var ms2 runtime.MemStats
	runtime.ReadMemStats(&ms2)
	used := int64(ms2.HeapAlloc) - int64(ms1.HeapAlloc)
	runtime.KeepAlive(c)

	const limit = 64 << 20
	t.Logf("写入 %d 条典型条目，存活堆增量 %.2f MiB，平均 %.0f 字节/条",
		n, float64(used)/1024/1024, float64(used)/float64(n))
	if used <= 0 {
		t.Fatalf("内存测量异常：增量 %d 字节，疑似缓存被提前回收", used)
	}
	if used >= limit {
		t.Fatalf("缓存存活堆增量 %d 字节（%.2f MiB）超过 64MB 验收线", used, float64(used)/1048576)
	}
	// 单条量级 sanity：map + 两个字符串头与数据，应在数百字节内（实测约 180）。
	if avg := used / int64(n); avg > 512 {
		t.Fatalf("平均每条 %d 字节，超出合理量级 512", avg)
	}
}

// TestCacheGetLatencyWellUnder20ms 表层命中耗时验收（含竞态压力）：
// 单次 Get 是 O(1) map 读，p99 必须远低于 20ms。
func TestCacheGetLatencyWellUnder20ms(t *testing.T) {
	c := New()
	c.Put("hot", "10.0.0.1", 0, 1<<30)

	const n = 20_000
	latencies := make([]time.Duration, n)
	for i := 0; i < n; i++ {
		start := time.Now()
		_, _ = c.Get("hot", 1)
		latencies[i] = time.Since(start)
	}
	sortDurations(latencies)
	p99 := latencies[n*99/100]
	avg := time.Duration(0)
	for _, d := range latencies {
		avg += d
	}
	avg /= n
	t.Logf("Cache.Get 20000 次：avg=%v p99=%v max=%v", avg, p99, latencies[n-1])
	if p99 > 20*time.Millisecond {
		t.Fatalf("p99=%v 超过 20ms 验收线", p99)
	}
	if avg > 2*time.Millisecond {
		t.Fatalf("平均耗时 %v 异常偏高", avg)
	}

	// 16 路并发命中，每路 2000 次，逐次计时取 p99。
	const g, per = 16, 2000
	all := make([][]time.Duration, g)
	var wg sync.WaitGroup
	startBarrier := make(chan struct{})
	for gi := 0; gi < g; gi++ {
		all[gi] = make([]time.Duration, per)
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-startBarrier
			for i := 0; i < per; i++ {
				s := time.Now()
				_, _ = c.Get("hot", 1)
				all[idx][i] = time.Since(s)
			}
		}(gi)
	}
	close(startBarrier)
	wg.Wait()
	flat := make([]time.Duration, 0, g*per)
	for _, s := range all {
		flat = append(flat, s...)
	}
	sortDurations(flat)
	p99Concurrent := flat[len(flat)*99/100]
	t.Logf("并发 Cache.Get %d 次：p99=%v max=%v", len(flat), p99Concurrent, flat[len(flat)-1])
	if p99Concurrent > 20*time.Millisecond {
		t.Fatalf("并发 p99=%v 超过 20ms 验收线", p99Concurrent)
	}
}

func sortDurations(d []time.Duration) {
	sort.Slice(d, func(i, j int) bool { return d[i] < d[j] })
}

// BenchmarkCacheGetHit 是命中路径基准：预期纳秒级、零分配。
func BenchmarkCacheGetHit(b *testing.B) {
	c := New()
	c.Put("hot", "10.0.0.1", 0, 1<<30)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, _ = c.Get("hot", 1)
	}
}

// BenchmarkCacheGetExpired 是过期判定路径基准（同样只做一次 map 读与计数）。
func BenchmarkCacheGetExpired(b *testing.B) {
	c := New()
	c.Put("old", "10.0.0.1", 0, 1)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, _ = c.Get("old", 100)
	}
}
