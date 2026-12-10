package imagecache

import (
	"fmt"
	"math/rand"
	"sync"
	"testing"
)

func TestEvict(t *testing.T) {
	c := New(100)
	c.Put(Layer{Digest: "a", Size: 40})
	c.Put(Layer{Digest: "b", Size: 40})
	c.Put(Layer{Digest: "c", Size: 10})
	_, _ = c.Get("a")
	_, _ = c.Get("b")
	victim, evicted := c.Put(Layer{Digest: "d", Size: 30})
	if !evicted || victim != "c" {
		t.Fatalf("应淘汰最少使用的 c：%q %v", victim, evicted)
	}
	if c.Used() > 100 {
		t.Fatalf("不应超容：%d", c.Used())
	}
	if _, ok := c.Get("a"); !ok {
		t.Fatal("使用过的层应保留")
	}
	if _, ok := c.Put(Layer{Size: 10}); ok {
		t.Fatal("空摘要不应接受")
	}
}

// 单层超过容量：拒绝入库且不淘汰任何层，缓存保持原状。
func TestPutOversizedRejected(t *testing.T) {
	c := New(100)
	c.Put(Layer{Digest: "a", Size: 60})
	before := c.Stats()
	if _, ok := c.Put(Layer{Digest: "big", Size: 101}); ok {
		t.Fatal("超过容量的层应被拒绝")
	}
	if c.Contains("big") {
		t.Fatal("被拒绝的层不应进入缓存")
	}
	after := c.Stats()
	if after.Rejected != before.Rejected+1 {
		t.Fatalf("拒绝计数应加一：%d -> %d", before.Rejected, after.Rejected)
	}
	if after.Evictions != 0 || after.UsedBytes != 60 {
		t.Fatalf("拒绝不应触发淘汰或改动容量：%+v", after)
	}
	for _, bad := range []Layer{{Digest: "", Size: 1}, {Digest: "x", Size: 0}, {Digest: "y", Size: -5}} {
		if _, ok := c.Put(bad); ok {
			t.Fatalf("非法层应被拒绝：%+v", bad)
		}
	}
}

// 已存在层尺寸上调导致超容时，更新路径也必须收敛回容量以内。
func TestUpdateSizeEnforcesCap(t *testing.T) {
	c := New(100)
	c.Put(Layer{Digest: "a", Size: 60})
	c.Put(Layer{Digest: "b", Size: 30})
	if _, evicted := c.Put(Layer{Digest: "a", Size: 90}); !evicted {
		t.Fatal("更新 a 至 90 字节后应淘汰 b")
	}
	if c.Contains("b") {
		t.Fatal("b 应已被淘汰")
	}
	if c.Used() > c.Cap() {
		t.Fatalf("更新后不得超容：used=%d cap=%d", c.Used(), c.Cap())
	}
	// 下调尺寸不应误淘汰。
	c.Put(Layer{Digest: "a", Size: 10})
	if !c.Contains("a") || c.Used() != 10 {
		t.Fatalf("下调尺寸后状态错误：used=%d", c.Used())
	}
}

// 任何操作序列后已用字节都不得超过容量，包括反复在边界上插入。
func TestCapacityBoundaryInvariant(t *testing.T) {
	const cap int64 = 1000
	c := New(cap)
	rng := rand.New(rand.NewSource(1))
	for i := 0; i < 5000; i++ {
		size := int64(1 + rng.Intn(50))
		c.Put(Layer{Digest: fmt.Sprintf("l%d", rng.Intn(300)), Size: size})
		if c.Used() > cap {
			t.Fatalf("第 %d 次操作后超容：used=%d", i, c.Used())
		}
		if c.Len() != c.Stats().Items {
			t.Fatal("Len 与 Stats.Items 不一致")
		}
	}
}

// 同频次淘汰必须确定：最久未访问者先淘汰，重复运行结果一致。
func TestDeterministicLRUTieBreak(t *testing.T) {
	run := func() string {
		c := New(100)
		for _, d := range []string{"a", "b", "c", "d"} {
			c.Put(Layer{Digest: d, Size: 25})
		}
		victim, _ := c.Put(Layer{Digest: "e", Size: 25})
		return victim
	}
	for i := 0; i < 10; i++ {
		if v := run(); v != "a" {
			t.Fatalf("同频次应淘汰最久未访问的 a，得到 %q", v)
		}
	}
}

// 条目数上限独立生效，且淘汰不破坏字节容量约束。
func TestMaxItemsLimit(t *testing.T) {
	c := NewWithLimit(1<<30, 3)
	for i := 0; i < 5; i++ {
		c.Put(Layer{Digest: fmt.Sprintf("l%d", i), Size: 1})
	}
	if c.Len() != 3 {
		t.Fatalf("条目数应被限制为 3，实际 %d", c.Len())
	}
	if c.Contains("l0") || c.Contains("l1") {
		t.Fatal("最早的两条应被淘汰")
	}
	if c.Stats().Evictions != 2 {
		t.Fatalf("淘汰计数应为 2：%+v", c.Stats())
	}
}

// 命中/未命中计数与命中率统计。
func TestStatsAndHitRate(t *testing.T) {
	c := New(1000)
	c.Put(Layer{Digest: "a", Size: 10})
	c.Get("a")
	c.Get("a")
	c.Get("missing")
	s := c.Stats()
	if s.Hits != 2 || s.Misses != 1 || s.Puts != 1 {
		t.Fatalf("统计错误：%+v", s)
	}
	if got := c.HitRate(); got != 2.0/3.0 {
		t.Fatalf("命中率应为 2/3，得到 %v", got)
	}
	if New(1).HitRate() != 0 {
		t.Fatal("无查询时命中率应为 0")
	}
	// Get 返回快照，外部修改不得污染缓存内部。
	got, ok := c.Get("a")
	if !ok {
		t.Fatal("a 应命中")
	}
	got.Used = 99999
	again, _ := c.Get("a")
	if again.Used == got.Used {
		t.Fatal("Get 必须返回层快照而非内部指针")
	}
}

// 老化在足够多次采样后触发，且频次被整体减半，防止旧热点永久占座。
func TestFrequencyAging(t *testing.T) {
	c := New(1 << 20)
	for i := 0; i < 4; i++ {
		c.Put(Layer{Digest: fmt.Sprintf("l%d", i), Size: 1})
	}
	// 老化采样含 miss，访问不存在的层同样推进老化。
	for i := 0; i < agingMinInterval; i++ {
		c.Get("l0")
	}
	s := c.Stats()
	if s.AgingRounds == 0 {
		t.Fatalf("采样 %d 次后应触发老化：%+v", agingMinInterval, s)
	}
	n := c.items["l0"]
	if n.freq >= n.layer.Used {
		t.Fatalf("老化后内部频次应低于累计使用数：freq=%d used=%d", n.freq, n.layer.Used)
	}
	if n.freq == 0 {
		t.Fatal("高频层老化一轮后不应直接归零")
	}
	if n.freq > freqCap {
		t.Fatalf("频次不得超过饱和上限：freq=%d", n.freq)
	}
}

// 频次饱和后最多 log2(freqCap+1) 轮老化即可归零，热点轮转恢复时间有界。
func TestFrequencyCapAndRecovery(t *testing.T) {
	c := New(1 << 20)
	c.Put(Layer{Digest: "x", Size: 1})
	for i := 0; i < 100000; i++ {
		c.Get("x")
	}
	if c.items["x"].freq != freqCap {
		t.Fatalf("频次应饱和在 %d，实际 %d", freqCap, c.items["x"].freq)
	}
	rounds := 0
	for c.items["x"].freq > 0 {
		for i := 0; i < int(c.agingInterval()); i++ {
			c.Get("absent") // 纯 miss 采样也必须能驱动老化
		}
		rounds++
		if rounds > 10 {
			t.Fatalf("饱和频次 %d 轮内未归零", rounds)
		}
	}
}

// 并发拉取：race 检测下计数精确、容量恒不超限。
func TestConcurrentPulls(t *testing.T) {
	const (
		goroutines = 16
		rounds     = 2000
	)
	c := NewWithLimit(4096, 128)
	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(seed int64) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(seed))
			for i := 0; i < rounds; i++ {
				d := fmt.Sprintf("layer-%d", rng.Intn(200))
				if _, ok := c.Get(d); !ok {
					c.Put(Layer{Digest: d, Size: int64(1 + rng.Intn(64))})
				}
				if c.Used() > c.Cap() || c.Len() > c.MaxItems() {
					panic("并发下突破容量上限")
				}
			}
		}(int64(g) + 1)
	}
	wg.Wait()

	s := c.Stats()
	if s.UsedBytes > s.CapBytes || s.Items > s.MaxItems {
		t.Fatalf("并发结束后超容：%+v", s)
	}
	// 每次 Get 恰好贡献一次命中或未命中。
	if s.Hits+s.Misses != goroutines*rounds {
		t.Fatalf("Get 计数丢失：hits=%d misses=%d 期望=%d", s.Hits, s.Misses, goroutines*rounds)
	}
	// 账本守恒：当前条目字节之和等于已用字节。
	var sum int64
	for _, n := range c.items {
		sum += n.layer.Size
	}
	if sum != s.UsedBytes {
		t.Fatalf("字节账本不一致：sum=%d used=%d", sum, s.UsedBytes)
	}
	// 入库 + 淘汰 + 拒绝的守恒关系。
	if s.Puts != int64(s.Items)+s.Evictions {
		t.Fatalf("条目守恒失败：puts=%d items=%d evictions=%d", s.Puts, s.Items, s.Evictions)
	}
}

// 并发更新同一摘要：used 必须始终等于现存层尺寸之和。
func TestConcurrentSameDigestUpdate(t *testing.T) {
	c := New(1 << 20)
	c.Put(Layer{Digest: "hot", Size: 1})
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 1000; i++ {
				c.Put(Layer{Digest: "hot", Size: int64(1 + (i % 50))})
				c.Get("hot")
			}
		}()
	}
	wg.Wait()
	n := c.items["hot"]
	if n == nil || c.Used() != n.layer.Size {
		t.Fatalf("同层并发更新后账本错误：used=%d", c.Used())
	}
}

// 容量边界上的长期运行：偏斜工作集下命中率保持高位，
// 热点轮转后旧热点应能被老化淘汰、新热点命中率恢复，不发生退化。
func TestLongRunNoDegradation(t *testing.T) {
	const (
		capBytes  int64 = 10
		layerSize int64 = 1
	)
	c := New(capBytes)
	rng := rand.New(rand.NewSource(42))

	phase := func(hotBase int, requests int, measure int) float64 {
		var hits, gets int64
		for i := 0; i < requests; i++ {
			var key int
			if rng.Intn(100) < 90 {
				key = hotBase + rng.Intn(10) // 90% 流量打在 10 个热点上
			} else {
				key = rng.Intn(500)
			}
			d := fmt.Sprintf("l%d", key)
			if _, ok := c.Get(d); ok {
				if i >= requests-measure {
					gets++
					hits++
				}
			} else {
				if i >= requests-measure {
					gets++
				}
				c.Put(Layer{Digest: d, Size: layerSize})
			}
			if c.Used() > c.Cap() {
				t.Fatalf("长期运行中超容：used=%d", c.Used())
			}
		}
		return float64(hits) / float64(gets)
	}

	r1 := phase(0, 3000, 1000)
	if r1 < 0.8 {
		t.Fatalf("稳定热点阶段命中率不达标：%.3f", r1)
	}
	r2 := phase(100, 6000, 1000)
	if r2 < 0.8 {
		t.Fatalf("热点轮转后命中率未能恢复（长期退化）：%.3f", r2)
	}
	if c.Stats().AgingRounds == 0 {
		t.Fatal("长期运行应发生过频次老化")
	}
	t.Logf("阶段命中率：%.3f -> %.3f，统计：%+v", r1, r2, c.Stats())
}

// 稳态淘汰下 Put 为 O(1) 摊销，保证拉取热路径不随缓存规模退化。
func BenchmarkPutSteadyState(b *testing.B) {
	c := New(1 << 20)
	rng := rand.New(rand.NewSource(7))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		d := fmt.Sprintf("layer-%d", rng.Intn(4096))
		if _, ok := c.Get(d); !ok {
			c.Put(Layer{Digest: d, Size: int64(1 + rng.Intn(256))})
		}
	}
}

func BenchmarkGetHit(b *testing.B) {
	c := New(1 << 20)
	for i := 0; i < 1024; i++ {
		c.Put(Layer{Digest: fmt.Sprintf("layer-%d", i), Size: 64})
	}
	rng := rand.New(rand.NewSource(7))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, _ = c.Get(fmt.Sprintf("layer-%d", rng.Intn(1024)))
	}
}
