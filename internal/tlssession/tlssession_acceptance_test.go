package tlssession

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"gonet/internal/model"
)

// 题面口径一：票据上限 2 次复用，并发下实际放行 6 次。
// 这里对每个上限（含题面的 2）用 128 个 goroutine 各打 64 次，
// 成功数必须恰好等于 Max，三路计数（worker 观测、Store 总账、票据 Uses）一致。
func TestConcurrentCapIsExact(t *testing.T) {
	for _, max := range []int{1, 2, 3, 5} {
		t.Run(fmt.Sprintf("max=%d", max), func(t *testing.T) {
			s := New()
			const id = "ticket"
			if err := s.Put(Ticket{ID: id, Max: max, Expire: 1_000_000}); err != nil {
				t.Fatal(err)
			}

			const workers, attempts = 128, 64
			start := make(chan struct{})
			var wg sync.WaitGroup
			observed := make([]int64, workers)
			for w := 0; w < workers; w++ {
				wg.Add(1)
				go func(w int) {
					defer wg.Done()
					<-start
					var n int64
					for i := 0; i < attempts; i++ {
						if s.Resume(id, 0) {
							n++
						}
					}
					observed[w] = n
				}(w)
			}
			close(start)
			wg.Wait()

			var clientSum int64
			for _, n := range observed {
				clientSum += n
			}
			if clientSum != int64(max) {
				t.Fatalf("并发观测到的复用数=%d，要求恰好 %d（旧无锁实现会放到 6 次以上）", clientSum, max)
			}

			st := s.Stats()
			if st.Reused != int64(max) {
				t.Fatalf("Store 记账 Reused=%d，要求 %d", st.Reused, max)
			}
			if st.Resumes != int64(workers*attempts) {
				t.Fatalf("Resume 调用总数=%d，要求 %d", st.Resumes, workers*attempts)
			}
			uses, ok := s.UsesOf(id)
			if !ok || uses != max {
				t.Fatalf("票据 Uses=%d ok=%v，要求 Uses=%d", uses, ok, max)
			}
			if st.UsesSum != int64(max) {
				t.Fatalf("表内 Uses 之和=%d，要求 %d", st.UsesSum, max)
			}
			if !st.Consistent() {
				t.Fatalf("统计快照不满足恒等式：%+v", st)
			}
			if st.RejectMaxUses != st.Resumes-st.Reused {
				t.Fatalf("上限拒绝数=%d 与未成功调用数=%d 不一致", st.RejectMaxUses, st.Resumes-st.Reused)
			}
		})
	}
}

// 题面口径的并发一致性：32 张票各限 3 次，64 个 worker 并发抢，
// 每张票都必须恰好放行 3 次，且 worker 观测总和 == Store Reused == 每张票 Uses 之和。
func TestConcurrentManyTicketsCountsConsistent(t *testing.T) {
	const tickets, max, workers, attempts = 32, 3, 64, 256
	s := New()
	for i := 0; i < tickets; i++ {
		if err := s.Put(Ticket{ID: fmt.Sprintf("t-%02d", i), Max: max, Expire: 1_000_000}); err != nil {
			t.Fatal(err)
		}
	}

	start := make(chan struct{})
	var wg sync.WaitGroup
	observed := make([]int64, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			id := fmt.Sprintf("t-%02d", w%tickets)
			<-start
			var n int64
			for i := 0; i < attempts; i++ {
				if s.Resume(id, 0) {
					n++
				}
			}
			observed[w] = n
		}(w)
	}
	close(start)
	wg.Wait()

	var clientSum int64
	for _, n := range observed {
		clientSum += n
	}
	wantTotal := int64(tickets * max)
	if clientSum != wantTotal {
		t.Fatalf("worker 观测复用总数=%d，要求 %d", clientSum, wantTotal)
	}
	st := s.Stats()
	if st.Reused != wantTotal || st.UsesSum != wantTotal {
		t.Fatalf("Store 计数 Reused=%d UsesSum=%d，要求各 %d", st.Reused, st.UsesSum, wantTotal)
	}
	for i := 0; i < tickets; i++ {
		id := fmt.Sprintf("t-%02d", i)
		uses, ok := s.UsesOf(id)
		if !ok || uses != max {
			t.Fatalf("票 %s Uses=%d ok=%v，要求 %d", id, uses, ok, max)
		}
	}
	if !st.Consistent() {
		t.Fatalf("统计快照不一致：%+v", st)
	}
}

// 题面口径二：过期票据仍握手成功 120 次。这里把 120 张过期票各并发试一次，
// 再对同一张过期票并发打 120 次，必须全部被拒，成功数为 0。
func TestExpiredTicketsAreRejectedUnderConcurrency(t *testing.T) {
	s := New()
	const expired = 120
	for i := 0; i < expired; i++ {
		if err := s.Put(Ticket{ID: fmt.Sprintf("e-%03d", i), Max: 5, Expire: 10}); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.Put(Ticket{ID: "burst", Max: 100, Expire: 10}); err != nil {
		t.Fatal(err)
	}

	start := make(chan struct{})
	var wg sync.WaitGroup
	var successes int64
	worker := func(id string) {
		defer wg.Done()
		<-start
		if s.Resume(id, 11) {
			atomic.AddInt64(&successes, 1)
		}
	}
	for i := 0; i < expired; i++ {
		wg.Add(1)
		go worker(fmt.Sprintf("e-%03d", i))
	}
	for i := 0; i < expired; i++ {
		wg.Add(1)
		go worker("burst")
	}
	close(start)
	wg.Wait()

	if successes != 0 {
		t.Fatalf("过期票据竟有 %d 次握手成功，要求 0", successes)
	}
	st := s.Stats()
	if st.RejectExpired != int64(expired*2) {
		t.Fatalf("过期拒绝计数=%d，要求 %d（120 张票 + 120 次同票突发）", st.RejectExpired, expired*2)
	}
	if st.Reused != 0 {
		t.Fatalf("过期场景不应有任何复用，Reused=%d", st.Reused)
	}
}

// 过期边界语义：Expire==now 即过期；Expire==now+1 仍可复用。
func TestExpiryBoundary(t *testing.T) {
	s := New()
	if err := s.Put(Ticket{ID: "edge", Max: 5, Expire: 10}); err != nil {
		t.Fatal(err)
	}
	if s.Resume("edge", 9) != true {
		t.Fatal("now=9 < Expire=10 应可复用")
	}
	if s.Resume("edge", 10) != false {
		t.Fatal("now=10 == Expire 应判过期并拒绝")
	}
	if s.Resume("edge", 11) != false {
		t.Fatal("now=11 > Expire 应拒绝")
	}
	uses, _ := s.UsesOf("edge")
	if uses != 1 {
		t.Fatalf("过期拒绝不得增加 Uses，实际 Uses=%d", uses)
	}

	s2 := New()
	if err := s2.Put(Ticket{ID: "fresh", Max: 1, Expire: 10}); err != nil {
		t.Fatal(err)
	}
	if !s2.Resume("fresh", 9) {
		t.Fatal("临界前一刻应可复用")
	}
}

// 用真实墙钟毫秒时钟验证 TTL：80ms 后票据必须过期，并发 64 次恢复全部被拒。
func TestWallClockTTLExpiry(t *testing.T) {
	s := New()
	now := time.Now().UnixMilli()
	const ttlMS = 80
	if err := s.Put(Ticket{ID: "wall", Max: 5, Expire: int(now + ttlMS)}); err != nil {
		t.Fatal(err)
	}
	if !s.Resume("wall", int(time.Now().UnixMilli())) {
		t.Fatal("TTL 内的票据应可复用")
	}
	time.Sleep(120 * time.Millisecond)

	var wg sync.WaitGroup
	var ok int64
	deadlineNow := int(time.Now().UnixMilli())
	for i := 0; i < 64; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if s.Resume("wall", deadlineNow) {
				atomic.AddInt64(&ok, 1)
			}
		}()
	}
	wg.Wait()
	if ok != 0 {
		t.Fatalf("真实 TTL 过期后仍有 %d 次复用成功", ok)
	}
	uses, _ := s.UsesOf("wall")
	if uses != 1 {
		t.Fatalf("只有 TTL 内那一次应计入 Uses，实际 %d", uses)
	}
}

// 题面口径五：复用次数到上限这一边界上不退化——
// 到顶后并发突发全部拒绝、Uses 停在 Max，且拒绝路径是 O(1)（20 万次串行
// 拒绝在宽松预算内完成，不存在全表扫描或锁内重活）。
func TestBoundaryAtMaxDoesNotDegrade(t *testing.T) {
	s := New()
	if err := s.Put(Ticket{ID: "edge", Max: 2, Expire: 1_000_000}); err != nil {
		t.Fatal(err)
	}
	if !s.Resume("edge", 0) || !s.Resume("edge", 0) {
		t.Fatal("前两次应放行")
	}
	if s.Resume("edge", 0) {
		t.Fatal("第三次应被上限拒绝")
	}

	const workers, attempts = 64, 64
	start := make(chan struct{})
	var wg sync.WaitGroup
	var burstOK int64
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for i := 0; i < attempts; i++ {
				if s.Resume("edge", 0) {
					atomic.AddInt64(&burstOK, 1)
				}
			}
		}()
	}
	close(start)
	wg.Wait()
	if burstOK != 0 {
		t.Fatalf("到顶后的并发突发放行 %d 次，要求 0", burstOK)
	}
	uses, _ := s.UsesOf("edge")
	if uses != 2 {
		t.Fatalf("边界后 Uses=%d，必须停在 Max=2", uses)
	}
	st := s.Stats()
	if st.Reused != 2 {
		t.Fatalf("总账 Reused=%d，要求 2", st.Reused)
	}
	wantRejectMax := int64(1 + workers*attempts) // 串行第三次 + 并发突发
	if st.RejectMaxUses != wantRejectMax {
		t.Fatalf("RejectMaxUses=%d，要求 %d", st.RejectMaxUses, wantRejectMax)
	}

	// 拒绝路径吞吐 sanity：20 万次到顶票据的 Resume 应在 2s 内跑完
	// （-race 下也应远小于此），证明边界路径没有 O(n) 扫描之类的退化。
	const serial = 200_000
	begin := time.Now()
	for i := 0; i < serial; i++ {
		if s.Resume("edge", 0) {
			t.Fatal("到顶票据不应再成功")
		}
	}
	if d := time.Since(begin); d > 2*time.Second {
		t.Fatalf("边界拒绝路径 %d 次耗时 %v，疑似退化", serial, d)
	}
}

// Purge 按整数时钟批量清理过期票，重复执行幂等。
func TestPurgeExpired(t *testing.T) {
	s := New()
	for i := 0; i < 60; i++ {
		if err := s.Put(Ticket{ID: fmt.Sprintf("old-%02d", i), Max: 1, Expire: 5}); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 40; i++ {
		if err := s.Put(Ticket{ID: fmt.Sprintf("new-%02d", i), Max: 1, Expire: 100}); err != nil {
			t.Fatal(err)
		}
	}
	if n := s.Purge(10); n != 60 {
		t.Fatalf("Purge(10) 清理 %d 张，要求 60", n)
	}
	if got := s.Stats().Tickets; got != 40 {
		t.Fatalf("清理后剩 %d 张，要求 40", got)
	}
	if n := s.Purge(10); n != 0 {
		t.Fatalf("重复 Purge 应返回 0，实际 %d", n)
	}
	if n := s.Purge(100); n != 40 {
		t.Fatalf("Purge(100) 清理 %d 张，要求 40", n)
	}
	if got := s.Stats().Tickets; got != 0 {
		t.Fatalf("全部过期后表内剩 %d 张", got)
	}
	if s.Stats().Purged != 100 {
		t.Fatalf("Purged 计数=%d，要求 100", s.Stats().Purged)
	}
}

// WithCap 启用 LRU 条数上限：超容淘汰最久未用票；被 Resume 刷新过的票不先被淘汰。
func TestCapLRUEviction(t *testing.T) {
	s := New(WithCap(8))
	for i := 0; i < 20; i++ {
		if err := s.Put(Ticket{ID: fmt.Sprintf("t%02d", i), Max: 100, Expire: 1_000_000}); err != nil {
			t.Fatal(err)
		}
	}
	st := s.Stats()
	if st.Tickets != 8 {
		t.Fatalf("超容后表内 %d 张，要求 8", st.Tickets)
	}
	if st.Evicted != 12 {
		t.Fatalf("淘汰计数=%d，要求 12", st.Evicted)
	}
	if _, ok := s.UsesOf("t00"); ok {
		t.Fatal("最早插入且从未使用的 t00 应已被 LRU 淘汰")
	}
	if _, ok := s.UsesOf("t19"); !ok {
		t.Fatal("最新插入的 t19 应仍在表内")
	}

	// 小容量 + 显式访问刷新：a 被 Resume 命中后提到最近使用，下一次超容应淘汰 b。
	c := New(WithCap(4))
	for _, id := range []string{"a", "b", "c", "d"} {
		if err := c.Put(Ticket{ID: id, Max: 100, Expire: 1_000_000}); err != nil {
			t.Fatal(err)
		}
	}
	if !c.Resume("a", 0) {
		t.Fatal("a 应可复用")
	}
	if err := c.Put(Ticket{ID: "e", Max: 100, Expire: 1_000_000}); err != nil {
		t.Fatal(err)
	}
	if _, ok := c.UsesOf("b"); ok {
		t.Fatal("未被刷新的最久未用 b 应被淘汰")
	}
	if uses, ok := c.UsesOf("a"); !ok || uses != 1 {
		t.Fatalf("被访问过的 a 应保留且 Uses=1，实际 uses=%d ok=%v", uses, ok)
	}
	if _, ok := c.UsesOf("e"); !ok {
		t.Fatal("新票 e 应在表内")
	}
	if c.Stats().Tickets != 4 || c.Stats().Evicted != 1 {
		t.Fatalf("容量/淘汰记账错误：%+v", c.Stats())
	}

	// WithCap(0) 与负数等价于不限容量。
	u := New(WithCap(0), WithCap(-3))
	for i := 0; i < 100; i++ {
		if err := u.Put(Ticket{ID: fmt.Sprintf("u%d", i), Max: 1, Expire: 1}); err != nil {
			t.Fatal(err)
		}
	}
	if u.Stats().Tickets != 100 {
		t.Fatalf("未设上限时应保留 100 张，实际 %d", u.Stats().Tickets)
	}
}

// Put 参数校验与基线测试保持同一口径。
func TestPutValidation(t *testing.T) {
	cases := []struct {
		name string
		t    Ticket
	}{
		{"空 ID", Ticket{ID: "", Max: 1, Expire: 0}},
		{"Max 为 0", Ticket{ID: "x", Max: 0, Expire: 0}},
		{"Max 为负", Ticket{ID: "x", Max: -1, Expire: 0}},
		{"Expire 为负", Ticket{ID: "x", Max: 1, Expire: -1}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := New()
			if err := s.Put(tc.t); err != model.ErrBadOption {
				t.Fatalf("期望 %v，实际 %v", model.ErrBadOption, err)
			}
			if _, ok := s.UsesOf(tc.t.ID); ok && tc.t.ID != "" {
				t.Fatal("非法 Put 不应写入票据")
			}
		})
	}
	s := New()
	if err := s.Put(Ticket{ID: "ok", Max: 1, Expire: 0}); err != nil {
		t.Fatalf("Expire=0 是合法时钟值，不应报错：%v", err)
	}
}

// 多 worker 混合 Put/Resume 压测，-race 下必须干净且记账自洽。
func TestConcurrentMixedPutAndResume(t *testing.T) {
	s := New(WithCap(4096))
	const workers, rounds = 16, 2000
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < rounds; i++ {
				id := fmt.Sprintf("k-%d-%d", w, i%64)
				_ = s.Put(Ticket{ID: id, Max: 100_000, Expire: 1_000_000})
				_ = s.Resume(id, 0)
			}
		}(w)
	}
	wg.Wait()
	st := s.Stats()
	if !st.Consistent() {
		t.Fatalf("混合压测后记账不一致：%+v", st)
	}
	if st.Issued != int64(workers*rounds) {
		t.Fatalf("Issued=%d，要求 %d", st.Issued, workers*rounds)
	}
	if st.Resumes != int64(workers*rounds) {
		t.Fatalf("Resumes=%d，要求 %d", st.Resumes, workers*rounds)
	}
}

func TestReuseRatioEdges(t *testing.T) {
	if ReuseRatio(0, 5) != 0 {
		t.Fatal("tries<=0 应返回 0")
	}
	if ReuseRatio(-3, 1) != 0 {
		t.Fatal("负 tries 应返回 0")
	}
	if ReuseRatio(4, 2) != 0.5 {
		t.Fatalf("ReuseRatio(4,2)=%v，要求 0.5", ReuseRatio(4, 2))
	}
}
