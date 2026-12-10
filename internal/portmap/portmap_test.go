package portmap

import (
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"gonet/internal/model"
)

// TestMapping 保留骨架原有行为：冲突报错、不同协议独立、不存在报错。
func TestMapping(t *testing.T) {
	tb := New()
	if err := tb.Add(Rule{HostPort: 8080, Container: 80, Proto: "tcp"}); err != nil {
		t.Fatal(err)
	}
	if err := tb.Add(Rule{HostPort: 8080, Container: 81, Proto: "tcp"}); err != model.ErrConflict {
		t.Fatalf("端口冲突应报错：%v", err)
	}
	if err := tb.Add(Rule{HostPort: 8080, Container: 53, Proto: "udp"}); err != nil {
		t.Fatalf("不同协议应允许：%v", err)
	}
	if p, ok := tb.Lookup("tcp", 8080); !ok || p != 80 {
		t.Fatalf("映射不对：%d %v", p, ok)
	}
	if err := tb.Remove("tcp", 9999); err != model.ErrNotFound {
		t.Fatal("不存在应报错")
	}
}

// TestConflictNeverOverwrites 冲突必须明确报错且已有映射原样保留，覆盖次数为 0。
func TestConflictNeverOverwrites(t *testing.T) {
	tb := New()
	if err := tb.Add(Rule{HostPort: 443, Container: 8443, Proto: "tcp"}); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 120; i++ {
		err := tb.Add(Rule{HostPort: 443, Container: 9000 + i, Proto: "tcp"})
		if err != model.ErrConflict {
			t.Fatalf("第 %d 次冲突应返回 ErrConflict，实际：%v", i, err)
		}
	}
	got, ok := tb.Lookup("tcp", 443)
	if !ok || got != 8443 {
		t.Fatalf("冲突后原映射被破坏：got=%d ok=%v", got, ok)
	}
	if tb.Len() != 1 {
		t.Fatalf("冲突不应新增映射，Len=%d", tb.Len())
	}
	st := tb.Stats()
	if st.Conflicts != 120 {
		t.Fatalf("冲突计数应为 120，实际 %d", st.Conflicts)
	}
	if st.Overwrites != 0 || tb.Overwrites() != 0 {
		t.Fatalf("静默覆盖必须为 0，实际 stats=%d method=%d", st.Overwrites, tb.Overwrites())
	}
	if st.Adds != 1 {
		t.Fatalf("成功添加应为 1，实际 %d", st.Adds)
	}
}

// TestValidationAndBounds 非法参数与端口边界。
func TestValidationAndBounds(t *testing.T) {
	tb := New()
	bad := []Rule{
		{HostPort: 0, Container: 80, Proto: "tcp"},
		{HostPort: -1, Container: 80, Proto: "tcp"},
		{HostPort: 65536, Container: 80, Proto: "tcp"},
		{HostPort: 1 << 20, Container: 80, Proto: "tcp"},
		{HostPort: 8080, Container: 0, Proto: "tcp"},
		{HostPort: 8080, Container: 65536, Proto: "tcp"},
		{HostPort: 8080, Container: 80, Proto: ""},
		{HostPort: 8080, Container: 80, Proto: "icmp"},
	}
	for i, r := range bad {
		if err := tb.Add(r); err != model.ErrBadOption {
			t.Fatalf("第 %d 条非法规则应报 ErrBadOption：%+v -> %v", i, r, err)
		}
	}
	if err := tb.Remove("tcp", 0); err != model.ErrBadOption {
		t.Fatalf("Remove 非法端口应报 ErrBadOption：%v", err)
	}
	if err := tb.Remove("icmp", 80); err != model.ErrBadOption {
		t.Fatalf("Remove 非法协议应报 ErrBadOption：%v", err)
	}
	// 非法 Lookup 安全返回 false，不 panic、不越界。
	if _, ok := tb.Lookup("tcp", 0); ok {
		t.Fatal("端口 0 不应命中")
	}
	if _, ok := tb.Lookup("tcp", 65536); ok {
		t.Fatal("端口 65536 不应命中")
	}
	if _, ok := tb.Lookup("icmp", 80); ok {
		t.Fatal("非法协议不应命中")
	}

	// 边界端口 1 与 65535 可正常增删查。
	for _, port := range []int{1, 65535} {
		r := Rule{HostPort: port, Container: port, Proto: "tcp"}
		if err := tb.Add(r); err != nil {
			t.Fatalf("边界端口 %d 添加失败：%v", port, err)
		}
		if got, ok := tb.Lookup("tcp", port); !ok || got != port {
			t.Fatalf("边界端口 %d 查询失败：%d %v", port, got, ok)
		}
		if err := tb.Remove("tcp", port); err != nil {
			t.Fatalf("边界端口 %d 删除失败：%v", port, err)
		}
	}
}

// TestConcurrentAddDistinctPorts 并发添加不同端口：全部成功，计数精确。
func TestConcurrentAddDistinctPorts(t *testing.T) {
	tb := New()
	const workers = 16
	const perWorker = 1000
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(base int) {
			defer wg.Done()
			for i := 0; i < perWorker; i++ {
				port := base*perWorker + i + 1 // 1..16000，互不重叠
				if err := tb.Add(Rule{HostPort: port, Container: port, Proto: "tcp"}); err != nil {
					t.Errorf("添加失败 port=%d: %v", port, err)
					return
				}
			}
		}(w)
	}
	wg.Wait()

	want := int64(workers * perWorker)
	st := tb.Stats()
	if st.Adds != want {
		t.Fatalf("成功添加计数错误：want=%d got=%d", want, st.Adds)
	}
	if st.Conflicts != 0 {
		t.Fatalf("不应有冲突，实际 %d", st.Conflicts)
	}
	if int64(tb.Len()) != want {
		t.Fatalf("Len 错误：want=%d got=%d", want, tb.Len())
	}
}

// TestConcurrentAddSamePort 并发抢占同一端口：恰好 1 次成功，其余全部冲突。
func TestConcurrentAddSamePort(t *testing.T) {
	tb := New()
	const n = 256
	var wg sync.WaitGroup
	var successes, conflicts atomic.Int64
	start := make(chan struct{})
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(container int) {
			defer wg.Done()
			<-start
			err := tb.Add(Rule{HostPort: 5000, Container: container, Proto: "tcp"})
			switch err {
			case nil:
				successes.Add(1)
			case model.ErrConflict:
				conflicts.Add(1)
			default:
				t.Errorf("意外错误：%v", err)
			}
		}(1000 + i)
	}
	close(start)
	wg.Wait()

	if successes.Load() != 1 {
		t.Fatalf("同一端口应恰好成功 1 次，实际 %d", successes.Load())
	}
	if conflicts.Load() != n-1 {
		t.Fatalf("冲突应恰好 %d 次，实际 %d", n-1, conflicts.Load())
	}
	if tb.Len() != 1 {
		t.Fatalf("Len 应为 1，实际 %d", tb.Len())
	}
	st := tb.Stats()
	if st.Adds != 1 || st.Conflicts != n-1 || st.Overwrites != 0 {
		t.Fatalf("计数快照错误：%+v", st)
	}
}

// TestBoundaryChurnLongRun 端口边界上长期反复增删查，配合 -race 检测数据竞争。
func TestBoundaryChurnLongRun(t *testing.T) {
	tb := New()
	boundary := []int{1, 2, 65534, 65535}

	// 先占住边界端口，冲突路径与删除路径都会被反复执行。
	for _, p := range boundary {
		if err := tb.Add(Rule{HostPort: p, Container: p, Proto: "tcp"}); err != nil {
			t.Fatal(err)
		}
	}

	const rounds = 2000
	var wg sync.WaitGroup

	// 写者 1：对未占用的中间区间做增/删 churn。
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < rounds; i++ {
			port := 10000 + (i % 500)
			r := Rule{HostPort: port, Container: port + 1, Proto: "udp"}
			if err := tb.Add(r); err != nil {
				if err != model.ErrConflict {
					t.Errorf("意外 Add 错误：%v", err)
					return
				}
				if err := tb.Remove("udp", port); err != nil && err != model.ErrNotFound {
					t.Errorf("意外 Remove 错误：%v", err)
					return
				}
			}
		}
	}()

	// 写者 2：反复尝试覆盖边界端口，必须永远冲突、永不覆盖。
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < rounds; i++ {
			p := boundary[i%len(boundary)]
			err := tb.Add(Rule{HostPort: p, Container: 9999, Proto: "tcp"})
			if err != model.ErrConflict {
				t.Errorf("边界端口 %d 应冲突，实际：%v", p, err)
				return
			}
		}
	}()

	// 读者：并发查询边界端口，命中值必须始终等于原值。
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < rounds; i++ {
			p := boundary[i%len(boundary)]
			got, ok := tb.Lookup("tcp", p)
			if !ok || got != p {
				t.Errorf("边界映射被破坏 port=%d got=%d ok=%v", p, got, ok)
				return
			}
		}
	}()
	wg.Wait()

	for _, p := range boundary {
		got, ok := tb.Lookup("tcp", p)
		if !ok || got != p {
			t.Fatalf("结束后边界映射不一致 port=%d got=%d ok=%v", p, got, ok)
		}
		if err := tb.Remove("tcp", p); err != nil {
			t.Fatalf("结束后删除失败 port=%d: %v", p, err)
		}
	}

	// 不变量：成功添加 == 当前数量 + 成功删除；冲突计数与覆盖计数自洽。
	st := tb.Stats()
	if st.Overwrites != 0 {
		t.Fatalf("覆盖次数必须为 0：%+v", st)
	}
	if st.Adds != int64(tb.Len())+st.Removes {
		t.Fatalf("计数不自洽 adds=%d len=%d removes=%d", st.Adds, tb.Len(), st.Removes)
	}
	if st.Conflicts < int64(rounds) {
		t.Fatalf("冲突计数至少 %d，实际 %d", rounds, st.Conflicts)
	}
}

// TestLookupLatency 查询耗时上限：平均与每次调用均不得超过 0.5ms。
func TestLookupLatency(t *testing.T) {
	tb := New()
	if err := tb.Add(Rule{HostPort: 8080, Container: 80, Proto: "tcp"}); err != nil {
		t.Fatal(err)
	}
	const n = 200000
	start := time.Now()
	var maxD time.Duration
	for i := 0; i < n; i++ {
		port := 8080
		if i&1 == 1 {
			port = 9090 // 一半未命中
		}
		t0 := time.Now()
		_, _ = tb.Lookup("tcp", port)
		if d := time.Since(t0); d > maxD {
			maxD = d
		}
	}
	avg := time.Since(start) / n
	t.Logf("Lookup 平均 %v，最大 %v", avg, maxD)
	if avg > 500*time.Microsecond {
		t.Fatalf("平均查询 %v 超过 0.5ms", avg)
	}
	if maxD > 500*time.Microsecond {
		t.Fatalf("单次查询最大 %v 超过 0.5ms", maxD)
	}
}

// TestMemoryLimit 打满两个协议全部端口，Table 自身堆增量不得超过 8MB。
func TestMemoryLimit(t *testing.T) {
	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)

	tb := New()
	for p := 0; p < protoNum; p++ {
		proto := "tcp"
		if p == protoUDP {
			proto = "udp"
		}
		for port := 1; port <= maxPort; port++ {
			if err := tb.Add(Rule{HostPort: port, Container: port, Proto: proto}); err != nil {
				t.Fatalf("添加失败 proto=%s port=%d: %v", proto, port, err)
			}
		}
	}

	runtime.GC()
	var after runtime.MemStats
	runtime.ReadMemStats(&after)

	used := int64(after.HeapAlloc) - int64(before.HeapAlloc)
	const limit = int64(8 * 1024 * 1024)
	t.Logf("打满 %d 条映射后 Table 堆增量 %d 字节 (%.2f KiB)", tb.Len(), used, float64(used)/1024)
	if used > limit {
		t.Fatalf("内存 %d 字节超过 8MB 上限", used)
	}
	if tb.Len() != 2*maxPort {
		t.Fatalf("映射总数应为 %d，实际 %d", 2*maxPort, tb.Len())
	}
}

func BenchmarkLookupHit(b *testing.B) {
	tb := New()
	_ = tb.Add(Rule{HostPort: 8080, Container: 80, Proto: "tcp"})
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, _ = tb.Lookup("tcp", 8080)
	}
}

func BenchmarkLookupMiss(b *testing.B) {
	tb := New()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, _ = tb.Lookup("tcp", 9090)
	}
}

func BenchmarkAddRemoveSteady(b *testing.B) {
	tb := New()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		port := (i % (maxPort - 1)) + 1
		if err := tb.Add(Rule{HostPort: port, Container: 80, Proto: "tcp"}); err != nil {
			_ = tb.Remove("tcp", port)
		}
	}
}
