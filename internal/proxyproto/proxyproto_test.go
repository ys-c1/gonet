package proxyproto

import (
	"fmt"
	"runtime"
	"sync"
	"testing"
	"time"

	"gonet/internal/model"
)

func TestParse(t *testing.T) {
	h, err := Parse("PROXY TCP4 1.2.3.4 5.6.7.8 1234 80")
	if err != nil || h.SrcPort != 1234 || h.DstPort != 80 {
		t.Fatalf("解析不对：%+v %v", h, err)
	}
	if _, err := Parse("PROXY TCP4 1.2.3.4 5.6.7.8 0 80"); err != model.ErrBadOption {
		t.Fatal("端口为 0 应报错")
	}
	if _, err := Parse("GET / HTTP/1.1"); err != model.ErrBadOption {
		t.Fatal("非代理头应报错")
	}
}

// TestParseRejectsInvalidPort 覆盖所有非法端口形态：
// 0、越界、负号/加号、非数字、前导/内嵌空白，以及会让 int 回绕的溢出值。
func TestParseRejectsInvalidPort(t *testing.T) {
	bad := []string{
		// 0 与越界
		"PROXY TCP4 1.2.3.4 5.6.7.8 0 80",
		"PROXY TCP4 1.2.3.4 5.6.7.8 80 0",
		"PROXY TCP4 1.2.3.4 5.6.7.8 65536 80",
		"PROXY TCP4 1.2.3.4 5.6.7.8 80 65536",
		"PROXY TCP4 1.2.3.4 5.6.7.8 9999999999 80",
		// 溢出回绕：旧实现会把这类值折叠成 1/80 等合法端口而放行。
		"PROXY TCP4 1.2.3.4 5.6.7.8 18446744073709551617 80", // 2^64+1 -> 1
		"PROXY TCP4 1.2.3.4 5.6.7.8 18446744073709551696 80", // 2^64+80 -> 80
		"PROXY TCP4 1.2.3.4 5.6.7.8 80 18446744073709551697", // 2^64+81 -> 81
		"PROXY TCP4 1.2.3.4 5.6.7.8 36893488147419103233 80", // 2^65+1 -> 1
		"PROXY TCP4 1.2.3.4 5.6.7.8 999999999999999999999999999999 80",
		// 符号与非数字
		"PROXY TCP4 1.2.3.4 5.6.7.8 -80 80",
		"PROXY TCP4 1.2.3.4 5.6.7.8 +80 80",
		"PROXY TCP4 1.2.3.4 5.6.7.8 8o 80",
		"PROXY TCP4 1.2.3.4 5.6.7.8 0x50 80",
		"PROXY TCP4 1.2.3.4 5.6.7.8  80 80",
		// 缺列：旧实现会把空列折叠，导致 5 列头被当成合法 6 列。
		"PROXY TCP4 1.2.3.4 5.6.7.8 80",
		"PROXY TCP4 1.2.3.4 5.6.7.8",
		"PROXY TCP4 1.2.3.4 5.6.7.8 80 80 80",
		"PROXY TCP4 1.2.3.4 5.6.7.8 80   80",
		"PROXY  TCP4 1.2.3.4 5.6.7.8 80 80",
	}
	for _, line := range bad {
		h, err := Parse(line)
		if err != model.ErrBadOption {
			t.Errorf("%q 应被拒绝，得到 %+v err=%v", line, h, err)
			continue
		}
		if h != (Header{}) {
			t.Errorf("%q 被拒时不应返回部分结果：%+v", line, h)
		}
	}
}

// TestParseMissingColumnBoundary 聚焦“缺一列”边界：少任何一列都必须拒绝，
// 而完整 6 列在相邻行宽下仍应正常解析。
func TestParseMissingColumnBoundary(t *testing.T) {
	full := []string{"PROXY", "TCP4", "1.2.3.4", "5.6.7.8", "1234", "80"}
	valid := "PROXY TCP4 1.2.3.4 5.6.7.8 1234 80"
	if _, err := Parse(valid); err != nil {
		t.Fatalf("完整头应合法：%v", err)
	}
	for drop := 0; drop < len(full); drop++ {
		line := ""
		for i, f := range full {
			if i == drop {
				continue
			}
			if line != "" {
				line += " "
			}
			line += f
		}
		if _, err := Parse(line); err != model.ErrBadOption {
			t.Errorf("缺少第 %d 列(%q) 应被拒绝：%q", drop, full[drop], line)
		}
	}
	// 缺列后若用空格补齐，仍应被拒绝：不允许空列折叠成合法头。
	withGap := "PROXY TCP4 1.2.3.4 5.6.7.8  80"
	if _, err := Parse(withGap); err != model.ErrBadOption {
		t.Errorf("空列不应被折叠：%q", withGap)
	}
}

func TestParseBoundaries(t *testing.T) {
	ok := []struct {
		line string
		sp   int
		dp   int
	}{
		{"PROXY TCP4 1.2.3.4 5.6.7.8 1 65535", 1, 65535},
		{"PROXY TCP4 1.2.3.4 5.6.7.8 65535 1", 65535, 1},
		{"PROXY TCP4 1.2.3.4 5.6.7.8 00080 080", 80, 80},
		{"PROXY TCP4 1.2.3.4 5.6.7.8 1234 80\r\n", 1234, 80},
		{"PROXY TCP4 1.2.3.4 5.6.7.8 1234 80\n", 1234, 80},
	}
	for _, c := range ok {
		h, err := Parse(c.line)
		if err != nil || h.SrcPort != c.sp || h.DstPort != c.dp {
			t.Errorf("%q => %+v %v，期望端口 %d/%d", c.line, h, err, c.sp, c.dp)
		}
	}
}

// backendOf 模拟按目的端口选后端：每条错误或越界的端口都会把请求送到错误后端。
func backendOf(h Header) string {
	switch {
	case h.DstPort == 443:
		return "tls"
	case h.DstPort == 80:
		return "http"
	case h.DstPort == 8080:
		return "api"
	default:
		return "unknown"
	}
}

// TestNoMisroutedRequests 用 120 条合法 + 120 条非法请求验证：
// 非法端口全部被拒，错误路由数为 0。
func TestNoMisroutedRequests(t *testing.T) {
	valid := []string{
		"PROXY TCP4 10.0.0.1 10.0.0.10 50001 443",
		"PROXY TCP4 10.0.0.2 10.0.0.10 50002 80",
		"PROXY TCP4 10.0.0.3 10.0.0.10 50003 8080",
	}
	want := []string{"tls", "http", "api"}

	invalid := []string{
		"PROXY TCP4 10.0.0.9 10.0.0.10 0 443",
		"PROXY TCP4 10.0.0.9 10.0.0.10 443 0",
		"PROXY TCP4 10.0.0.9 10.0.0.10 65536 443",
		"PROXY TCP4 10.0.0.9 10.0.0.10 18446744073709551617 443", // 回绕成 1
		"PROXY TCP4 10.0.0.9 10.0.0.10 443",                      // 缺一列
		"PROXY TCP4 10.0.0.9 10.0.0.10 -1 443",
		"PROXY TCP4 10.0.0.9 10.0.0.10 1x 443",
		"PROXY TCP4 10.0.0.9 10.0.0.10 443 65536",
	}

	accepted, rejected, misrouted := 0, 0, 0
	for i := 0; i < 120; i++ {
		line := valid[i%len(valid)]
		h, err := Parse(line)
		if err != nil {
			t.Fatalf("合法请求被拒：%q %v", line, err)
		}
		accepted++
		if got, exp := backendOf(h), want[i%len(want)]; got != exp {
			misrouted++
			t.Errorf("请求被路由到 %s，期望 %s：%q", got, exp, line)
		}

		badLine := invalid[i%len(invalid)]
		if h, err := Parse(badLine); err != model.ErrBadOption {
			misrouted++
			t.Errorf("非法请求未被拒，路由到 %s：%q => %+v", backendOf(h), badLine, h)
		} else {
			rejected++
		}
	}
	if accepted != 120 || rejected != 120 {
		t.Fatalf("计数不对：accepted=%d rejected=%d", accepted, rejected)
	}
	if misrouted != 0 {
		t.Fatalf("错误路由应为 0，实际 %d", misrouted)
	}
}

// TestConcurrentParse 并发解析同一批头，结果必须与单线程一致。
func TestConcurrentParse(t *testing.T) {
	lines := []string{
		"PROXY TCP4 1.2.3.4 5.6.7.8 1234 80",
		"PROXY TCP4 9.8.7.6 6.5.4.3 65535 443",
		"PROXY TCP4 1.2.3.4 5.6.7.8 0 80",
		"PROXY TCP4 1.2.3.4 5.6.7.8 65536 80",
		"PROXY TCP4 1.2.3.4 5.6.7.8 80",
		"PROXY TCP4 1.2.3.4 5.6.7.8 18446744073709551617 80",
	}
	expected := make([]Header, len(lines))
	expectedErr := make([]error, len(lines))
	for i, l := range lines {
		expected[i], expectedErr[i] = Parse(l)
	}

	const workers = 16
	const rounds = 500
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for r := 0; r < rounds; r++ {
				for i, l := range lines {
					h, err := Parse(l)
					if h != expected[i] || err != expectedErr[i] {
						select {
						case errs <- fmt.Errorf("并发结果不一致 %q: %+v/%v != %+v/%v", l, h, err, expected[i], expectedErr[i]):
						default:
						}
						return
					}
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	if err := <-errs; err != nil {
		t.Fatal(err)
	}
}

// TestParseLatencyAndMemory 校验验收口径：单次解析 < 0.05ms 且零分配；
// 100 万次累计分配 < 4MB。
func TestParseLatencyAndMemory(t *testing.T) {
	line := "PROXY TCP4 192.168.1.10 10.0.0.5 54321 443"

	if allocs := testing.AllocsPerRun(10000, func() { Parse(line) }); allocs != 0 {
		t.Fatalf("解析应有 0 次分配，实际 %.1f", allocs)
	}

	const n = 100000
	start := time.Now()
	for i := 0; i < n; i++ {
		if _, err := Parse(line); err != nil {
			t.Fatal(err)
		}
	}
	perOp := time.Since(start) / n
	if perOp > 50*time.Microsecond {
		t.Fatalf("单次解析 %v，超过 0.05ms", perOp)
	}

	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	for i := 0; i < 1000000; i++ {
		Parse(line)
	}
	runtime.ReadMemStats(&after)
	allocated := after.TotalAlloc - before.TotalAlloc
	if allocated > 4<<20 {
		t.Fatalf("100 万次解析分配 %d 字节，超过 4MB", allocated)
	}
	t.Logf("单次解析 %v，100 万次分配 %d 字节", perOp, allocated)
}

func BenchmarkParse(b *testing.B) {
	line := "PROXY TCP4 192.168.1.10 10.0.0.5 54321 443"
	b.ReportAllocs()
	b.SetBytes(int64(len(line)))
	for i := 0; i < b.N; i++ {
		if _, err := Parse(line); err != nil {
			b.Fatal(err)
		}
	}
}
