package pmtu

import (
	"runtime"
	"sync"
	"testing"
	"time"

	"gonet/internal/model"
)

func TestBest(t *testing.T) {
	ps := []Probe{{Size: 1200, OK: true}, {Size: 1500, OK: false}, {Size: 1400, OK: true}}
	if Best(ps) != 1400 {
		t.Fatalf("最大可用应为 1400：%d", Best(ps))
	}
	if !Fits(1400, 1400) || Fits(1500, 1400) {
		t.Fatal("匹配判断不对")
	}
	if Fragments(3000, 1400) != 3 {
		t.Fatalf("分片数应为 3：%d", Fragments(3000, 1400))
	}
	if Fragments(0, 1400) != 0 || Fragments(100, 0) != 0 {
		t.Fatal("边界应返回 0")
	}
}

// 精确收敛：探测结果必须正好等于真实链路 MTU，含上下边界。
func TestDiscoverExact(t *testing.T) {
	for _, mtu := range []int{576, 1000, 1400, 1499, 1500} {
		link := NewSimLink(mtu)
		d, err := NewDiscoverer(MinMTU, MaxMTU)
		if err != nil {
			t.Fatal(err)
		}
		got, err := d.Discover(link)
		if err != nil {
			t.Fatalf("mtu=%d 探测失败：%v", mtu, err)
		}
		if got != mtu {
			t.Fatalf("mtu=%d 探测到 %d，必须正好等于链路值", mtu, got)
		}
		// 二分收敛上限：区间 925 个候选，最多 11 次探测（含地板确认）。
		if n := d.Probes(); n > 11 {
			t.Fatalf("mtu=%d 探测 %d 次，超过二分预算 11", mtu, n)
		}
	}
}

// 链路比地板还小时必须报错，绝不猜一个值发数据。
func TestDiscoverUnusable(t *testing.T) {
	d, err := NewDiscoverer(MinMTU, MaxMTU)
	if err != nil {
		t.Fatal(err)
	}
	mtu, err := d.Discover(NewSimLink(500))
	if err != ErrLinkUnusable {
		t.Fatalf("应报 ErrLinkUnusable：mtu=%d err=%v", mtu, err)
	}
	if confirmed, done := d.Confirmed(); done || confirmed != 0 {
		t.Fatalf("失败后不应有确认值：%d %v", confirmed, done)
	}
}

// 验收主场景：1400 链路，120 个 1500 报文。
// 不做 PMTUD 全丢；做完后按确认 MTU 分段，数据丢弃为 0。
func TestZeroDataLoss(t *testing.T) {
	// 旧行为：不探测，按 1500 硬发。
	naive := NewSimLink(1400)
	for i := 0; i < 120; i++ {
		naive.SendData(1500)
	}
	if naive.Drops() != 120 {
		t.Fatalf("未做 PMTUD 应丢 120 个：%d", naive.Drops())
	}

	// 新行为：先探测再分段发送。
	link := NewSimLink(1400)
	d, _ := NewDiscoverer(MinMTU, MaxMTU)
	mtu, err := d.Discover(link)
	if err != nil || mtu != 1400 {
		t.Fatalf("应收敛到 1400：mtu=%d err=%v", mtu, err)
	}
	for i := 0; i < 120; i++ {
		if n, err := Send(link, mtu, 1500); err != nil || n != 2 {
			t.Fatalf("第 %d 个报文分段发送失败：n=%d err=%v", i, n, err)
		}
	}
	if link.Drops() != 0 {
		t.Fatalf("数据报文丢弃必须为 0：%d", link.Drops())
	}
	// 探测被拒（PTB）是控制面反馈，不是数据丢包。
	if link.PTB() == 0 {
		t.Fatal("1400 链路上理应收到过 PTB 反馈")
	}
}

// 探测耗时 1 秒以内：即便每次探测都有 RTT 延迟，探测次数也撑不起 8 秒。
func TestDiscoverWithinOneSecond(t *testing.T) {
	link := &slowLink{inner: NewSimLink(1400), rtt: 5 * time.Millisecond}
	d, _ := NewDiscoverer(MinMTU, MaxMTU)
	start := time.Now()
	mtu, err := d.Discover(link)
	elapsed := time.Since(start)
	if err != nil || mtu != 1400 {
		t.Fatalf("探测结果错误：mtu=%d err=%v", mtu, err)
	}
	if elapsed >= time.Second {
		t.Fatalf("探测耗时 %v，超过 1 秒", elapsed)
	}
	if d.Probes() > 11 {
		t.Fatalf("探测 %d 次，超过预算", d.Probes())
	}
}

// 并发探测：32 个 goroutine 同时触发，结果一致，且底层只发生一次探测（singleflight）。
func TestConcurrentDiscover(t *testing.T) {
	// 先取单线程基准的 PTB 次数。
	seq := NewSimLink(1400)
	seqD, _ := NewDiscoverer(MinMTU, MaxMTU)
	if mtu, err := seqD.Discover(seq); err != nil || mtu != 1400 {
		t.Fatalf("基准探测失败：%d %v", mtu, err)
	}

	link := NewSimLink(1400)
	d, _ := NewDiscoverer(MinMTU, MaxMTU)
	const n = 32
	start := make(chan struct{})
	var wg sync.WaitGroup
	results := make([]int, n)
	errs := make([]error, n)
	wg.Add(n)
	for i := 0; i < n; i++ {
		go func(i int) {
			defer wg.Done()
			<-start
			results[i], errs[i] = d.Discover(link)
		}(i)
	}
	close(start)
	wg.Wait()

	for i := 0; i < n; i++ {
		if errs[i] != nil || results[i] != 1400 {
			t.Fatalf("goroutine %d 结果不一致：mtu=%d err=%v", i, results[i], errs[i])
		}
	}
	// 合并后链路侧探测流量与单线程完全相同，证明只跑了一次。
	if link.PTB() != seq.PTB() {
		t.Fatalf("并发探测未合并：ptb=%d 基准=%d", link.PTB(), seq.PTB())
	}
	if d.Probes() != seqD.Probes() {
		t.Fatalf("并发探测次数 %d 与单次 %d 不符", d.Probes(), seqD.Probes())
	}
}

// 内存 8MB 以内：整套发现 + 分段发送的常驻增量远低于上限。
func TestMemoryBudget(t *testing.T) {
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)

	link := NewSimLink(1400)
	d, _ := NewDiscoverer(MinMTU, MaxMTU)
	mtu, _ := d.Discover(link)
	for i := 0; i < 120; i++ {
		if _, err := Send(link, mtu, 1500); err != nil {
			t.Fatal(err)
		}
	}
	runtime.GC()
	runtime.ReadMemStats(&after)

	// GC 后存活堆可能下降（有符号增量为负即视为零占用），只设上限。
	used := int64(after.HeapAlloc) - int64(before.HeapAlloc)
	if used >= 8*1024*1024 {
		t.Fatalf("堆增量 %d 字节，超过 8MB", used)
	}
}

// Send 分段边界：整包正好等于 MTU 时只发一段，且必过。
func TestSendBoundary(t *testing.T) {
	link := NewSimLink(1400)
	if n, err := Send(link, 1400, 1400); err != nil || n != 1 {
		t.Fatalf("正好等于 MTU 应整包 1 段：n=%d err=%v", n, err)
	}
	if n, err := Send(link, 1400, 0); err != nil || n != 0 {
		t.Fatalf("空载荷应 0 段：n=%d err=%v", n, err)
	}
	if _, err := Send(link, 0, 100); err != model.ErrBadOption {
		t.Fatalf("非法 MTU 应报 ErrBadOption：%v", err)
	}
	if link.Drops() != 0 {
		t.Fatalf("边界发送不应丢包：%d", link.Drops())
	}

	// MTU 虚高（探测结果被污染）时 Send 必须拒绝硬发，而不是制造丢包。
	if _, err := Send(NewSimLink(1000), 1400, 2000); err != ErrLinkUnusable {
		t.Fatalf("分段过不去应报错：%v", err)
	}
}

func TestNewDiscovererBadArgs(t *testing.T) {
	if _, err := NewDiscoverer(0, 1500); err != model.ErrBadOption {
		t.Fatalf("非法 floor 应报错：%v", err)
	}
	if _, err := NewDiscoverer(1500, 576); err != model.ErrBadOption {
		t.Fatalf("倒挂区间应报错：%v", err)
	}
}

// slowLink 给每次探测加固定 RTT，模拟真实链路时延。
type slowLink struct {
	inner *SimLink
	rtt   time.Duration
}

func (s *slowLink) Probe(size int) bool {
	time.Sleep(s.rtt)
	return s.inner.Probe(size)
}

func (s *slowLink) Pass(size int) bool { return s.inner.Pass(size) }
