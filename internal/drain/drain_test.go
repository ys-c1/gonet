package drain

import (
	"runtime"
	"sync"
	"testing"
	"time"

	"gonet/internal/model"
)

// fakeClock 是可手动推进的虚拟时钟。
type fakeClock struct{ t int64 }

func (f *fakeClock) now() int64 { return f.t }

func TestPlan(t *testing.T) {
	cs := []Conn{{ID: 1, Active: true}, {ID: 2}, {ID: 3, Active: true}}
	got, err := Plan(cs, 5000)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 3 || got[0] != 2 {
		t.Fatalf("应先排空空闲连接：%v", got)
	}
	if !MustForce(5000, 5000) || MustForce(100, 5000) {
		t.Fatal("超时判断不对")
	}
	if _, err := Plan(cs, -1); err != model.ErrBadOption {
		t.Fatal("负超时应报错")
	}
}

// 验收口径：停机期间失败请求为 0、排空 15 秒以内、未结束连接为 0。
// 300 个在途请求在 8 秒时全部正常结束，宽限期 15 秒。
func TestGracefulDrain300(t *testing.T) {
	clk := &fakeClock{}
	d, err := New(Config{MaxConns: 400, GraceMS: 15000, Now: clk.now})
	if err != nil {
		t.Fatal(err)
	}

	ids := make([]int, 300)
	for i := range ids {
		ids[i], err = d.Acquire()
		if err != nil {
			t.Fatalf("停机前接入不应失败：%v", err)
		}
	}

	// t=0 开始停机：活跃连接必须全部保留，一条都不能先断。
	d.ShutdownStep()
	if d.Len() != 300 || d.Active() != 300 {
		t.Fatalf("停机瞬间不得断开活跃连接：len=%d active=%d", d.Len(), d.Active())
	}
	if _, err := d.Acquire(); err != model.ErrClosed {
		t.Fatalf("停机后新连接应被拒绝：%v", err)
	}

	// t=8s：300 个请求全部正常处理完并关闭连接。
	clk.t = 8000
	for _, id := range ids {
		d.Release(id)
		d.Close(id)
	}
	r := d.ShutdownStep()
	if !func() bool {
		d.mu.Lock()
		defer d.mu.Unlock()
		return d.done
	}() {
		t.Fatal("连接归零后停机应立即完成，不必等满宽限期")
	}
	if r.ForceClosed != 0 {
		t.Fatalf("失败请求应为 0，强制断开数：%d", r.ForceClosed)
	}
	if r.Completed != 300 {
		t.Fatalf("正常结束应为 300：%d", r.Completed)
	}
	if r.ElapsedMS > 15000 {
		t.Fatalf("排空应在 15 秒内，实际 %dms", r.ElapsedMS)
	}
	if d.Len() != 0 {
		t.Fatalf("未结束连接应为 0：%d", d.Len())
	}
	if r.Rejected != 1 {
		t.Fatalf("停机后拒绝计数应为 1：%d", r.Rejected)
	}
}

// 验收口径：放宽到 90 秒后仍有 40 条连接没结束——这 40 条必须在宽限期到点
// 时强制断开且逐条计数，其余 260 条正常结束。
func TestForceCloseCounted(t *testing.T) {
	clk := &fakeClock{}
	d, _ := New(Config{MaxConns: 400, GraceMS: 90000, Now: clk.now})

	ids := make([]int, 300)
	for i := range ids {
		ids[i], _ = d.Acquire()
	}
	d.ShutdownStep()

	// t=20s：260 条正常结束，40 条卡住。
	clk.t = 20000
	for _, id := range ids[:260] {
		d.Release(id)
		d.Close(id)
	}
	r := d.ShutdownStep()
	if r.ForceClosed != 0 || d.Len() != 40 {
		t.Fatalf("宽限期内不得强制断开：forced=%d len=%d", r.ForceClosed, d.Len())
	}

	// 没到点就推进多少次都不能断。
	clk.t = 89999
	r = d.ShutdownStep()
	if r.ForceClosed != 0 || d.Len() != 40 {
		t.Fatalf("未到宽限期不得断开：forced=%d len=%d", r.ForceClosed, d.Len())
	}

	// t=90s：40 条强制断开。
	clk.t = 90000
	r = d.ShutdownStep()
	if r.ForceClosed != 40 {
		t.Fatalf("应强制断开 40 条：%d", r.ForceClosed)
	}
	if r.Completed != 260 {
		t.Fatalf("正常结束应为 260：%d", r.Completed)
	}
	if d.Len() != 0 || d.Active() != 0 {
		t.Fatalf("停机后残留连接应为 0：len=%d active=%d", d.Len(), d.Active())
	}

	// 结果快照幂等：重复调用拿到完全一致的统计。
	r2 := d.ShutdownStep()
	if r != r2 {
		t.Fatalf("重复停机结果应一致：%+v != %+v", r, r2)
	}
}

// 停机第一阶段立即清退空闲连接，活跃连接保留。
func TestIdleClosedFirst(t *testing.T) {
	clk := &fakeClock{}
	d, _ := New(Config{MaxConns: 10, GraceMS: 5000, Now: clk.now})

	a, _ := d.Acquire()
	b, _ := d.Acquire()
	c, _ := d.Acquire()
	d.Release(b) // b 回到空闲态

	r := d.ShutdownStep()
	if d.Len() != 2 || d.Active() != 2 {
		t.Fatalf("空闲连接应立即清退，活跃保留：len=%d active=%d", d.Len(), d.Active())
	}
	if r.Completed != 1 {
		t.Fatalf("清退的空闲连接计入正常结束：%d", r.Completed)
	}

	d.Release(a)
	d.Close(a)
	d.Release(c)
	d.Close(c)
	r = d.ShutdownStep()
	if r.ForceClosed != 0 || d.Len() != 0 {
		t.Fatalf("应全部正常结束：forced=%d len=%d", r.ForceClosed, d.Len())
	}
}

// 边界：连接为 0 时停机立即完成，不阻塞、不误计。
func TestZeroConnBoundary(t *testing.T) {
	clk := &fakeClock{}
	d, _ := New(Config{MaxConns: 10, GraceMS: 15000, Now: clk.now})

	r := d.ShutdownStep()
	if r.ForceClosed != 0 || r.Completed != 0 || r.ElapsedMS != 0 {
		t.Fatalf("零连接停机应立即完成且统计为零：%+v", r)
	}
	if d.Len() != 0 || !d.ShuttingDown() {
		t.Fatal("停机状态不对")
	}
	// 再调 Shutdown（阻塞版）也应立刻返回同一结果。
	if got := d.Shutdown(); got != r {
		t.Fatalf("重复停机结果应一致：%+v != %+v", got, r)
	}
}

// 边界：连接打满时不退化——打满返回 ErrFull，停机后拒绝接入优先，
// 打满状态下的停机仍能把连接排空到 0 且不误伤。
func TestFullConnBoundary(t *testing.T) {
	clk := &fakeClock{}
	d, _ := New(Config{MaxConns: 50, GraceMS: 1000, Now: clk.now})

	for i := 0; i < 50; i++ {
		if _, err := d.Acquire(); err != nil {
			t.Fatalf("容量内接入失败：%v", err)
		}
	}
	if _, err := d.Acquire(); err != model.ErrFull {
		t.Fatalf("打满应返回 ErrFull：%v", err)
	}

	d.ShutdownStep()
	if _, err := d.Acquire(); err != model.ErrClosed {
		t.Fatalf("停机后应拒绝接入而非 ErrFull：%v", err)
	}
	if d.Len() != 50 || d.Active() != 50 {
		t.Fatalf("打满状态下活跃连接也必须全部保留：len=%d", d.Len())
	}

	for id := 1; id <= 50; id++ {
		d.Release(id)
		d.Close(id)
	}
	r := d.ShutdownStep()
	if r.ForceClosed != 0 || r.Completed != 50 || d.Len() != 0 {
		t.Fatalf("打满边界排空结果不对：%+v len=%d", r, d.Len())
	}
	if d.Rejected() != 1 {
		t.Fatalf("拒绝计数不对：%d", d.Rejected())
	}

	// 未知/重复关闭是空操作，不能把计数弄乱。
	d.Close(999)
	d.Release(1)
	if d.Len() != 0 {
		t.Fatal("无效关闭不应产生连接")
	}
}

// 验收口径：并发停机观测到的断开数一致（真实 goroutine + 真实时钟，-race 下跑）。
func TestConcurrentShutdown(t *testing.T) {
	before := runtime.NumGoroutine()
	d, err := New(Config{MaxConns: 100, GraceMS: 200}) // 真实时钟
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 20; i++ {
		if _, err := d.Acquire(); err != nil {
			t.Fatal(err)
		}
	}

	const n = 8
	results := make([]Result, n)
	var wg sync.WaitGroup
	for g := 0; g < n; g++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			results[i] = d.Shutdown()
		}(g)
	}

	// 停机进行中持续尝试接入，全部应被拒绝并计数。
	// 必须先确认停机已开始，否则窗口内的 Acquire 会成功接入，污染计数。
	stop := make(chan struct{})
	var rejectWG sync.WaitGroup
	rejectWG.Add(1)
	go func() {
		defer rejectWG.Done()
		for !d.ShuttingDown() {
			runtime.Gosched()
		}
		for {
			select {
			case <-stop:
				return
			default:
				_, _ = d.Acquire()
			}
		}
	}()

	time.Sleep(30 * time.Millisecond)
	// 15 条正常结束，5 条留到宽限期被强制断开。
	for id := 1; id <= 15; id++ {
		d.Release(id)
		d.Close(id)
	}

	wg.Wait()
	close(stop)
	rejectWG.Wait()

	for i := 1; i < n; i++ {
		if results[i] != results[0] {
			t.Fatalf("并发停机结果必须一致：[%d]=%+v [%d]=%+v", 0, results[0], i, results[i])
		}
	}
	r := results[0]
	if r.ForceClosed != 5 {
		t.Fatalf("强制断开应为 5：%d", r.ForceClosed)
	}
	if r.Completed != 15 {
		t.Fatalf("正常结束应为 15：%d", r.Completed)
	}
	// 守恒：每条连接要么正常结束、要么被强制断开，总数必须等于初始接入数。
	if r.Completed+r.ForceClosed != 20 {
		t.Fatalf("连接不守恒：completed=%d forced=%d", r.Completed, r.ForceClosed)
	}
	if d.Len() != 0 || d.Active() != 0 {
		t.Fatalf("残留连接应为 0：len=%d", d.Len())
	}
	if r.ElapsedMS < 190 {
		t.Fatalf("宽限期未到不应提前强制断开：%dms", r.ElapsedMS)
	}
	if d.Rejected() == 0 {
		t.Fatal("停机期间的接入拒绝应有计数")
	}

	// 不泄漏 goroutine（ticker 与等待者都应随 Shutdown 返回而退出）。
	deadline := time.Now().Add(2 * time.Second)
	for runtime.NumGoroutine() > before && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if got := runtime.NumGoroutine(); got > before {
		t.Fatalf("goroutine 泄漏：before=%d after=%d", before, got)
	}
}

// 阻塞版 Shutdown 在连接提前结束时应提早返回，不等满宽限期。
func TestShutdownReturnsEarly(t *testing.T) {
	d, _ := New(Config{MaxConns: 10, GraceMS: 500})
	id, _ := d.Acquire()
	go func() {
		time.Sleep(30 * time.Millisecond)
		d.Release(id)
		d.Close(id)
	}()
	start := time.Now()
	r := d.Shutdown()
	if r.ForceClosed != 0 || r.Completed != 1 {
		t.Fatalf("应正常结束：%+v", r)
	}
	if time.Since(start) >= 400*time.Millisecond {
		t.Fatal("连接已全部结束，不应等满宽限期")
	}
}

// 验收口径：内存 32MB 以内（万级连接的跟踪开销）。
func TestMemoryBound(t *testing.T) {
	runtime.GC()
	var m1 runtime.MemStats
	runtime.ReadMemStats(&m1)

	clk := &fakeClock{}
	d, _ := New(Config{MaxConns: 10000, GraceMS: 1000, Now: clk.now})
	for i := 0; i < 10000; i++ {
		if _, err := d.Acquire(); err != nil {
			t.Fatal(err)
		}
	}

	runtime.GC()
	var m2 runtime.MemStats
	runtime.ReadMemStats(&m2)
	if used := int64(m2.HeapAlloc) - int64(m1.HeapAlloc); used > 32<<20 {
		t.Fatalf("万级连接跟踪占用 %d 字节，超过 32MB", used)
	}

	// 规模下功能不退化：全部留到宽限期强制断开，计数精确、残留为 0。
	d.ShutdownStep()
	clk.t = 1000
	r := d.ShutdownStep()
	if r.ForceClosed != 10000 || d.Len() != 0 {
		t.Fatalf("万级连接强制断开不对：forced=%d len=%d", r.ForceClosed, d.Len())
	}
}

func TestBadConfig(t *testing.T) {
	if _, err := New(Config{MaxConns: 0, GraceMS: 100}); err != model.ErrBadOption {
		t.Fatal("零上限应报错")
	}
	if _, err := New(Config{MaxConns: 10, GraceMS: -1}); err != model.ErrBadOption {
		t.Fatal("负宽限期应报错")
	}
}

// 先轮询 ShutdownStep 再阻塞等待 Shutdown：定时器必须在 Shutdown 里补上，
// 否则没有连接事件时会永久等待（没有这个补建逻辑时本测试会超时挂死）。
func TestStepThenBlockingShutdown(t *testing.T) {
	d, _ := New(Config{MaxConns: 10, GraceMS: 60})
	id, _ := d.Acquire() // 故意不结束，只能等宽限期强制断开

	if r := d.ShutdownStep(); r.ForceClosed != 0 {
		t.Fatalf("首次 Step 只应进入停机：%+v", r)
	}

	done := make(chan Result, 1)
	go func() { done <- d.Shutdown() }()
	select {
	case r := <-done:
		if r.ForceClosed != 1 || d.Len() != 0 {
			t.Fatalf("应由宽限期定时器收尾：%+v len=%d", r, d.Len())
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Step 后再阻塞等待发生死锁")
	}

	// 收尾后再对残留连接做无效操作也不会乱计数。
	d.Release(id)
	d.Close(id)
	if r := d.ShutdownStep(); r.ForceClosed != 1 {
		t.Fatalf("结果应保持不变：%+v", r)
	}
}

// 大宽限期（1 小时）下连接提前结束：Shutdown 必须立即返回，定时器被 Stop，
// 不留下挂一个小时的 goroutine。
func TestLongGraceNoTimerLeak(t *testing.T) {
	before := runtime.NumGoroutine()
	d, _ := New(Config{MaxConns: 10, GraceMS: 3600_000})
	id, _ := d.Acquire()
	go func() {
		time.Sleep(20 * time.Millisecond)
		d.Release(id)
		d.Close(id)
	}()

	start := time.Now()
	r := d.Shutdown()
	if time.Since(start) > time.Second {
		t.Fatal("提前排空不应被 1 小时宽限期拖住")
	}
	if r.ForceClosed != 0 || r.Completed != 1 {
		t.Fatalf("应正常结束：%+v", r)
	}

	deadline := time.Now().Add(2 * time.Second)
	for runtime.NumGoroutine() > before && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if got := runtime.NumGoroutine(); got > before {
		t.Fatalf("定时器 goroutine 泄漏：before=%d after=%d", before, got)
	}
}
