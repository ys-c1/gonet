package tcpwindow

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"gonet/internal/model"
)

// 本文件是题面全部硬性要求的回归验收：
//   - 事故复现：60B 窗口发出 120B、3 次重传、8 次溢出（naive 对照）；
//   - 修复流水线：发送不超窗、重传 0、溢出 0、有效速率 >=60MB/s、记账内存 <=32MiB；
//   - 60B 极小窗口端到端正确；
//   - 并发发送窗口计数一致（-race 下运行）；
//   - 零窗口边界长期开合不退化、不泄漏。

func waitForCondition(t *testing.T, timeout time.Duration, fn func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if fn() {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("等待条件超时：%s", msg)
}

// TestIncidentReplay 复现题面事故，并证明同一个 120B 发送在 60B 窗口下
// 会被修复后的控制器当场拒绝/截断，而旧逻辑照发。
func TestIncidentReplay(t *testing.T) {
	naive := RunNaiveIncident()
	t.Logf("事故复现：headline send=%d window=%d oversend=%d retrans=%d overflow=%d dropped=%d wire=%d",
		naive.HeadlineSendBytes, naive.HeadlineWindowBytes, naive.OversentBytes,
		naive.Retransmissions, naive.OverflowEvents, naive.OverflowDroppedBytes, naive.TotalWireBytes)
	t.Logf("朴素停等路径实测有效速率：%.2f MB/s（题面观测约 12MB/s，链路 90MB/s）",
		naive.StopWaitGoodputMBps)

	if !naive.IncidentFidelity {
		t.Fatalf("事故复现计数与题面不符：%+v", naive)
	}
	if naive.StopWaitGoodputMBps >= GoodputGateMBps {
		t.Fatalf("朴素停等对照不应达到 60MB/s：%.2f", naive.StopWaitGoodputMBps)
	}

	// 修复后的控制器：60B 窗口、在途 0 时，120B 严格预留必须被拒。
	c, err := NewController(60, 60)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Reserve(120); !errors.Is(err, model.ErrFull) {
		t.Fatalf("120B 发送在 60B 窗口下应返回 ErrFull，实际 %v", err)
	}
	if g := c.Grant(120); g != 60 {
		t.Fatalf("非阻塞授予应只给 60B（窗口上限），实际 %d", g)
	}
	if c.InFlight() != 60 || c.Window() != 60 {
		t.Fatalf("记账异常：flight=%d window=%d", c.InFlight(), c.Window())
	}
	// 窗口只有 60 时，WaitGrant(120) 也只能拿到 60，剩余字节下一轮再发。
	c2, _ := NewController(60, 60)
	g, err := c2.WaitGrant(120)
	if err != nil || g != 60 {
		t.Fatalf("WaitGrant 应截断到 60：g=%d err=%v", g, err)
	}
}

// TestPipelineAcceptance 以题面阈值跑完整窗口流水线（24MiB，90MB/s 建模链路），
// 逐门断言。这是 `go test ./...` 中最核心的验收测试。
func TestPipelineAcceptance(t *testing.T) {
	cfg := DefaultPipelineConfig()
	cfg.TotalBytes = 24 << 20
	cfg.LinkRateMBps = 90
	rep := RunPipeline(cfg)
	if rep.Err != "" {
		t.Fatalf("流水线构造失败：%s", rep.Err)
	}
	m := rep.Metrics
	t.Logf("验收流水线：%dMiB 用时 %.0fms，有效速率 %.2f MB/s（%.2f MiB/s）",
		cfg.TotalBytes>>20, m.DurationMS, m.GoodputMBps, m.GoodputMiBps)
	t.Logf("sent=%d arrived=%d delivered=%d segments=%d overflowEvt=%d overflowBytes=%d retrans=%d mismatch=%d",
		m.SentBytes, m.ArrivedBytes, m.DeliveredBytes, m.Segments,
		m.OverflowEvents, m.OverflowBytes, m.Retransmits, m.ContentMismatch)
	t.Logf("窗口：maxWindow=%d maxFlight=%d violations=%d zeroWaits=%d accounted=%dB(%.2fMiB)",
		m.MaxWindow, m.MaxInFlight, m.WindowViolations, m.ZeroWindowWaits,
		m.AccountedBytes, float64(m.AccountedBytes)/(1<<20))

	for name, ok := range rep.Gates {
		t.Logf("门 %-38s %s", name, map[bool]string{true: "PASS", false: "FAIL"}[ok])
		if !ok {
			t.Errorf("验收门未通过：%s", name)
		}
	}
	if !rep.Pass {
		t.Fatal("流水线验收存在失败门")
	}
	if m.GoodputMBps < GoodputGateMBps {
		t.Fatalf("有效速率 %.2f < %.0f MB/s", m.GoodputMBps, GoodputGateMBps)
	}
}

// TestPipelineUnthrottledPeak 不限速时流水线自身应远高于 60MB/s，
// 证明 12MB/s 是旧架构（逐字节+停等+无窗口流水线）造成的，而非 Go/机器极限。
func TestPipelineUnthrottledPeak(t *testing.T) {
	cfg := DefaultPipelineConfig()
	cfg.TotalBytes = 32 << 20
	cfg.LinkRateMBps = 0
	rep := RunPipeline(cfg)
	if !rep.Gates[GateAllBytesDelivered] || !rep.Gates[GateContentExact] ||
		!rep.Gates[GateZeroOverflow] || !rep.Gates[GateWindowIdentity] {
		t.Fatalf("裸机流水线正确性门失败：%+v", rep.Gates)
	}
	t.Logf("不限速峰值有效速率 %.1f MB/s（%.1f MiB/s）", rep.Metrics.GoodputMBps, rep.Metrics.GoodputMiBps)
	if rep.Metrics.GoodputMBps < 100 {
		t.Fatalf("流水线自身吞吐过低：%.1f MB/s", rep.Metrics.GoodputMBps)
	}
}

// TestTinyWindowEndToEnd 用题面的 60 字节窗口/缓存跑完整端到端传输：
// 段被截断成 60B 一块、靠 ACK+窗口更新逐块推进，必须零溢出、零违规、内容全对。
func TestTinyWindowEndToEnd(t *testing.T) {
	cfg := PipelineConfig{
		TotalBytes:    4096,
		CongWin:       60,
		RecvBuffer:    60,
		Segment:       MaxSegment, // 远大于窗口，验证按 Available 截断
		QueueSegs:     4,
		LinkRateMBps:  0,
		DrainChunk:    64,
		VerifyPattern: true,
	}
	rep := RunPipeline(cfg)
	if rep.Err != "" {
		t.Fatal(rep.Err)
	}
	m := rep.Metrics
	t.Logf("60B 窗口端到端：segments=%d sent=%d delivered=%d overflow=%d violations=%d mismatch=%d",
		m.Segments, m.SentBytes, m.DeliveredBytes, m.OverflowEvents, m.WindowViolations, m.ContentMismatch)
	if m.Segments < 4096/60 {
		t.Fatalf("应被切成至少 %d 个小端，实际 %d", 4096/60+1, m.Segments)
	}
	for _, name := range []string{
		GateSentWithinWindow, GateAllBytesDelivered, GateContentExact,
		GateZeroRetransmit, GateZeroOverflow, GateWindowIdentity,
	} {
		if !rep.Gates[name] {
			t.Fatalf("60B 窗口场景门失败：%s（metrics=%+v）", name, m)
		}
	}
}

// TestConcurrentWindowAccounting 并发发送共享窗口：计数必须始终一致。
func TestConcurrentWindowAccounting(t *testing.T) {
	rep := RunConcurrencyStress(ConcurrencyConfig{
		Workers:        8,
		BytesPerWorker: 64 << 10,
		Window:         1 << 16,
		Chunk:          4 << 10,
	})
	t.Logf("并发：workers=%d total=%d reserved=%d acked=%d finalFlight=%d maxFlight=%d waitBlocks=%d sampledViolations=%d controllerViolations=%d %.2fms",
		rep.Config.Workers, rep.TotalBytes, rep.ReservedBytes, rep.AckedBytes,
		rep.FinalInFlight, rep.MaxInFlight, rep.WaitBlocks,
		rep.SampledViolations, rep.ControllerViolations, rep.DurationMS)
	for name, ok := range rep.Gates {
		t.Logf("并发门 %-32s %s", name, map[bool]string{true: "PASS", false: "FAIL"}[ok])
		if !ok {
			t.Errorf("并发门失败：%s", name)
		}
	}
	if !rep.Pass {
		t.Fatal("并发窗口计数不一致")
	}
}

// TestConcurrentReserveContention 用严格 Reserve + 快速 Ack 制造高竞争，
// 大量 ErrFull 是正确背压；任何超窗/负在途都算失败。
func TestConcurrentReserveContention(t *testing.T) {
	const window = 256
	c, err := NewController(window, window)
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	var okCount, fullCount int64
	for g := 0; g < 32; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 2000; i++ {
				if err := c.Reserve(1); err == nil {
					atomic.AddInt64(&okCount, 1)
					// 立即归还，制造 Reserve/Ack 交错竞争。
					c.Ack(1)
				} else if errors.Is(err, model.ErrFull) {
					atomic.AddInt64(&fullCount, 1)
				} else {
					t.Errorf("意外错误：%v", err)
					return
				}
				s := c.Snapshot()
				if s.InFlight < 0 || s.InFlight > s.Window {
					t.Errorf("窗口越界：flight=%d window=%d", s.InFlight, s.Window)
					return
				}
			}
		}()
	}
	wg.Wait()
	snap := c.Snapshot()
	if snap.InFlight != 0 {
		t.Fatalf("全部 Ack 后在途应为 0：%d", snap.InFlight)
	}
	if snap.Violations != 0 {
		t.Fatalf("控制器记录到不变量破坏：%d", snap.Violations)
	}
	t.Logf("严格 Reserve 竞争：成功=%d 背压 ErrFull=%d（窗口=%d）", okCount, fullCount, window)
}

// TestZeroWindowSoak 小规模但完整的零窗口开合长稳。
func TestZeroWindowSoak(t *testing.T) {
	rep := RunZeroWindowSoak(SoakConfig{Cycles: 40, RingBytes: 64 << 10, Chunk: 8 << 10})
	t.Logf("零窗口长稳：cycles=%d/%d zeroReached=%d delivered=%d/%d mismatch=%d overflow=%d viol=%d",
		rep.CompletedCycles, rep.Config.Cycles, rep.ZeroReachedCycles,
		rep.DeliveredBytes, rep.TotalBytes, rep.Mismatches, rep.OverflowEvents, rep.WindowViolations)
	t.Logf("恢复时延中位：前1/3=%.3fms 后1/3=%.3fms 退化比=%.2f max=%.3fms",
		rep.FirstThirdMedianMS, rep.LastThirdMedianMS, rep.DegradationRatio, rep.MaxRecoveryMS)
	t.Logf("goroutine %d→%d（增长 %d）；Heap %.2f→%.2fMiB 漂移比 %.2f；用时 %.0fms",
		rep.GoroutinesBefore, rep.GoroutinesAfter, rep.GoroutineGrowth,
		rep.HeapBeforeMiB, rep.HeapAfterMiB, rep.HeapDriftRatio, rep.DurationMS)
	for name, ok := range rep.Gates {
		t.Logf("长稳门 %-38s %s", name, map[bool]string{true: "PASS", false: "FAIL"}[ok])
		if !ok {
			t.Errorf("长稳门失败：%s", name)
		}
	}
	if !rep.Pass {
		t.Fatal("零窗口长稳场景未通过")
	}
}

// TestControllerZeroWindowWake 验证窗口为 0 时 WaitGrant 休眠、窗口打开后被唤醒，
// 以及 Close 能解除阻塞。
func TestControllerZeroWindowWake(t *testing.T) {
	c, err := NewController(100, 0)
	if err != nil {
		t.Fatal(err)
	}
	result := make(chan int, 1)
	errCh := make(chan error, 1)
	go func() {
		g, e := c.WaitGrant(50)
		if e != nil {
			errCh <- e
			return
		}
		result <- g
	}()
	waitForCondition(t, time.Second, func() bool {
		return c.Snapshot().ZeroWindowWaits >= 1
	}, "发送方应在零窗口进入等待")

	if g := c.Grant(10); g != 0 {
		t.Fatalf("零窗口 Grant 必须为 0，得到 %d", g)
	}
	if err := c.SetPeerWin(60); err != nil {
		t.Fatal(err)
	}
	select {
	case g := <-result:
		if g != 50 {
			t.Fatalf("唤醒后应获准 50B，实际 %d", g)
		}
	case e := <-errCh:
		t.Fatalf("不应出错：%v", e)
	case <-time.After(2 * time.Second):
		t.Fatal("窗口打开后等待方未被唤醒")
	}
	if c.InFlight() != 50 {
		t.Fatalf("获准后在途应为 50：%d", c.InFlight())
	}

	// Close 唤醒所有等待者并返回 ErrClosed。
	c2, _ := NewController(10, 0)
	closedErr := make(chan error, 1)
	go func() {
		_, e := c2.WaitGrant(10)
		closedErr <- e
	}()
	waitForCondition(t, time.Second, func() bool {
		return c2.Snapshot().ZeroWindowWaits >= 1
	}, "c2 应进入零窗口等待")
	c2.Close()
	select {
	case e := <-closedErr:
		if !errors.Is(e, model.ErrClosed) {
			t.Fatalf("Close 后应返回 ErrClosed，实际 %v", e)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Close 未唤醒等待方")
	}
}

// TestStateControllerSemantics 用原 State 测试的同一组数字核对 Controller 语义一致。
func TestStateControllerSemantics(t *testing.T) {
	s := State{CongWin: 100, PeerWin: 60, InFlight: 20}
	if s.Window() != 60 {
		t.Fatalf("State 窗口应为 60：%d", s.Window())
	}
	if n, err := s.CanSend(); err != nil || n != 40 {
		t.Fatalf("State 可发应为 40：%d %v", n, err)
	}
	c, err := NewController(100, 60)
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Reserve(20); err != nil { // 对齐 InFlight=20
		t.Fatal(err)
	}
	if c.Window() != 60 || c.Available() != 40 {
		t.Fatalf("Controller 应对齐 State：window=%d avail=%d", c.Window(), c.Available())
	}
	if err := c.Reserve(50); !errors.Is(err, model.ErrFull) {
		t.Fatalf("超窗应 ErrFull：%v", err)
	}
	if err := c.Reserve(30); err != nil {
		t.Fatal(err)
	}
	if err := c.AckExact(50); err != nil { // 20+30=50
		t.Fatal(err)
	}
	if c.InFlight() != 0 {
		t.Fatalf("确认后在途应为 0：%d", c.InFlight())
	}
}
