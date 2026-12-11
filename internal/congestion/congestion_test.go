package congestion

import (
	"sync"
	"testing"
	"unsafe"

	"gonet/internal/model"
)

func TestGrowAndLoss(t *testing.T) {
	s, err := New(2, 8)
	if err != nil {
		t.Fatal(err)
	}
	s.OnAck()
	if s.CWnd != 4 || !s.InSlow {
		t.Fatalf("慢启动应翻倍：%d %v", s.CWnd, s.InSlow)
	}
	s.OnAck()
	if s.CWnd != 8 || s.InSlow {
		t.Fatalf("到门限应退出慢启动：%d %v", s.CWnd, s.InSlow)
	}
	s.OnAck()
	if s.CWnd != 9 {
		t.Fatalf("拥塞避免应加一：%d", s.CWnd)
	}
	s.OnLoss()
	if s.CWnd != 5 || s.Ssthresh != 5 {
		t.Fatalf("丢包应减半（门限不低于窗口一半）：%d %d", s.CWnd, s.Ssthresh)
	}
	if _, err := New(0, 8); err != model.ErrBadOption {
		t.Fatal("零窗口应报错")
	}
}

// 新连接即使初始窗口取最小值（cwnd=1, ssthresh=1）也必须从慢启动开始，
// 不能一建连就落入拥塞避免导致首字节时间劣化。
func TestNewConnAlwaysSlowStarts(t *testing.T) {
	for _, args := range [][2]int{{1, 1}, {1, 2}, {4, 2}, {10, 3}} {
		s, err := New(args[0], args[1])
		if err != nil {
			t.Fatal(err)
		}
		if !s.InSlow {
			t.Fatalf("New(%d, %d) 新连接应在慢启动", args[0], args[1])
		}
	}
	// cwnd=1, ssthresh=1：首个 ACK 退出慢启动但不卡死、不回退。
	s, err := New(1, 1)
	if err != nil {
		t.Fatal(err)
	}
	s.OnAck()
	if s.InSlow {
		t.Fatal("到达门限应退出慢启动")
	}
	if s.CWnd != 2 {
		t.Fatalf("退出慢启动后应线性增长：%d", s.CWnd)
	}
	for i := 0; i < 8; i++ {
		s.OnAck()
	}
	if s.CWnd != 10 {
		t.Fatalf("最小初始窗口边界上窗口应持续增长：%d", s.CWnd)
	}
}

// 恢复态（cwnd 已超门限）在首个 ACK 上窗口不得被钳小。
func TestRestoredStateNotClamped(t *testing.T) {
	s, err := New(10, 4)
	if err != nil {
		t.Fatal(err)
	}
	s.OnAck()
	if s.CWnd < 10 {
		t.Fatalf("恢复态窗口不应被钳小：%d", s.CWnd)
	}
	if s.InSlow {
		t.Fatal("超过门限应退出慢启动")
	}
}

// 门限不低于窗口的一半；初始窗口取最小值时丢包不反向抬窗。
func TestLossThresholdFloor(t *testing.T) {
	for cwnd := 1; cwnd <= 64; cwnd++ {
		s, err := New(cwnd, 1<<30)
		if err != nil {
			t.Fatal(err)
		}
		before := s.CWnd
		s.OnLoss()
		if s.Ssthresh*2 < before {
			t.Fatalf("cwnd=%d 门限 %d 低于窗口一半", before, s.Ssthresh)
		}
		if s.CWnd > before {
			t.Fatalf("cwnd=%d 丢包后窗口反升到 %d", before, s.CWnd)
		}
		if s.CWnd < 1 {
			t.Fatalf("cwnd=%d 丢包后窗口应至少为 1：%d", before, s.CWnd)
		}
	}
	// 最小窗口边界：cwnd=1 丢包后窗口保持 1，状态与实际相符。
	s, err := New(1, 1)
	if err != nil {
		t.Fatal(err)
	}
	s.OnLoss()
	if s.CWnd != 1 {
		t.Fatalf("最小窗口丢包不应抬窗：%d", s.CWnd)
	}
	if s.InSlow != (s.CWnd < s.Ssthresh) {
		t.Fatalf("慢启动标志与窗口/门限关系不符：%v cwnd=%d ssthresh=%d",
			s.InSlow, s.CWnd, s.Ssthresh)
	}
}

// 丢包后 6 秒内有效速率回到 50MB/s：RTT 20ms、报文 1500B 时
// 目标窗口约 700 个报文，6 秒合 300 个 RTT，恢复须在此预算内。
func TestRecoveryWithin6s(t *testing.T) {
	const (
		rttMS     = 20
		mss       = 1500
		targetBps = 50 * 1024 * 1024
		budgetRTT = 6 * 1000 / rttMS
	)
	target := targetBps * rttMS / 1000 / mss // ≈699 个在途报文
	s, err := New(1, 1<<30)
	if err != nil {
		t.Fatal(err)
	}
	rtts := 0
	// 每 RTT 收到 cwnd 个 ACK（按 RTT 开始时的窗口快照计）。
	for s.CWnd < target && rtts < budgetRTT {
		acks := s.CWnd
		for i := 0; i < acks; i++ {
			s.OnAck()
		}
		rtts++
	}
	if s.CWnd < target {
		t.Fatalf("初始爬坡 %d RTT 未到目标窗口 %d：%d", rtts, target, s.CWnd)
	}
	s.OnLoss()
	if s.Ssthresh*2 < target {
		t.Fatalf("门限 %d 低于窗口一半", s.Ssthresh)
	}
	recoverRTT := 0
	for s.CWnd < target && recoverRTT < budgetRTT {
		acks := s.CWnd
		for i := 0; i < acks; i++ {
			s.OnAck()
		}
		recoverRTT++
	}
	if s.CWnd < target {
		t.Fatalf("丢包后 %d RTT 未恢复到 %d：%d", recoverRTT, target, s.CWnd)
	}
	t.Logf("初始爬坡 %d RTT，丢包后 %d RTT 恢复（预算 %d）", rtts, recoverRTT, budgetRTT)
}

// 并发建连时各连接状态独立、观测到的计数一致。
func TestConcurrentConnectionsConsistent(t *testing.T) {
	const conns = 64
	results := make(chan [3]int, conns)
	var wg sync.WaitGroup
	for i := 0; i < conns; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			s, err := New(1, 1<<20)
			if err != nil {
				t.Error(err)
				return
			}
			for j := 0; j < 100; j++ {
				s.OnAck()
			}
			s.OnLoss()
			for j := 0; j < 50; j++ {
				s.OnAck()
			}
			inSlow := 0
			if s.InSlow {
				inSlow = 1
			}
			results <- [3]int{s.CWnd, s.Ssthresh, inSlow}
		}()
	}
	wg.Wait()
	close(results)
	var first [3]int
	n := 0
	for r := range results {
		if n == 0 {
			first = r
		} else if r != first {
			t.Fatalf("并发建连计数不一致：%v vs %v", first, r)
		}
		n++
	}
	if n != conns {
		t.Fatalf("应观测到 %d 条连接：%d", conns, n)
	}
}

// 单连接状态只有三个机器字，百万级连接常驻内存远低于 32MB。
func TestStateMemoryBound(t *testing.T) {
	const maxConns = 1 << 20
	if sz := int(unsafe.Sizeof(State{})) * maxConns; sz > 32<<20 {
		t.Fatalf("百万连接状态占用 %d 字节，超 32MB", sz)
	}
}
