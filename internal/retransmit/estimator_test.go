package retransmit

import (
	"testing"

	"gonet/internal/model"
)

func TestNewRejectsBadConfig(t *testing.T) {
	cases := []Config{
		{MinRTO: 0, MaxRTO: 10},
		{MinRTO: 10, MaxRTO: 10},
		{MinRTO: 100, MaxRTO: 50},
		{MinRTO: 20, MaxRTO: 100, InitialRTO: 10},
		{MinRTO: 20, MaxRTO: 100, BackoffCap: 0},
	}
	for i, cfg := range cases {
		if _, err := New(cfg); err != model.ErrBadOption {
			t.Fatalf("case %d 应拒绝非法配置：%+v err=%v", i, cfg, err)
		}
	}
}

func TestFirstSampleFollowsRFC6298(t *testing.T) {
	e, _ := New(DefaultConfig())
	if got := e.RTO(); got != DefaultInitialRTO {
		t.Fatalf("无样本应返回 InitialRTO=%d，实际 %d", DefaultInitialRTO, got)
	}
	if e.SRTT() != 0 || e.RTTVAR() != 0 {
		t.Fatal("无样本 SRTT/RTTVAR 应为 0")
	}

	e.Update(40) // 首个样本：SRTT=40, RTTVAR=20
	if e.SRTT() != 40 {
		t.Fatalf("首个样本 SRTT 应为 40：%d", e.SRTT())
	}
	if e.RTTVAR() != 20 {
		t.Fatalf("首个样本 RTTVAR 应为 20：%d", e.RTTVAR())
	}
	// RTO = 40 + 4*20 = 120
	if got := e.RTO(); got != 120 {
		t.Fatalf("首个样本后 RTO 应为 120：%d", got)
	}
}

func TestSmoothingConvergesToSteadyRTT(t *testing.T) {
	e, _ := New(DefaultConfig())
	// 40ms RTT，±2ms 抖动
	samples := []int{42, 38, 41, 39, 40, 42, 38, 40, 41, 39, 40, 40, 39, 41, 40, 40}
	for _, r := range samples {
		e.Update(r)
	}
	srtt := e.SRTT()
	if srtt < 38 || srtt > 42 {
		t.Fatalf("稳态 SRTT 应收敛到 40 附近：%d", srtt)
	}
	rto := e.RTO()
	// 均值 40，RTO 与均值误差须在 20% 以内（32~48）
	if rto < 32 || rto > 48 {
		t.Fatalf("稳态 RTO 估算误差超 20%%：rto=%d srtt=%d rttvar=%d", rto, srtt, e.RTTVAR())
	}
}

func TestRTOClampedToMinAndMax(t *testing.T) {
	e, _ := New(Config{InitialRTO: 100, MinRTO: 20, MaxRTO: 300, BackoffCap: 8})
	// 极小样本也不能击穿 MinRTO
	for i := 0; i < 20; i++ {
		e.Update(1)
	}
	if got := e.RTO(); got != 20 {
		t.Fatalf("RTO 应钳到 MinRTO=20：%d", got)
	}

	// 超大样本不能突破 MaxRTO
	e2, _ := New(Config{InitialRTO: 100, MinRTO: 20, MaxRTO: 300, BackoffCap: 8})
	e2.Update(2000)
	if got := e2.RTO(); got != 300 {
		t.Fatalf("RTO 应钳到 MaxRTO=300：%d", got)
	}
}

func TestTimeoutBackoffIsCappedAndResetByAck(t *testing.T) {
	e, _ := New(Config{InitialRTO: 100, MinRTO: 20, MaxRTO: 500, BackoffCap: 4})
	e.Update(40) // 基础 RTO=120

	want := []int{240, 480, 480, 480} // 翻倍到 cap 后封顶，不再涨到秒级
	for i, w := range want {
		if got := e.OnTimeout(); got != w {
			t.Fatalf("第 %d 次退避 RTO 应为 %d：%d", i+1, w, got)
		}
	}
	// 正常 ACK 立即复位，恢复不需要等待
	e.OnAck()
	if got := e.RTO(); got != 120 {
		t.Fatalf("ACK 后 RTO 应复位到 120：%d", got)
	}
}

func TestFastGainTracksRTTStep(t *testing.T) {
	e, _ := New(DefaultConfig())
	for i := 0; i < 16; i++ {
		e.Update(40)
	}
	before := e.SRTT()

	// RTT 从 40 突增到 120：高增益（1/2）两步把 SRTT 从 40 拉到 85，
	// 远快于普通 1/8 增益（同期仅到 ~58）。
	e.Update(120)
	e.Update(120)
	after := e.SRTT()
	if after-before < 40 {
		t.Fatalf("突变后 SRTT 应快速上拉：before=%d after=%d", before, after)
	}
	if e.RTO() < 120 {
		t.Fatalf("突变后 RTO 必须覆盖新 RTT，否则会误重传：rto=%d", e.RTO())
	}
}

func TestSpuriousTimeoutPullsRTOUp(t *testing.T) {
	e, _ := New(DefaultConfig())
	for i := 0; i < 16; i++ {
		e.Update(38 + (i%2)*4) // 38/42 交替，RTTVAR 维持真实抖动
	}
	base := e.RTO()
	e.OnTimeout() // 退避中：RTO 翻倍
	if e.RTO() != base*2 {
		t.Fatalf("退避应使 RTO 翻倍：base=%d got=%d", base, e.RTO())
	}

	// 原始发送在 240ms 时才被 ACK：Karn 无法采样，走伪超时路径
	e.OnSpuriousTimeout(240)
	if e.SRTT() < 120 {
		t.Fatalf("伪超时后 SRTT 应快速上拉：%d", e.SRTT())
	}
	if e.RTO() < 240 {
		t.Fatalf("伪超时后 RTO 必须覆盖 240ms，避免连续误重传：%d", e.RTO())
	}
}

func TestIgnoresNonPositiveSamples(t *testing.T) {
	e, _ := New(DefaultConfig())
	e.Update(0)
	e.Update(-5)
	if e.SRTT() != 0 {
		t.Fatal("非法样本不应更新估算器")
	}
}
