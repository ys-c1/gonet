package keepalive

import "testing"

func TestShouldClose(t *testing.T) {
	ps := []Probe{{RTT: 10}, {Lost: true}, {RTT: 12}, {Lost: true}, {Lost: true}}
	if ConsecutiveLoss(ps) != 2 {
		t.Fatalf("最长连续丢失应为 2：%d", ConsecutiveLoss(ps))
	}
	if ShouldClose(ps, 3) {
		t.Fatal("未达阈值不应断开")
	}
	if !ShouldClose(ps, 2) {
		t.Fatal("达到阈值应断开")
	}
	if FalseKillRisk(ps) != 2 {
		t.Fatalf("单次丢失起点应为 2：%d", FalseKillRisk(ps))
	}
}
