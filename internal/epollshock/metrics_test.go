package epollshock

import "math"
import "testing"

// 题面事故的分布窗口：12 条连接中 worker0 处理 11 条（91.7%≈92%），
// 另有 1 条落到 worker1，其余 6 个 worker 为 0。
var incidentHandled = []int{11, 1, 0, 0, 0, 0, 0, 0}

func approx(t *testing.T, got, want, tol float64) {
	t.Helper()
	if math.IsNaN(got) || math.Abs(got-want) > tol {
		t.Fatalf("got %.6f, want ~%.6f (tol %.4f)", got, want, tol)
	}
}

func TestVarianceToMean_IncidentShape(t *testing.T) {
	stats := make([]Stat, len(incidentHandled))
	for i, h := range incidentHandled {
		stats[i] = Stat{Worker: i, Handled: h}
	}
	// mean=1.5, variance=13, Fano=13/1.5≈8.667，与题面“方差是均值的 9 倍”同量级。
	approx(t, MeanHandled(stats), 1.5, 1e-9)
	approx(t, HandledVariance(stats), 13.0, 1e-9)
	approx(t, VarianceToMean(stats), 13.0/1.5, 1e-9)
	if got := VarianceToMean(stats); got < 8 || got > 9.5 {
		t.Fatalf("事故 Fano 应在 8~9.5（题面约 9），实际 %v", got)
	}
	if FanoCounts(incidentHandled) != VarianceToMean(stats) {
		t.Fatal("FanoCounts 应与 Stat 版本一致")
	}
	// 验收红线 0.20：事故形态必须显著不达标。
	if VarianceToMean(stats) <= 0.20 {
		t.Fatalf("事故形态不应满足方差口径：%v", VarianceToMean(stats))
	}
}

func TestVarianceToMean_Balanced(t *testing.T) {
	stats := []Stat{
		{Worker: 0, Wake: 100, Handled: 1000},
		{Worker: 1, Wake: 100, Handled: 1000},
		{Worker: 2, Wake: 100, Handled: 1000},
		{Worker: 3, Wake: 100, Handled: 1000},
	}
	if got := VarianceToMean(stats); got != 0 {
		t.Fatalf("完全均分 Fano 应为 0，实际 %v", got)
	}
	if got := CoefficientOfVariation(stats); got != 0 {
		t.Fatalf("完全均分 CV 应为 0，实际 %v", got)
	}
	// 差 1 的近似均分（N 不能被 worker 数整除）也必须远低于 0.20。
	near := []Stat{{Handled: 1001}, {Handled: 1000}, {Handled: 1000}, {Handled: 1000}}
	if got := VarianceToMean(near); got >= 0.20 {
		t.Fatalf("近似均分 Fano=%.6f 应低于 0.20", got)
	}
}

func TestWakeHandledRatio_Incident(t *testing.T) {
	// 题面长窗口：worker0 处理 13800（15000 的 92%）；其余 7 个各唤醒 6000
	// （合计 42000），处理量 [172,171,171,171,171,172,172]（合计 1200）。
	stats := []Stat{{Worker: 0, Wake: 13800, Handled: 13800}}
	handled := []int{172, 171, 171, 171, 171, 172, 172}
	for i, h := range handled {
		stats = append(stats, Stat{Worker: i + 1, Wake: 6000, Handled: h})
	}
	starved := []int{1, 2, 3, 4, 5, 6, 7}
	approx(t, StarvedWakeRatio(stats, starved), 42000.0/1200.0, 1e-9)
	if got := StarvedWakeRatio(stats, starved); got < 2 {
		t.Fatalf("饥饿 worker 唤醒比 %.2f 必须远超红线 2", got)
	}
	// 全量合计 55800/15000=3.72，同样不达标。
	approx(t, WakeHandledRatio(stats), 55800.0/15000.0, 1e-9)
	if WakeHandledRatio(stats) <= 2 {
		t.Fatal("事故全量唤醒比应大于 2")
	}
}

func TestWakeHandledRatio_Targeted(t *testing.T) {
	// 定向唤醒 + 批量排空：唤醒次数不超过处理次数，比值 <= 1。
	stats := []Stat{
		{Worker: 0, Wake: 812, Handled: 10000},
		{Worker: 1, Wake: 790, Handled: 10000},
		{Worker: 2, Wake: 805, Handled: 10000},
		{Worker: 3, Wake: 803, Handled: 10000},
		{Worker: 4, Wake: 799, Handled: 10000},
		{Worker: 5, Wake: 801, Handled: 10000},
		{Worker: 6, Wake: 797, Handled: 10000},
		{Worker: 7, Wake: 793, Handled: 10000},
	}
	if got := WakeHandledRatio(stats); got >= 2 {
		t.Fatalf("修复后唤醒比 %.4f 应小于 2", got)
	}
	if got := VarianceToMean(stats); got >= 0.20 {
		t.Fatalf("修复后 Fano=%.4f 应小于 0.20", got)
	}
	if WakeHandledRatio(nil) != 0 || VarianceToMean(nil) != 0 || FanoCounts(nil) != 0 {
		t.Fatal("空输入应返回 0")
	}
	if got := WakeHandledRatio([]Stat{{Wake: 5, Handled: 0}}); !math.IsInf(got, 1) {
		t.Fatalf("有唤醒无处理应返回 +Inf，实际 %v", got)
	}
}
