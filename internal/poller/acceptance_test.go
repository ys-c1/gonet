package poller

import (
	"testing"
)

// TestRunAcceptanceAllGates 运行题面规模的完整确定性验收，
// 所有硬门必须通过（等价于 cmd/pollerverify 的包内入口）。
func TestRunAcceptanceAllGates(t *testing.T) {
	rep := RunAcceptance(DefaultAcceptConfig())
	for _, c := range rep.Checks {
		if !c.Pass {
			t.Errorf("硬门未过：%s | measured=%.4f %s threshold=%s | %s",
				c.Name, c.Measured, c.Unit, c.Threshold, c.Detail)
		}
	}
	if !rep.Pass {
		t.Fatal("RunAcceptance 汇总未通过")
	}
	// 题面 headline 数字的精确回归。
	if got := rep.Diagnosis.ETNaive.MissedEvents; got != 120 {
		t.Fatalf("ET 漏派发复现=%d，want 120", got)
	}
	if p99 := rep.Diagnosis.ETNaive.Latency.P99MS; p99 < 200 || p99 > 400 {
		t.Fatalf("ET 对照 p99=%.1fms 不在题面 300ms 邻域", p99)
	}
	if !rep.Fixed.ZeroMiss || !rep.Fixed.OrderExact {
		t.Fatalf("修复场景零丢失/顺序异常：%+v", rep.Fixed)
	}
	if !rep.Concurrency.CountersExact {
		t.Fatalf("并发计数不精确：%+v", rep.Concurrency)
	}
	if !rep.Soak.NoAnomaly {
		t.Fatalf("半包长稳异常：%+v", rep.Soak)
	}
	if !rep.Memory.Pass {
		t.Fatalf("内存门未过：%+v", rep.Memory)
	}
}

// TestRunRealtimeSLASmoke 覆盖真实墙钟场景入口；严格 10ms 门由
// cmd/pollerverify 在非 race 下判定，这里只做宽松冒烟（-race 下也稳定）。
func TestRunRealtimeSLASmoke(t *testing.T) {
	rep, err := RunRealtimeSLA(300, 16, 100)
	if err != nil {
		t.Fatal(err)
	}
	if rep.Delivered != 300 || !rep.ContentExact {
		t.Fatalf("实时场景交付异常：%+v", rep)
	}
	if rep.Latency.P99MS > 100 {
		t.Fatalf("冒烟 p99=%.3fms 过慢", rep.Latency.P99MS)
	}
}

// TestMeasureOccupancySmoke 覆盖 rusage 占用测量入口；严格 ≤20% 门由
// cmd/pollerverify 判定，测试只验证两阶段都真实跑了负载。
func TestMeasureOccupancySmoke(t *testing.T) {
	rep, err := MeasureOccupancy(250_000_000, 200, 16, 20) // 250ms
	if err != nil {
		t.Fatal(err)
	}
	if rep.FixedFrames == 0 || rep.SpinRounds == 0 || rep.SpinFrames == 0 {
		t.Fatalf("占用场景负载为空：%+v", rep)
	}
	if rep.SpinCorePct < 40 {
		t.Fatalf("LT 忙轮询对照占用=%.1f%%，未表现出高占用", rep.SpinCorePct)
	}
}
