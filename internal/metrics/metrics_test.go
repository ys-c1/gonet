package metrics

import "testing"

func TestMetrics(t *testing.T) {
	c := Counter{Accepted: 100, Closed: 60, Reset: 10, Failed: 20}
	if Open(c) != 30 {
		t.Fatalf("打开数应为 30：%d", Open(c))
	}
	if r := SuccessRate(c); r < 0.83 || r > 0.84 {
		t.Fatalf("成功率不对：%v", r)
	}
	if Mismatch(c) {
		t.Fatal("不应判不自洽")
	}
	if !Mismatch(Counter{Accepted: 10, Closed: 12}) {
		t.Fatal("关闭多于接受应判不自洽")
	}
	if Open(Counter{Accepted: 1, Closed: 5}) != 0 {
		t.Fatal("负数应截断为 0")
	}
}

// TestRejectRate 复现报表事故：5000 次建连、300 个被拒，
// 报表必须显示 6%，而不是漏记后显示的 0.1%。
func TestRejectRate(t *testing.T) {
	c := Counter{Accepted: 4700, Rejected: 300}
	if r := RejectRate(c); r < 0.0599 || r > 0.0601 {
		t.Fatalf("拒绝率应为 6%%，实际 %v", r)
	}
	// 被拒 300 个完全没进统计时（旧故障），口径给出 0.1%——这是错误值。
	wrong := Counter{Accepted: 4700}
	if r := RejectRate(wrong); r != 0 {
		t.Fatalf("漏记拒绝时应明确为 0 而非伪造比例：%v", r)
	}
	if r := RejectRate(Counter{}); r != 0 {
		t.Fatalf("零尝试应为 0：%v", r)
	}
}
