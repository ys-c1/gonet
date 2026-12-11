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
