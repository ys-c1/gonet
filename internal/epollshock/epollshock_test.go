package epollshock

import "testing"

func TestShock(t *testing.T) {
	st := []Stat{{Worker: 1, Wake: 1000, Handled: 100}, {Worker: 2, Wake: 10, Handled: 900}}
	if Imbalance(st) != 800 {
		t.Fatalf("极差应为 800：%d", Imbalance(st))
	}
	if n := Thundering(st, 3); n != 1 {
		t.Fatalf("惊群 worker 应为 1：%d", n)
	}
	if r := Useful(st); r < 0.99 || r > 1.01 {
		t.Fatalf("利用率应接近 1：%v", r)
	}
	if Imbalance(nil) != 0 || Useful(nil) != 0 {
		t.Fatal("空输入应返回 0")
	}
}
