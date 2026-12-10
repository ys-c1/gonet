package backlogq

import "testing"

func TestDecide(t *testing.T) {
	if Decide(10, 100, 1000) != None {
		t.Fatal("低积压应为 None")
	}
	if Decide(150, 100, 1000) != Warn {
		t.Fatal("过警告线应为 Warn")
	}
	if Decide(5000, 100, 1000) != Block {
		t.Fatal("过阻塞线应为 Block")
	}
	if DrainRate(1000, 300) != 4 {
		t.Fatalf("清空秒数应为 4：%d", DrainRate(1000, 300))
	}
	if DrainRate(0, 10) != 0 || DrainRate(10, 0) != 0 {
		t.Fatal("边界应返回 0")
	}
}
