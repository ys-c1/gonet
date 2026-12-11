package pmtu

import "testing"

func TestBest(t *testing.T) {
	ps := []Probe{{Size: 1200, OK: true}, {Size: 1500, OK: false}, {Size: 1400, OK: true}}
	if Best(ps) != 1400 {
		t.Fatalf("最大可用应为 1400：%d", Best(ps))
	}
	if !Fits(1400, 1400) || Fits(1500, 1400) {
		t.Fatal("匹配判断不对")
	}
	if Fragments(3000, 1400) != 3 {
		t.Fatalf("分片数应为 3：%d", Fragments(3000, 1400))
	}
	if Fragments(0, 1400) != 0 || Fragments(100, 0) != 0 {
		t.Fatal("边界应返回 0")
	}
}
