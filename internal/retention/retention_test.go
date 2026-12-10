package retention

import "testing"

func TestExpired(t *testing.T) {
	segs := []Segment{{Base: 0, Size: 100, Age: 10}, {Base: 1, Size: 100, Age: 1}, {Base: 2, Size: 100, Age: 1}}
	idx := Expired(segs, 5, 0)
	if len(idx) != 1 || idx[0] != 0 {
		t.Fatalf("按时间应删第 1 段：%v", idx)
	}
	idx2 := Expired(segs, 0, 150)
	if len(idx2) != 2 || Freed(segs, idx2) != 200 {
		t.Fatalf("按大小应删两段：%v %d", idx2, Freed(segs, idx2))
	}
	if len(Expired(nil, 5, 5)) != 0 {
		t.Fatal("空集合应无结果")
	}
}
