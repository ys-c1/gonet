package tracing

import "testing"

func TestSample(t *testing.T) {
	sp := []Span{{TraceID: "t", Name: "a", CostMS: 5}, {TraceID: "t", Name: "b", CostMS: 9}, {Name: "c", CostMS: 1}}
	if len(Sample(sp, 2)) != 2 {
		t.Fatalf("每 2 个采 1 应得 2：%d", len(Sample(sp, 2)))
	}
	if len(Sample(sp, 0)) != 3 {
		t.Fatal("全采应返回全部")
	}
	if n, c := Slowest(sp); n != "b" || c != 9 {
		t.Fatalf("最慢不对：%s %d", n, c)
	}
	if Broken(sp) != 1 {
		t.Fatalf("缺 ID 应为 1：%d", Broken(sp))
	}
}
