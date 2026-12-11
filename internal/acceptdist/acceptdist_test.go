package acceptdist

import "testing"

func TestPlan(t *testing.T) {
	p, err := Plan(10, 4)
	if err != nil {
		t.Fatal(err)
	}
	if len(p) != 4 || p[0] < p[3] || p[0]-p[3] > 1 {
		t.Fatalf("分配不均：%v", p)
	}
	if n := Balancing([]int{10, 0}); n != 5 {
		t.Fatalf("应搬 5 个：%d", n)
	}
	if _, err := Plan(1, 0); err == nil {
		t.Fatal("零 worker 应报错")
	}
}
