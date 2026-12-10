package partition

import (
	"testing"

	"gonet/internal/model"
)

func TestAssign(t *testing.T) {
	c, err := Assign(10, 3)
	if err != nil {
		t.Fatal(err)
	}
	if len(c) != 3 || Skew(c) > 1 {
		t.Fatalf("分配不均：%v", c)
	}
	if n := Moved([]int{4, 3, 3}, []int{3, 3, 4}); n != 1 {
		t.Fatalf("搬迁数应为 1：%d", n)
	}
	if _, err := Assign(5, 0); err != model.ErrBadOption {
		t.Fatal("零成员应报错")
	}
}
