package reuseport

import (
	"testing"

	"gonet/internal/model"
)

func TestBalance(t *testing.T) {
	c, err := Balance(10, 3)
	if err != nil {
		t.Fatal(err)
	}
	if Skew(c) > 1 {
		t.Fatalf("倾斜应不超过 1：%v", c)
	}
	if n := AfterMemberChange([]int{5, 5}, []int{4, 4, 2}); n != 2 {
		t.Fatalf("迁移数应为 2：%d", n)
	}
	if _, err := Balance(1, 0); err != model.ErrBadOption {
		t.Fatal("零监听者应报错")
	}
}
