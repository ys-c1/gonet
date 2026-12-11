package drain

import (
	"testing"

	"gonet/internal/model"
)

func TestPlan(t *testing.T) {
	cs := []Conn{{ID: 1, Active: true}, {ID: 2}, {ID: 3, Active: true}}
	got, err := Plan(cs, 5000)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 3 || got[0] != 2 {
		t.Fatalf("应先排空空闲连接：%v", got)
	}
	if !MustForce(5000, 5000) || MustForce(100, 5000) {
		t.Fatal("超时判断不对")
	}
	if _, err := Plan(cs, -1); err != model.ErrBadOption {
		t.Fatal("负超时应报错")
	}
}
