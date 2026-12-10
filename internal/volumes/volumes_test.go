package volumes

import (
	"testing"

	"gonet/internal/model"
)

func TestCheck(t *testing.T) {
	ms := []Mount{{Source: "/a", Target: "/x"}, {Source: "/b", Target: "/y", RO: true}}
	if err := Check(ms); err != nil {
		t.Fatal(err)
	}
	if Writables(ms) != 1 {
		t.Fatalf("可写应为 1：%d", Writables(ms))
	}
	dup := append([]Mount(nil), ms...)
	dup[1].Target = "/x"
	if err := Check(dup); err != model.ErrConflict {
		t.Fatalf("目标重复应报错：%v", err)
	}
	if err := Upgrade(ms, "/x"); err != model.ErrConflict {
		t.Fatal("已是可写应报错")
	}
	if err := Upgrade(ms, "/y"); err != nil {
		t.Fatal(err)
	}
}
