package zerocopy

import (
	"testing"

	"gonet/internal/model"
)

func TestRefs(t *testing.T) {
	tb := New()
	if err := tb.Acquire(1, 100); err != nil {
		t.Fatal(err)
	}
	_ = tb.Retain(1)
	if tb.Refs(1) != 2 {
		t.Fatalf("引用应为 2：%d", tb.Refs(1))
	}
	if freed, _ := tb.Release(1); freed {
		t.Fatal("不应释放")
	}
	if freed, _ := tb.Release(1); !freed {
		t.Fatal("应释放")
	}
	if tb.Refs(1) != 0 {
		t.Fatalf("释放后应为 0：%d", tb.Refs(1))
	}
	if err := tb.Acquire(1, 10); err != nil {
		t.Fatal(err)
	}
	if err := tb.Acquire(1, 10); err != model.ErrConflict {
		t.Fatalf("重复建应报错：%v", err)
	}
}
