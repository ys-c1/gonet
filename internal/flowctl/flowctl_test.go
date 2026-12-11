package flowctl

import (
	"testing"

	"gonet/internal/model"
)

func TestWindow(t *testing.T) {
	w := &Window{Limit: 10}
	if err := w.Acquire(6); err != nil {
		t.Fatal(err)
	}
	if err := w.Acquire(6); err != model.ErrFull {
		t.Fatalf("超限应报错：%v", err)
	}
	if w.Available() != 4 {
		t.Fatalf("可用应为 4：%d", w.Available())
	}
	if err := w.Update(4); err != nil {
		t.Fatal(err)
	}
	if w.Available() != 0 {
		t.Fatalf("收紧后可用应为 0：%d", w.Available())
	}
	w.Release(100)
	if w.Used != 0 {
		t.Fatalf("归还后不应为负：%d", w.Used)
	}
}
