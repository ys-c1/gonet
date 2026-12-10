package dedup

import (
	"testing"

	"gonet/internal/model"
)

func TestWindow(t *testing.T) {
	w, err := New(10)
	if err != nil {
		t.Fatal(err)
	}
	if w.Seen("k", 0) {
		t.Fatal("首次不应重复")
	}
	if !w.Seen("k", 5) {
		t.Fatal("窗口内应重复")
	}
	if w.Seen("k", 15) {
		t.Fatal("过期后不应重复")
	}
	if n := w.Prune(25); n != 1 {
		t.Fatalf("应清理 1 个：%d", n)
	}
	if _, err := New(0); err != model.ErrBadOption {
		t.Fatal("零窗口应报错")
	}
}
