package backlog

import (
	"testing"

	"gonet/internal/model"
)

func TestOverflow(t *testing.T) {
	q, err := New(2, false)
	if err != nil {
		t.Fatal(err)
	}
	if !q.Push(1) || !q.Push(2) {
		t.Fatal("前两个应接受")
	}
	if q.Push(3) {
		t.Fatal("满了应按策略拒绝")
	}
	if q.Rejected() != 1 || q.Len() != 2 {
		t.Fatalf("统计不对：%d %d", q.Rejected(), q.Len())
	}
	if id, ok := q.Pop(); !ok || id != 1 {
		t.Fatalf("应弹出最早的 1：%d %v", id, ok)
	}
	d, _ := New(1, true)
	d.Push(1)
	d.Push(2)
	if id, _ := d.Pop(); id != 2 {
		t.Fatalf("丢最旧时应留下 2：%d", id)
	}
	if _, err := New(0, false); err != model.ErrBadOption {
		t.Fatal("零容量应报错")
	}
}
