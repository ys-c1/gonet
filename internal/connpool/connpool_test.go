package connpool

import (
	"testing"

	"gonet/internal/model"
)

func TestPool(t *testing.T) {
	p, err := New(2)
	if err != nil {
		t.Fatal(err)
	}
	a, _ := p.Get()
	_, _ = p.Get()
	if _, err := p.Get(); err != model.ErrFull {
		t.Fatalf("耗尽应报错：%v", err)
	}
	if p.Waits() != 1 {
		t.Fatalf("等待应为 1：%d", p.Waits())
	}
	p.Put(a)
	if p.InUse() != 1 {
		t.Fatalf("归还后应为 1：%d", p.InUse())
	}
	if id, err := p.Get(); err != nil || id != a {
		t.Fatalf("应复用连接：%d %v", id, err)
	}
	if _, err := New(0); err != model.ErrBadOption {
		t.Fatal("零上限应报错")
	}
}
