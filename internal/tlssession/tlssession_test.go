package tlssession

import (
	"testing"

	"gonet/internal/model"
)

func TestTicket(t *testing.T) {
	s := New()
	if err := s.Put(Ticket{ID: "a", Max: 2, Expire: 10}); err != nil {
		t.Fatal(err)
	}
	if !s.Resume("a", 5) || !s.Resume("a", 6) {
		t.Fatal("前两次应可复用")
	}
	if s.Resume("a", 7) {
		t.Fatal("超过次数不应复用")
	}
	if s.Resume("a", 20) {
		t.Fatal("过期不应复用")
	}
	if ReuseRatio(10, 3) != 0.3 {
		t.Fatalf("复用率不对：%v", ReuseRatio(10, 3))
	}
	if err := s.Put(Ticket{ID: "", Max: 1}); err != model.ErrBadOption {
		t.Fatal("空 ID 应报错")
	}
}
