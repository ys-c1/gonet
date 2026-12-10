package offset

import (
	"testing"

	"gonet/internal/model"
)

func TestCommit(t *testing.T) {
	s := New()
	if err := s.Commit("t", 5); err != nil {
		t.Fatal(err)
	}
	if err := s.Commit("t", 3); err != model.ErrConflict {
		t.Fatalf("倒退应报错：%v", err)
	}
	if v, ok := s.Committed("t"); !ok || v != 5 {
		t.Fatalf("位点不对：%d %v", v, ok)
	}
	if s.Lag("t", 20) != 15 {
		t.Fatalf("积压应为 15：%d", s.Lag("t", 20))
	}
	if s.Lag("none", 8) != 8 {
		t.Fatalf("未提交应按全量积压：%d", s.Lag("none", 8))
	}
}
