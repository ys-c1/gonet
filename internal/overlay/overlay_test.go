package overlay

import (
	"testing"

	"gonet/internal/model"
)

func TestResolve(t *testing.T) {
	ls := []Layer{
		{ID: "b", Files: []string{"/a", "/b"}},
		{ID: "t", Files: []string{"/c"}, White: []string{"/b"}},
	}
	got, err := Resolve(ls)
	if err != nil {
		t.Fatal(err)
	}
	set := map[string]bool{}
	for _, f := range got {
		set[f] = true
	}
	if !set["/a"] || !set["/c"] || set["/b"] {
		t.Fatalf("合并结果不对：%v", got)
	}
	if _, err := Resolve(nil); err != model.ErrBadOption {
		t.Fatal("空层应报错")
	}
}
