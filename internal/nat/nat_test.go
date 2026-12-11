package nat

import (
	"testing"

	"gonet/internal/model"
)

func TestNat(t *testing.T) {
	tb := New()
	if err := tb.Add(Mapping{Inside: "10.0.0.1:80", Outside: "1.1.1.1:9000", Expire: 10}); err != nil {
		t.Fatal(err)
	}
	if err := tb.Add(Mapping{Inside: "10.0.0.2:80", Outside: "1.1.1.1:9000", Expire: 10}); err != model.ErrConflict {
		t.Fatalf("外部地址冲突应报错：%v", err)
	}
	if tb.Conflicts() != 1 {
		t.Fatalf("冲突计数应为 1：%d", tb.Conflicts())
	}
	if _, ok := tb.Lookup("10.0.0.1:80", 5); !ok {
		t.Fatal("应可查到")
	}
	if n := tb.Age(20); n != 1 {
		t.Fatalf("应老化 1 条：%d", n)
	}
}
