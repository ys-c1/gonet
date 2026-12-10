package portmap

import (
	"testing"

	"gonet/internal/model"
)

func TestMapping(t *testing.T) {
	tb := New()
	if err := tb.Add(Rule{HostPort: 8080, Container: 80, Proto: "tcp"}); err != nil {
		t.Fatal(err)
	}
	if err := tb.Add(Rule{HostPort: 8080, Container: 81, Proto: "tcp"}); err != model.ErrConflict {
		t.Fatalf("端口冲突应报错：%v", err)
	}
	if err := tb.Add(Rule{HostPort: 8080, Container: 53, Proto: "udp"}); err != nil {
		t.Fatalf("不同协议应允许：%v", err)
	}
	if p, ok := tb.Lookup("tcp", 8080); !ok || p != 80 {
		t.Fatalf("映射不对：%d %v", p, ok)
	}
	if err := tb.Remove("tcp", 9999); err != model.ErrNotFound {
		t.Fatal("不存在应报错")
	}
}
