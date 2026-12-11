package proxyproto

import (
	"testing"

	"gonet/internal/model"
)

func TestParse(t *testing.T) {
	h, err := Parse("PROXY TCP4 1.2.3.4 5.6.7.8 1234 80")
	if err != nil || h.SrcPort != 1234 || h.DstPort != 80 {
		t.Fatalf("解析不对：%+v %v", h, err)
	}
	if _, err := Parse("PROXY TCP4 1.2.3.4 5.6.7.8 0 80"); err != model.ErrBadOption {
		t.Fatal("端口为 0 应报错")
	}
	if _, err := Parse("GET / HTTP/1.1"); err != model.ErrBadOption {
		t.Fatal("非代理头应报错")
	}
}
