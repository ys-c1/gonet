package halfclose

import (
	"testing"

	"gonet/internal/model"
)

func TestHalfClose(t *testing.T) {
	s, err := Shutdown(Open, true)
	if err != nil || s != WriteClosed {
		t.Fatalf("关闭写端失败：%v %v", s, err)
	}
	if !CanRead(s) || CanWrite(s) {
		t.Fatal("半关闭后应只能读")
	}
	s2, err := Shutdown(s, false)
	if err != nil || s2 != BothClosed {
		t.Fatalf("再关读端应全关：%v %v", s2, err)
	}
	if _, err := Shutdown(s2, true); err != model.ErrClosed {
		t.Fatalf("已全关应报关闭：%v", err)
	}
	if _, err := Shutdown(ReadClosed, false); err != model.ErrBadOption {
		t.Fatal("重复关闭同一方向应报错")
	}
}
