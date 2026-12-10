package ringbuf

import (
	"testing"

	"gonet/internal/model"
)

func TestWriteRead(t *testing.T) {
	r, err := New(4)
	if err != nil {
		t.Fatal(err)
	}
	if n, err := r.Write([]byte("abc")); err != nil || n != 3 {
		t.Fatalf("写入失败：%d %v", n, err)
	}
	if r.Free() != 1 {
		t.Fatalf("剩余应为 1：%d", r.Free())
	}
	if n, err := r.Write([]byte("de")); n != 1 || err != model.ErrFull {
		t.Fatalf("应只写入 1 字节并报满：%d %v", n, err)
	}
	buf := make([]byte, 8)
	n := r.Read(buf)
	if n != 4 || string(buf[:4]) != "abcd" {
		t.Fatalf("读出不对：%d %q", n, buf[:n])
	}
	if _, err := New(0); err != model.ErrBadOption {
		t.Fatal("零容量应报错")
	}
}
