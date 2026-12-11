package rstpath

import "testing"

func TestReset(t *testing.T) {
	c := Conn{ID: 1, Buffered: 100}
	if n := Reset(c); n != 100 {
		t.Fatalf("应丢弃 100 字节：%d", n)
	}
	if !Graceful(c) {
		t.Fatal("仍有缓冲应判为未完成")
	}
	if !LeakRisk(c) {
		t.Fatal("有缓冲未重置应判泄漏风险")
	}
	c.Reset = true
	if LeakRisk(c) {
		t.Fatal("重置后不应判泄漏")
	}
	if Reset(c) != 0 {
		t.Fatal("重复重置应返回 0")
	}
}
