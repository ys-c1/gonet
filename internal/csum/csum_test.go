package csum

import "testing"

func TestSum(t *testing.T) {
	data := []byte("hello world")
	s := Sum(data)
	if !Verify(data, s) {
		t.Fatal("校验应通过")
	}
	if Verify(Corrupt(data, 0), s) {
		t.Fatal("篡改应被发现")
	}
	if Sum(nil) != 0xffff {
		t.Fatalf("空数据应为 0xffff：%#x", Sum(nil))
	}
}
