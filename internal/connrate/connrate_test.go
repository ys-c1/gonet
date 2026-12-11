package connrate

import (
	"testing"

	"gonet/internal/model"
)

func TestBucket(t *testing.T) {
	b, err := New(2, 3)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		if !b.Allow() {
			t.Fatalf("第 %d 次应通过", i+1)
		}
	}
	if b.Allow() {
		t.Fatal("令牌用尽应拒绝")
	}
	b.Refill()
	if b.Toks != 2 {
		t.Fatalf("补充后应为 2：%d", b.Toks)
	}
	b.Refill()
	if b.Toks != 3 {
		t.Fatalf("再补充应封顶到突发上限 3：%d", b.Toks)
	}
	if RejectRate(10, 1) != 0.1 {
		t.Fatalf("拒绝率不对：%v", RejectRate(10, 1))
	}
	if _, err := New(0, 1); err != model.ErrBadOption {
		t.Fatal("零速率应报错")
	}
}
