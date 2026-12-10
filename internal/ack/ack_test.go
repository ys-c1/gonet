package ack

import (
	"testing"

	"gonet/internal/model"
)

func TestPending(t *testing.T) {
	msgs := []Message{{ID: 1, Sent: 0}, {ID: 2, Sent: 0, Acked: true}, {ID: 3, Sent: 9}}
	got := Pending(msgs, 10, 5)
	if len(got) != 1 || got[0] != 1 {
		t.Fatalf("超时消息不对：%v", got)
	}
	if err := Ack(msgs, 1); err != nil {
		t.Fatal(err)
	}
	if len(Pending(msgs, 12, 5)) != 0 {
		t.Fatalf("确认后应有 0 条超时：%v", Pending(msgs, 12, 5))
	}
	if n := Redeliver(msgs, 15, 5); n != 1 {
		t.Fatalf("应重投 1 条：%d", n)
	}
	if err := Ack(msgs, 99); err != model.ErrNotFound {
		t.Fatal("不存在应报错")
	}
}
