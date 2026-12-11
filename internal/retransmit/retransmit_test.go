package retransmit

import "testing"

func TestRetransmit(t *testing.T) {
	if RTO(100, 10) != 140 {
		t.Fatalf("RTO 应为 140：%d", RTO(100, 10))
	}
	segs := []Seg{{Seq: 1, SentAt: 0}, {Seq: 2, SentAt: 90}}
	got := Due(segs, 100, 50)
	if len(got) != 1 || got[0] != 1 {
		t.Fatalf("超时段不对：%v", got)
	}
	if Backoff(50) != 100 {
		t.Fatalf("退避应翻倍：%d", Backoff(50))
	}
	if RTO(0, 10) != 0 {
		t.Fatal("无样本应返回 0")
	}
}
