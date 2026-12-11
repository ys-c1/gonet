package congestion

import (
	"testing"

	"gonet/internal/model"
)

func TestGrowAndLoss(t *testing.T) {
	s, err := New(2, 8)
	if err != nil {
		t.Fatal(err)
	}
	s.OnAck()
	if s.CWnd != 4 || !s.InSlow {
		t.Fatalf("慢启动应翻倍：%d %v", s.CWnd, s.InSlow)
	}
	s.OnAck()
	if s.CWnd != 8 || s.InSlow {
		t.Fatalf("到门限应退出慢启动：%d %v", s.CWnd, s.InSlow)
	}
	s.OnAck()
	if s.CWnd != 9 {
		t.Fatalf("拥塞避免应加一：%d", s.CWnd)
	}
	s.OnLoss()
	if s.CWnd != 4 || s.Ssthresh != 4 {
		t.Fatalf("丢包应减半：%d %d", s.CWnd, s.Ssthresh)
	}
	if _, err := New(0, 8); err != model.ErrBadOption {
		t.Fatal("零窗口应报错")
	}
}
