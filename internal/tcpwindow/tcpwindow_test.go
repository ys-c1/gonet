package tcpwindow

import (
	"testing"

	"gonet/internal/model"
)

func TestWindow(t *testing.T) {
	s := State{CongWin: 100, PeerWin: 60, InFlight: 20}
	if s.Window() != 60 {
		t.Fatalf("窗口应为 60：%d", s.Window())
	}
	if n, err := s.CanSend(); err != nil || n != 40 {
		t.Fatalf("可发应为 40：%d %v", n, err)
	}
	if err := s.OnSend(50); err != model.ErrFull {
		t.Fatalf("超窗应报错：%v", err)
	}
	if err := s.OnSend(30); err != nil {
		t.Fatal(err)
	}
	s.OnAck(50)
	if s.Flight() != 0 {
		t.Fatalf("确认后不应为负：%d", s.Flight())
	}
}
