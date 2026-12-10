// Package tcpwindow 估算发送窗口与可发字节。
package tcpwindow

import "gonet/internal/model"

// State 是连接窗口状态。
type State struct {
	CongWin  int
	PeerWin  int
	InFlight int
}

// Flight 返回在途字节；Window 返回可用窗口。
func (s State) Flight() int { return s.InFlight }

// Window 返回 min(拥塞窗口, 对端窗口)。
func (s State) Window() int {
	if s.CongWin < s.PeerWin {
		return s.CongWin
	}
	return s.PeerWin
}

// CanSend 返回还能发多少字节。
func (s State) CanSend() (int, error) {
	if s.CongWin <= 0 || s.PeerWin < 0 || s.InFlight < 0 {
		return 0, model.ErrBadOption
	}
	avail := s.Window() - s.InFlight
	if avail < 0 {
		return 0, nil
	}
	return avail, nil
}

// OnAck 收到确认后缩小在途。
func (s *State) OnAck(n int) {
	s.InFlight -= n
	if s.InFlight < 0 {
		s.InFlight = 0
	}
}

// OnSend 发送后增加在途，超过窗口返回 ErrFull。
func (s *State) OnSend(n int) error {
	if n <= 0 {
		return model.ErrBadOption
	}
	if s.InFlight+n > s.Window() {
		return model.ErrFull
	}
	s.InFlight += n
	return nil
}
