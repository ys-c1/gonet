// Package congestion 做拥塞窗口增长与门限切换。
package congestion

import "gonet/internal/model"

// State 是拥塞状态。
type State struct {
	CWnd     int
	Ssthresh int
	InSlow   bool
}

// New 建状态。
func New(cwnd, ssthresh int) (*State, error) {
	if cwnd <= 0 || ssthresh <= 0 {
		return nil, model.ErrBadOption
	}
	return &State{CWnd: cwnd, Ssthresh: ssthresh, InSlow: cwnd < ssthresh}, nil
}

// OnAck 慢启动翻倍，拥塞避免加一。
func (s *State) OnAck() {
	if s.InSlow {
		s.CWnd *= 2
		if s.CWnd >= s.Ssthresh {
			s.CWnd = s.Ssthresh
			s.InSlow = false
		}
		return
	}
	s.CWnd++
}

// OnLoss 丢包后门限与窗口减半。
func (s *State) OnLoss() {
	s.Ssthresh = s.CWnd / 2
	if s.Ssthresh < 2 {
		s.Ssthresh = 2
	}
	s.CWnd = s.Ssthresh
	s.InSlow = false
}
