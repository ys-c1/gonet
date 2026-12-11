// Package congestion 做拥塞窗口增长与门限切换。
package congestion

import "gonet/internal/model"

// State 是拥塞状态。
type State struct {
	CWnd     int
	Ssthresh int
	InSlow   bool
}

// New 建状态。新连接总是从慢启动开始：建连时 ssthresh 视为任意大，
// 不能因初始窗口取到最小值（如 cwnd=1 且 ssthresh=1）就落入拥塞避免，
// 否则窗口每 RTT 只线性加一，首字节时间被拖慢一个数量级。
func New(cwnd, ssthresh int) (*State, error) {
	if cwnd <= 0 || ssthresh <= 0 {
		return nil, model.ErrBadOption
	}
	return &State{CWnd: cwnd, Ssthresh: ssthresh, InSlow: true}, nil
}

// OnAck 慢启动翻倍，拥塞避免加一。已到门限的窗口只退出慢启动，
// 不向下钳位，避免恢复态在首个 ACK 上窗口崩塌。
func (s *State) OnAck() {
	if s.InSlow {
		if s.CWnd >= s.Ssthresh {
			s.InSlow = false
		} else {
			s.CWnd *= 2
			if s.CWnd > s.Ssthresh {
				s.CWnd = s.Ssthresh
			}
			if s.CWnd >= s.Ssthresh {
				s.InSlow = false
			}
			return
		}
	}
	s.CWnd++
}

// OnLoss 丢包后门限减半（向上取整，门限不低于窗口的一半）；窗口只降
// 不升，初始窗口取最小值（cwnd=1）时丢包不会反向抬窗。
func (s *State) OnLoss() {
	s.Ssthresh = (s.CWnd + 1) / 2
	if s.Ssthresh < 2 {
		s.Ssthresh = 2
	}
	if s.CWnd > s.Ssthresh {
		s.CWnd = s.Ssthresh
	}
	s.InSlow = s.CWnd < s.Ssthresh
}
