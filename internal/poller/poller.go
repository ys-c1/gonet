// Package poller 模拟边沿与水平触发的事件派发。
package poller

// Mode 是触发模式。
type Mode int

const (
	Level Mode = iota
	Edge
)

// Event 是一次可读事件。
type Event struct {
	FD    int
	Bytes int
}

// Dispatch 返回本轮应派发的事件。
func Dispatch(evs []Event, mode Mode, lastRead int) []Event {
	if mode == Level {
		return append([]Event(nil), evs...)
	}
	if lastRead <= 0 {
		return append([]Event(nil), evs...)
	}
	var out []Event
	for _, e := range evs {
		if e.Bytes > lastRead {
			out = append(out, e)
		}
	}
	return out
}

// Drained 判断边沿模式下缓冲是否已读空。
func Drained(e Event, read int) bool { return read >= e.Bytes }
