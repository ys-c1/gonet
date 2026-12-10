// Package dedup 做幂等去重窗口。
package dedup

import "gonet/internal/model"

// Window 是滑动去重窗口。
type Window struct {
	ttl  int
	seen map[string]int
}

// New 建窗口。
func New(ttl int) (*Window, error) {
	if ttl <= 0 {
		return nil, model.ErrBadOption
	}
	return &Window{ttl: ttl, seen: map[string]int{}}, nil
}

// Seen 记录一次投递，返回是否重复。
func (w *Window) Seen(key string, now int) bool {
	if at, ok := w.seen[key]; ok && now-at < w.ttl {
		return true
	}
	w.seen[key] = now
	return false
}

// Prune 清理过期键，返回清理数。
func (w *Window) Prune(now int) int {
	n := 0
	for k, at := range w.seen {
		if now-at >= w.ttl {
			delete(w.seen, k)
			n++
		}
	}
	return n
}

// Len 返回窗口内键数。
func (w *Window) Len() int { return len(w.seen) }
