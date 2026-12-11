// Package flowctl 做流控窗口与配额。
package flowctl

import "gonet/internal/model"

// Window 是流窗口。
type Window struct {
	Limit int
	Used  int
}

// Acquire 申请配额。
func (w *Window) Acquire(n int) error {
	if n <= 0 || w.Limit <= 0 {
		return model.ErrBadOption
	}
	if w.Used+n > w.Limit {
		return model.ErrFull
	}
	w.Used += n
	return nil
}

// Release 归还配额。
func (w *Window) Release(n int) {
	if n <= 0 {
		return
	}
	w.Used -= n
	if w.Used < 0 {
		w.Used = 0
	}
}

// Update 调整上限，已用超过新上限时收紧可用量。
func (w *Window) Update(limit int) error {
	if limit <= 0 {
		return model.ErrBadOption
	}
	w.Limit = limit
	return nil
}

// Available 返回可用配额，不会为负。
func (w *Window) Available() int {
	v := w.Limit - w.Used
	if v < 0 {
		return 0
	}
	return v
}
