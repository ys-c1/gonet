package poller

import (
	"context"
	"sync"
	"time"
)

// ChanWaiter 是基于内存就绪集合的 Waiter 实现，用于测试、仿真与
// 非 epoll 平台。它对同一 FD 的重复 Notify 做合并（就绪是电平状态，
// 合并唤醒安全——DrainFD 每次都会排空到 EAGAIN），且 Notify 永不丢弃
// “集合里尚未被取走”的 FD。
type ChanWaiter struct {
	mu     sync.Mutex
	ready  map[int]struct{}
	kick   chan struct{}
	closed bool
}

// NewChanWaiter 创建等待源。kick 容量为 1 用于边沿触发“有新就绪”信号。
func NewChanWaiter() *ChanWaiter {
	return &ChanWaiter{
		ready: make(map[int]struct{}),
		kick:  make(chan struct{}, 1),
	}
}

// Notify 标记 fd 就绪并唤醒一个等待中的 Wait。可由任意多个 goroutine 并发调用。
func (w *ChanWaiter) Notify(fd int) {
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return
	}
	w.ready[fd] = struct{}{}
	w.mu.Unlock()
	select {
	case w.kick <- struct{}{}:
	default: // 已有待处理 kick；就绪集合本身已记录 fd，不会丢
	}
}

// Wait 取走当前全部就绪 FD；没有就绪时阻塞到 kick、超时或 ctx 取消。
func (w *ChanWaiter) Wait(ctx context.Context, timeout time.Duration) ([]int, error) {
	if fds := w.takeReady(); len(fds) > 0 {
		return fds, nil
	}
	if timeout <= 0 {
		timeout = 100 * time.Millisecond
	}
	t := time.NewTimer(timeout)
	defer t.Stop()
	select {
	case <-w.kick:
	case <-t.C:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return w.takeReady(), nil
}

func (w *ChanWaiter) takeReady() []int {
	w.mu.Lock()
	defer w.mu.Unlock()
	if len(w.ready) == 0 {
		return nil
	}
	fds := make([]int, 0, len(w.ready))
	for fd := range w.ready {
		fds = append(fds, fd)
	}
	w.ready = make(map[int]struct{})
	return fds
}

// Close 标记关闭；后续 Notify 变为 no-op。
func (w *ChanWaiter) Close() error {
	w.mu.Lock()
	w.closed = true
	w.mu.Unlock()
	return nil
}
