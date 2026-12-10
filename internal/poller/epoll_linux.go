//go:build linux

package poller

import (
	"context"
	"errors"
	"io"
	"syscall"
	"time"
)

// EpollEvent 是一次 epoll_wait 返回的就绪事件（FD + 原始事件位）。
type EpollEvent struct {
	FD     int
	Events uint32
}

// epollEdge 是 EPOLLET 的 uint32 位形式（syscall.EPOLLET 以负常量给出，
// 直接参与 uint32 运算会触发常量溢出）。
const epollEdge uint32 = 0x80000000

// Epoll 是对 Linux epoll 的最小封装，用于把“边沿触发 + drain 到 EAGAIN”
// 策略落到真实内核事件机制上。
type Epoll struct {
	fd int
}

// NewEpoll 创建 epoll 实例。
func NewEpoll() (*Epoll, error) {
	fd, err := syscall.EpollCreate1(0)
	if err != nil {
		return nil, err
	}
	return &Epoll{fd: fd}, nil
}

// FD 返回 epoll 实例自身的 fd（一般只用于关闭/调试）。
func (e *Epoll) FD() int { return e.fd }

// Add 把 fd 加入 epoll。edge=true 使用 EPOLLET（边沿触发），
// 并始终关心 EPOLLIN / EPOLLRDHUP。
func (e *Epoll) Add(fd int, edge bool) error {
	ev := syscall.EpollEvent{Events: syscall.EPOLLIN | syscall.EPOLLRDHUP, Fd: int32(fd)}
	if edge {
		ev.Events |= epollEdge
	}
	return syscall.EpollCtl(e.fd, syscall.EPOLL_CTL_ADD, fd, &ev)
}

// Mod 修改已注册 fd 的触发模式/事件位。
func (e *Epoll) Mod(fd int, edge bool) error {
	ev := syscall.EpollEvent{Events: syscall.EPOLLIN | syscall.EPOLLRDHUP, Fd: int32(fd)}
	if edge {
		ev.Events |= epollEdge
	}
	return syscall.EpollCtl(e.fd, syscall.EPOLL_CTL_MOD, fd, &ev)
}

// Del 从 epoll 移除 fd。
func (e *Epoll) Del(fd int) error {
	return syscall.EpollCtl(e.fd, syscall.EPOLL_CTL_DEL, fd, nil)
}

// Wait 最多等待 timeoutMS 毫秒，返回就绪事件。被信号中断时返回空切片、nil。
func (e *Epoll) Wait(timeoutMS int) ([]EpollEvent, error) {
	if timeoutMS < 0 {
		timeoutMS = -1
	}
	raw := make([]syscall.EpollEvent, 256)
	n, err := syscall.EpollWait(e.fd, raw, timeoutMS)
	if err != nil {
		if errors.Is(err, syscall.EINTR) {
			return nil, nil
		}
		return nil, err
	}
	out := make([]EpollEvent, 0, n)
	for i := 0; i < n; i++ {
		out = append(out, EpollEvent{FD: int(raw[i].Fd), Events: uint32(raw[i].Events)})
	}
	return out, nil
}

// Close 关闭 epoll fd。
func (e *Epoll) Close() error { return syscall.Close(e.fd) }

// EpollReadFunc 返回通过裸 syscall.Read 进行的非阻塞读。
// 前提：fd 已是 SOCK_NONBLOCK（Go net 包的 TCPConn 满足），
// 且该 fd 的读路径只由本 Dispatcher 使用（不要同时调用 conn.Read）。
// EAGAIN/EWOULDBLOCK 被映射为 ErrWouldBlock，作为 drain 结束信号。
func EpollReadFunc() ReadFunc {
	return func(fd int, p []byte) (int, error) {
		n, err := syscall.Read(fd, p)
		if err != nil {
			if errors.Is(err, syscall.EAGAIN) || errors.Is(err, syscall.EWOULDBLOCK) {
				return 0, ErrWouldBlock
			}
			return 0, err
		}
		if n == 0 {
			return 0, io.EOF
		}
		return n, nil
	}
}

// EpollWaiter 把 Epoll 适配为 Waiter；为响应 ctx 取消，内部以不超过
// 50ms 的分片超时轮询 epoll_wait。
type EpollWaiter struct {
	ep *Epoll
}

// NewEpollWaiter 包装已有 Epoll。
func NewEpollWaiter(ep *Epoll) *EpollWaiter { return &EpollWaiter{ep: ep} }

// Wait 实现 Waiter。
func (w *EpollWaiter) Wait(ctx context.Context, timeout time.Duration) ([]int, error) {
	ms := int(timeout.Milliseconds())
	if ms <= 0 {
		ms = 100
	}
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		chunk := ms
		if chunk > 50 {
			chunk = 50
		}
		evs, err := w.ep.Wait(chunk)
		if err != nil {
			return nil, err
		}
		if len(evs) > 0 {
			fds := make([]int, 0, len(evs))
			for _, ev := range evs {
				fds = append(fds, ev.FD)
			}
			return fds, nil
		}
	}
}

// Close 关闭底层 Epoll。
func (w *EpollWaiter) Close() error { return w.ep.Close() }
