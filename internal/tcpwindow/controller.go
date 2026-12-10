package tcpwindow

import (
	"sync"

	"gonet/internal/model"
)

// Controller 是并发安全的发送窗口记账器。
//
// 它把题目里的窗口不变量收敛到一把互斥锁内：
//
//	Window   = min(CongWin, PeerWin)
//	Available = Window - InFlight
//
// 任何发送都必须先在锁内“预留”字节：预留成功后 InFlight 才增加，
// 因此多个发送 goroutine 并发调用时，InFlight 在任意时刻都不会超过 Window，
// 窗口计数（Reserved/Acked/InFlight）始终一致。窗口为 0 时发送方在
// sync.Cond 上休眠，由 ACK 或对端窗口更新唤醒，不做忙等，长期运行不退化。
//
// Controller 是原 State（纯值记账、单 goroutine 使用）的并发版本；
// 两者的窗口语义完全一致，State 上既有的 TestWindow 契约保持不变。
type Controller struct {
	mu   sync.Mutex
	cond *sync.Cond

	cong   int
	peer   int
	flight int
	closed bool

	reserved   int64 // 累计获准预留的字节
	acked      int64 // 累计确认的字节
	grantCalls int64 // 预留/获准次数
	waitBlocks int64 // 因窗口不足而进入等待的次数
	zeroWaits  int64 // 其中 Window==0 的等待次数
	maxFlight  int   // 观测到的最大在途字节
	maxWindow  int   // 观测到的最大窗口
	violations int64 // 记账不变量被破坏的次数（正常运行必须为 0）
}

// ControllerConfig 是 Controller 的构造参数。
type ControllerConfig struct {
	// CongWin 拥塞窗口（字节），必须为正。
	CongWin int
	// PeerWin 对端通告窗口（字节），可以为 0（连接初始或对端缓存满）。
	PeerWin int
}

// ControllerStats 是窗口记账的一致性快照，全部字段在同一把锁内取出。
type ControllerStats struct {
	CongWin         int   `json:"congWin"`
	PeerWin         int   `json:"peerWin"`
	InFlight        int   `json:"inFlight"`
	Window          int   `json:"window"`
	Available       int   `json:"available"`
	ReservedBytes   int64 `json:"reservedBytes"`
	AckedBytes      int64 `json:"ackedBytes"`
	GrantCalls      int64 `json:"grantCalls"`
	WaitBlocks      int64 `json:"waitBlocks"`
	ZeroWindowWaits int64 `json:"zeroWindowWaits"`
	MaxInFlight     int   `json:"maxInFlight"`
	MaxWindow       int   `json:"maxWindow"`
	Violations      int64 `json:"violations"`
	Closed          bool  `json:"closed"`
}

// NewController 创建窗口控制器。CongWin 必须为正，PeerWin 不允许为负。
func NewController(congWin, peerWin int) (*Controller, error) {
	if congWin <= 0 {
		return nil, model.ErrBadOption
	}
	if peerWin < 0 {
		return nil, model.ErrBadOption
	}
	c := &Controller{
		cong:      congWin,
		peer:      peerWin,
		maxWindow: minInt(congWin, peerWin),
	}
	c.cond = sync.NewCond(&c.mu)
	return c, nil
}

// NewControllerConfig 从配置创建控制器，零值字段取保守默认。
func NewControllerConfig(cfg ControllerConfig) (*Controller, error) {
	if cfg.CongWin <= 0 {
		cfg.CongWin = DefaultCongWin
	}
	if cfg.PeerWin < 0 {
		return nil, model.ErrBadOption
	}
	return NewController(cfg.CongWin, cfg.PeerWin)
}

const (
	// DefaultCongWin 是验收场景默认的拥塞窗口（8 MiB），
	// 足以让 90MB/s 链路保持流水线满载，同时远低于 32MB 内存预算。
	DefaultCongWin = 8 << 20
	// DefaultRecvBuffer 是默认接收缓存（8 MiB），也是初始对端窗口。
	DefaultRecvBuffer = 8 << 20
	// MaxSegment 是单段最大字节数（256 KiB）。大块发送减少每字节记账开销，
	// 但实际预留量始终受 Available 限制，所以 60 字节小窗口也能正确分段。
	MaxSegment = 256 << 10
)

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}

func (c *Controller) windowLocked() int { return minInt(c.cong, c.peer) }

// Window 返回当前发送窗口 min(CongWin, PeerWin)。
func (c *Controller) Window() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.windowLocked()
}

// InFlight 返回当前在途字节。
func (c *Controller) InFlight() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.flight
}

// Available 返回还可发送的字节数（不为负）。
func (c *Controller) Available() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	av := c.windowLocked() - c.flight
	if av < 0 {
		return 0
	}
	return av
}

// Snapshot 返回一份一致的统计快照。
func (c *Controller) Snapshot() ControllerStats {
	c.mu.Lock()
	defer c.mu.Unlock()
	w := c.windowLocked()
	av := w - c.flight
	if av < 0 {
		av = 0
	}
	return ControllerStats{
		CongWin:         c.cong,
		PeerWin:         c.peer,
		InFlight:        c.flight,
		Window:          w,
		Available:       av,
		ReservedBytes:   c.reserved,
		AckedBytes:      c.acked,
		GrantCalls:      c.grantCalls,
		WaitBlocks:      c.waitBlocks,
		ZeroWindowWaits: c.zeroWaits,
		MaxInFlight:     c.maxFlight,
		MaxWindow:       c.maxWindow,
		Violations:      c.violations,
		Closed:          c.closed,
	}
}

// SetPeerWin 更新对端通告窗口（接收缓存空闲字节），并唤醒等待的发送方。
// 传入 0 即进入“窗口为零”边界；窗口重新变大时 Cond 广播让发送继续。
func (c *Controller) SetPeerWin(n int) error {
	if n < 0 {
		return model.ErrBadOption
	}
	c.mu.Lock()
	c.peer = n
	if w := c.windowLocked(); w > c.maxWindow {
		c.maxWindow = w
	}
	c.cond.Broadcast()
	c.mu.Unlock()
	return nil
}

// SetCongWin 更新拥塞窗口。
func (c *Controller) SetCongWin(n int) error {
	if n <= 0 {
		return model.ErrBadOption
	}
	c.mu.Lock()
	c.cong = n
	if w := c.windowLocked(); w > c.maxWindow {
		c.maxWindow = w
	}
	c.cond.Broadcast()
	c.mu.Unlock()
	return nil
}

// Reserve 严格预留 n 字节：若 InFlight+n 超过当前窗口，返回 model.ErrFull
// 且状态不变；否则在锁内增加 InFlight。它是 State.OnSend 的并发安全版本，
// 也是“发送量不超过窗口”这一硬门的执行点。
func (c *Controller) Reserve(n int) error {
	if n <= 0 {
		return model.ErrBadOption
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return model.ErrClosed
	}
	w := c.windowLocked()
	if c.flight < 0 || c.flight > w {
		c.violations++
	}
	if c.flight+n > w {
		return model.ErrFull
	}
	c.flight += n
	c.reserved += int64(n)
	c.grantCalls++
	if c.flight > c.maxFlight {
		c.maxFlight = c.flight
	}
	return nil
}

// Grant 非阻塞地预留至多 maxN 字节，返回实际预留量。窗口不足时返回 0，
// 调用方可以据此选择等待（WaitGrant）或做别的事。
func (c *Controller) Grant(maxN int) int {
	if maxN <= 0 {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return 0
	}
	av := c.windowLocked() - c.flight
	if av <= 0 {
		return 0
	}
	g := minInt(maxN, av)
	c.flight += g
	c.reserved += int64(g)
	c.grantCalls++
	if c.flight > c.maxFlight {
		c.maxFlight = c.flight
	}
	return g
}

// WaitGrant 阻塞到窗口可用，然后预留至多 maxN 字节并返回获准字节数。
//
// 窗口为零（或在途占满窗口）时，goroutine 在 Cond 上睡眠，不占 CPU；
// Ack / ReportArrival / SetPeerWin / Close 会广播唤醒。虚假唤醒由 for 循环
// 重新检查条件处理。这保证“窗口为零边界上长期运行”既不忙等也不丢唤醒。
func (c *Controller) WaitGrant(maxN int) (int, error) {
	if maxN <= 0 {
		return 0, model.ErrBadOption
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for {
		if c.closed {
			return 0, model.ErrClosed
		}
		w := c.windowLocked()
		av := w - c.flight
		if av > 0 {
			g := minInt(maxN, av)
			c.flight += g
			c.reserved += int64(g)
			c.grantCalls++
			if c.flight > c.maxFlight {
				c.maxFlight = c.flight
			}
			return g, nil
		}
		c.waitBlocks++
		if w == 0 {
			c.zeroWaits++
		}
		c.cond.Wait()
	}
}

// Ack 确认 n 字节，缩小在途并唤醒发送方。与 State.OnAck 一样做防御性钳制，
// 正常流水线使用 ReportArrival/AckExact 做精确平衡记账。
func (c *Controller) Ack(n int) {
	if n <= 0 {
		return
	}
	c.mu.Lock()
	c.acked += int64(n)
	c.flight -= n
	if c.flight < 0 {
		c.flight = 0
	}
	c.cond.Broadcast()
	c.mu.Unlock()
}

// AckExact 精确确认 n 字节：n 超过当前在途时返回 model.ErrConflict，
// 用于要求 Reserved==Acked==InFlight 恒等式的并发验收场景。
func (c *Controller) AckExact(n int) error {
	if n <= 0 {
		return model.ErrBadOption
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return model.ErrClosed
	}
	if n > c.flight {
		c.violations++
		return model.ErrConflict
	}
	c.flight -= n
	c.acked += int64(n)
	c.cond.Broadcast()
	return nil
}

// ReportArrival 由接收侧在一段数据写入接收环之后调用，在同一把锁内完成：
//
//   - 确认 n 字节（它们已离开链路、进入接收缓存），InFlight 减少；
//   - 通告接收环当前空闲字节 free 作为新的 PeerWin。
//
// 两步原子化很关键：若先改窗口后记账，并发发送方可能看到“窗口已开大、
// 但到达字节仍算在途”的中间态；合并后窗口不变量在任意锁边界都成立。
func (c *Controller) ReportArrival(n, free int) error {
	if n <= 0 || free < 0 {
		return model.ErrBadOption
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if n > c.flight {
		c.violations++
	}
	c.flight -= n
	if c.flight < 0 {
		c.flight = 0
	}
	c.acked += int64(n)
	c.peer = free
	w := c.windowLocked()
	if c.flight > w {
		c.violations++
	}
	if w > c.maxWindow {
		c.maxWindow = w
	}
	c.cond.Broadcast()
	return nil
}

// Close 关闭控制器并唤醒所有等待者；之后 WaitGrant/Reserve 返回 ErrClosed。
func (c *Controller) Close() {
	c.mu.Lock()
	c.closed = true
	c.cond.Broadcast()
	c.mu.Unlock()
}

// Closed 返回控制器是否已关闭。
func (c *Controller) Closed() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closed
}
