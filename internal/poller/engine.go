package poller

import (
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"time"
)

// ErrWouldBlock 表示非阻塞读已把当前可读字节全部取空（对应 Linux 的
// EAGAIN/EWOULDBLOCK）。边沿触发模式下，只有读到这个信号才允许结束
// 本轮 drain——这是“ET 不丢事件”的关键动作。
var ErrWouldBlock = errors.New("poller: 非阻塞读暂无数据（EAGAIN）")

// ErrMemoryBudget 表示触发了派发器的全局记账内存上限（过载保护）。
var ErrMemoryBudget = errors.New("poller: 超过内存记账预算")

// ErrDrainLimit 表示单个 FD 单次唤醒的 drain 读次数超过安全上限。
var ErrDrainLimit = errors.New("poller: 单轮 drain 读次数超过安全上限")

// ReadFunc 对一个已就绪 FD 执行一次非阻塞读：
//   - n>0 时返回读到的字节；
//   - 缓冲读空时返回 0 与 ErrWouldBlock；
//   - 对端关闭时返回 0 与 io.EOF；
//   - 其它错误原样返回。
type ReadFunc func(fd int, p []byte) (int, error)

// Waiter 是就绪事件源（epoll / 内存队列 / 测试桩）。
// Wait 阻塞等待至多 timeout；timeout<=0 时由实现决定（通常短轮询），
// ctx 取消必须能让 Wait 返回 ctx.Err()。
type Waiter interface {
	Wait(ctx context.Context, timeout time.Duration) ([]int, error)
	Close() error
}

// Handler 处理一个重组完成的帧。seq 在整个派发器内单调递增，
// payload 归 Handler 所有（同步路径是重组器副本，worker 路径是独立任务副本）。
type Handler func(fd int, seq uint64, payload []byte)

// Config 是 Dispatcher 的配置。零值由 NewDispatcher 归一化为默认值。
type Config struct {
	ReadBufferSize int           // 每次 Read 的暂存缓冲，默认 8192
	MaxFrame       int           // 单帧载荷上限，默认 DefaultMaxFramePayload
	MaxPending     int           // 单 FD 半包缓冲上限，默认 DefaultMaxPendingPerFD
	MaxDrainReads  int           // 单 FD 单轮 drain 的读次数安全上限
	MemoryBudget   int64         // 引擎记账内存硬上限，<=0 不限
	Workers        int           // 帧处理 worker 数；0 表示在派发循环内同步处理
	WorkerQueue    int           // worker 任务队列容量（按任务数），默认 Workers*16
	WaitTimeout    time.Duration // 无事件时 Wait 的最长阻塞，默认 100ms
	Handler        Handler       // 帧处理回调
	Stats          *Stats        // 计数集合，nil 时新建
}

// Option 配置 Dispatcher。
type Option func(*Config)

// WithReadBufferSize 设置读暂存大小。
func WithReadBufferSize(n int) Option { return func(c *Config) { c.ReadBufferSize = n } }

// WithFrameLimits 设置单帧与单 FD 待重组上限。
func WithFrameLimits(maxFrame, maxPending int) Option {
	return func(c *Config) { c.MaxFrame = maxFrame; c.MaxPending = maxPending }
}

// WithMemoryBudget 设置引擎记账内存硬上限（字节）。
func WithMemoryBudget(n int64) Option { return func(c *Config) { c.MemoryBudget = n } }

// WithWorkers 启用 n 个并发帧处理 worker（0 = 同步派发）。
func WithWorkers(n int) Option { return func(c *Config) { c.Workers = n } }

// WithWaitTimeout 设置 Wait 超时。
func WithWaitTimeout(d time.Duration) Option { return func(c *Config) { c.WaitTimeout = d } }

// WithHandler 设置帧处理回调。
func WithHandler(h Handler) Option { return func(c *Config) { c.Handler = h } }

// WithStats 注入外部 Stats（便于多个组件共享计数）。
func WithStats(s *Stats) Option { return func(c *Config) { c.Stats = s } }

type frameJob struct {
	fd      int
	seq     uint64
	payload []byte
}

// Dispatcher 实现题目要求的派发策略：
//
//	就绪源以边沿（或等效的“就绪唤醒”）通知 FD -> 对每个就绪 FD
//	循环非阻塞读直到 EAGAIN（drain-to-empty）-> 字节喂入每-FD
//	Assembler 切帧 -> 帧同步或经 worker 池派发。
//
// 这条路径同时拿到了两种触发模式的优点：ET 式的低唤醒频率（空闲时
// 阻塞在 Wait，CPU 占用接近 0）与 LT 式的不丢数据（每次唤醒必把
// 内核缓冲排空，半包留在重组器里跨 Read 拼接）。
type Dispatcher struct {
	cfg    Config
	read   ReadFunc
	waiter Waiter
	stats  *Stats

	regMu      sync.Mutex
	assemblers map[int]*Assembler

	seq atomic.Uint64

	jobCh chan frameJob
	jobWG sync.WaitGroup

	poolOnce  sync.Once
	closeOnce sync.Once
	closed    atomic.Bool
}

// NewDispatcher 创建派发器。waiter 提供就绪 FD，read 执行非阻塞读。
func NewDispatcher(waiter Waiter, read ReadFunc, opts ...Option) *Dispatcher {
	cfg := Config{}
	for _, o := range opts {
		o(&cfg)
	}
	if cfg.ReadBufferSize <= 0 {
		cfg.ReadBufferSize = 8 << 10
	}
	if cfg.MaxFrame <= 0 {
		cfg.MaxFrame = DefaultMaxFramePayload
	}
	if cfg.MaxPending <= 0 {
		cfg.MaxPending = DefaultMaxPendingPerFD
	}
	if cfg.MaxDrainReads <= 0 {
		cfg.MaxDrainReads = 1 << 18 // 262144 次 × 8KiB ≈ 2GiB，远超任何真实 FD 缓冲
	}
	if cfg.WaitTimeout <= 0 {
		cfg.WaitTimeout = 100 * time.Millisecond
	}
	if cfg.Stats == nil {
		cfg.Stats = NewStats()
	}
	d := &Dispatcher{
		cfg:        cfg,
		read:       read,
		waiter:     waiter,
		stats:      cfg.Stats,
		assemblers: make(map[int]*Assembler),
	}
	if cfg.Workers > 0 {
		q := cfg.WorkerQueue
		if q <= 0 {
			q = cfg.Workers * 16
		}
		d.jobCh = make(chan frameJob, q)
		d.startPool()
	}
	return d
}

// Stats 返回计数集合。
func (d *Dispatcher) Stats() *Stats { return d.stats }

// RegisterFD 为 FD 建立重组器（幂等）。
func (d *Dispatcher) RegisterFD(fd int) *Assembler {
	d.regMu.Lock()
	defer d.regMu.Unlock()
	a, ok := d.assemblers[fd]
	if !ok {
		a = NewAssembler(d.cfg.MaxFrame, d.cfg.MaxPending)
		d.assemblers[fd] = a
	}
	return a
}

// UnregisterFD 移除 FD 的重组器并释放其记账字节。
func (d *Dispatcher) UnregisterFD(fd int) {
	d.regMu.Lock()
	a, ok := d.assemblers[fd]
	if ok {
		delete(d.assemblers, fd)
	}
	d.regMu.Unlock()
	if ok {
		d.stats.ReleaseMem(int64(a.Pending()))
	}
}

func (d *Dispatcher) assemblerFor(fd int) *Assembler {
	d.regMu.Lock()
	defer d.regMu.Unlock()
	a, ok := d.assemblers[fd]
	if !ok {
		a = NewAssembler(d.cfg.MaxFrame, d.cfg.MaxPending)
		d.assemblers[fd] = a
	}
	return a
}

func (d *Dispatcher) startPool() {
	d.poolOnce.Do(func() {
		for w := 0; w < d.cfg.Workers; w++ {
			go d.worker()
		}
	})
}

func (d *Dispatcher) worker() {
	for job := range d.jobCh {
		d.handle(job.fd, job.seq, job.payload)
		d.stats.ReleaseMem(int64(len(job.payload)))
		d.jobWG.Done()
	}
}

// WaitIdle 等待所有进入 worker 池的帧处理完成（同步模式立即返回）。
func (d *Dispatcher) WaitIdle() { d.jobWG.Wait() }

// Close 停止 worker 池：关闭任务队列并等待在途帧处理完毕。
// 不关闭外部传入的 Waiter（其生命周期由调用方管理）。幂等。
func (d *Dispatcher) Close() {
	d.closeOnce.Do(func() {
		d.closed.Store(true)
		if d.jobCh != nil {
			close(d.jobCh)
		}
	})
	d.jobWG.Wait()
}

// Run 运行派发循环直到 ctx 取消或 Waiter 返回致命错误。
// 空闲时阻塞在 Wait 中，不做轮询自旋。
func (d *Dispatcher) Run(ctx context.Context) error {
	scratch := make([]byte, d.cfg.ReadBufferSize)
	for {
		if d.closed.Load() {
			return nil
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		fds, err := d.waiter.Wait(ctx, d.cfg.WaitTimeout)
		d.stats.addNotifications(1)
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return err
			}
			d.stats.addErrors(1)
			// 就绪源临时故障：退避后继续，避免热自旋。
			select {
			case <-time.After(10 * time.Millisecond):
			case <-ctx.Done():
				return ctx.Err()
			}
			continue
		}
		d.stats.addRounds(1)
		for _, fd := range fds {
			if err := ctx.Err(); err != nil {
				return err
			}
			d.stats.addReadyFDs(1)
			if err := d.drainFD(fd, scratch); err != nil {
				// 单 FD 错误（帧非法/超预算/读错误）不影响其它 FD；
				// 计数已在 drainFD 内登记，这里继续循环。
				_ = err
			}
		}
	}
}

// DrainFD 排空一个就绪 FD 直到 EAGAIN（或 EOF/错误）。
// 供自定义循环与测试直接调用；并发调用不同 FD 是安全的，
// 同一 FD 不应被并发 drain（与单连接读路径串行化一致）。
func (d *Dispatcher) DrainFD(fd int) error {
	return d.drainFD(fd, make([]byte, d.cfg.ReadBufferSize))
}

// drainFD 是“边沿触发 + 必须排空”策略的落点。
func (d *Dispatcher) drainFD(fd int, scratch []byte) error {
	a := d.assemblerFor(fd)
	for reads := 0; ; reads++ {
		if reads >= d.cfg.MaxDrainReads {
			d.stats.addErrors(1)
			return ErrDrainLimit
		}
		d.stats.addDrainLoops(1)
		n, rerr := d.read(fd, scratch)
		d.stats.addReadCalls(1)
		if n > 0 {
			d.stats.addBytesRead(uint64(n))
			if d.cfg.MemoryBudget > 0 && d.stats.MemUsed()+int64(n) > d.cfg.MemoryBudget {
				d.stats.addBufferRejects(1)
				d.stats.addErrors(1)
				return ErrMemoryBudget
			}
			before := a.Pending()
			frames, perr := a.Push(scratch[:n])
			after := a.Pending()
			if delta := after - before; delta > 0 {
				d.stats.AddMem(int64(delta))
			} else if delta < 0 {
				d.stats.ReleaseMem(int64(-delta))
			}
			for _, f := range frames {
				d.deliver(fd, f)
			}
			if perr != nil {
				// 非法帧/缓冲上限：统计并摘除该 FD 的重组状态，
				// 上层（真实 reactor）可据此关闭连接。
				d.stats.addErrors(1)
				d.UnregisterFD(fd)
				return perr
			}
		}
		switch {
		case rerr == nil && n == 0:
			// 某些 ReadFunc 以 (0,nil) 表示 EOF。
			d.stats.addEOF(1)
			d.UnregisterFD(fd)
			return io.EOF
		case rerr != nil:
			if errors.Is(rerr, ErrWouldBlock) {
				d.stats.addWouldBlock(1)
				return nil // 已排空：ET 下本轮责任完成
			}
			if errors.Is(rerr, io.EOF) {
				d.stats.addEOF(1)
				d.UnregisterFD(fd)
				return rerr
			}
			d.stats.addErrors(1)
			return rerr
		}
	}
}

// deliver 把一个完整帧交给同步回调或 worker 池。
func (d *Dispatcher) deliver(fd int, payload []byte) {
	seq := d.seq.Add(1)
	d.stats.addFrames(1)
	d.stats.addFrameBytes(uint64(len(payload)))
	d.stats.AddMem(int64(len(payload))) // 在途帧副本记账，处理完释放
	if d.cfg.Workers <= 0 || d.cfg.Handler == nil {
		d.handle(fd, seq, payload)
		d.stats.ReleaseMem(int64(len(payload)))
		return
	}
	d.jobWG.Add(1)
	d.stats.addWorkerJobs(1)
	d.jobCh <- frameJob{fd: fd, seq: seq, payload: payload}
}

func (d *Dispatcher) handle(fd int, seq uint64, payload []byte) {
	d.stats.addDispatched(1)
	if d.cfg.Handler != nil {
		d.cfg.Handler(fd, seq, payload)
	}
}
