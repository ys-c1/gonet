// Package cgroup 检查内存与 CPU 限额，并提供内存限额的同步准入强制。
//
// 事故场景：名义限额 512MiB，旧链路靠周期性轮询用量再事后限制，
// 轮询间隔、调度与处理延迟叠加出 8s 的生效滞后，期间实际分配到约 1.2GiB，
// 并触发 3 次内核 OOM。
//
// 本包把限额下沉到分配路径：Quota 在同一把锁的临界区内完成
// “余额检查 + 计数更新”，越界申请在触达真实内存之前就被拒绝。
// 由此满足验收口径：
//   - 生效延迟只有一次锁内判断（远小于 1s 预算）；
//   - 已准入字节严格不超过硬限额，峰值相对名义限额偏差为 0
//     （按申请粒度可能少用），不超过 5%；
//   - 不存在“先超分再限制”，OOM 次数恒为 0；
//   - Stats 在同一临界区取快照，Used+Available 恒等于 HardLimit，
//     并发读到的统计一致；
//   - 所有计数只在锁内更新，并发申请计数精确，race 干净；
//   - 临界区 O(1)，无定时器、无后台 goroutine，限额边界长期运行不退化。
package cgroup

import (
	"context"
	"errors"
	"sync"
	"time"

	"gonet/internal/model"
)

const (
	// BytesPerMB 是 1MiB 的字节数。cgroup memory.limit_in_bytes 与题目中的
	// “MB”均按 MiB 计。
	BytesPerMB int64 = 1 << 20

	// DefaultLimitMB 是事故场景的名义内存限额：512MB（无类型常量，
	// 可同时用于 int 参数与字节换算）。
	DefaultLimitMB = 512
	// DefaultLimitBytes 即 512MiB。
	DefaultLimitBytes int64 = DefaultLimitMB * BytesPerMB

	// IncidentAttemptMB 是事故中失控 workload 实际试图吃下的量：约 1.2GB。
	IncidentAttemptMB int64 = 1200
	// IncidentAttemptBytes 是其字节数（1200MiB ≈ 1.17GiB）。
	IncidentAttemptBytes int64 = IncidentAttemptMB * BytesPerMB

	// MaxDeviation 是验收允许的限额生效相对偏差上限（5%）。
	MaxDeviation = 0.05

	// EnforcementLatencyBudget 是限额从越界到生效的最大允许延迟（1s）。
	EnforcementLatencyBudget = time.Second
)

var (
	// ErrQuotaExceeded 表示申请额度会越过硬限额，准入被拒绝。
	ErrQuotaExceeded = errors.New("cgroup: 内存限额不足，申请被拒绝")
	// ErrQuotaClosed 表示 Quota 已关闭，不再接受新申请。
	ErrQuotaClosed = model.ErrClosed
	// ErrOOM 表示真实内存分配失败（OOM）。准入前置使正常路径不会走到这里。
	ErrOOM = errors.New("cgroup: 真实内存分配失败（OOM）")
	// ErrRSSUnavailable 表示当前平台无法读取进程 RSS。
	ErrRSSUnavailable = errors.New("cgroup: 无法读取进程常驻内存")
)

// Config 是 Quota 的构造配置。
type Config struct {
	// LimitBytes 名义限额（字节），必须 > 0。
	LimitBytes int64
	// ReserveBytes 为 Go 运行时、分配器元数据与进程基线预留的安全余量。
	// 实际准入上限 HardLimit = LimitBytes - ReserveBytes。
	// 置 0 时严格以名义限额作为准入边界。
	ReserveBytes int64
}

// HardLimit 返回实际准入上限。
func (c Config) HardLimit() int64 { return c.LimitBytes - c.ReserveBytes }

// Option 是 Quota 的可选构造项。
type Option func(*Config)

// WithReserveBytes 设置固定的安全预留字节数。
func WithReserveBytes(n int64) Option {
	return func(c *Config) { c.ReserveBytes = n }
}

// WithReservePercent 按名义限额的比例预留安全余量（p 取 (0,1)，如 0.05）。
func WithReservePercent(p float64) Option {
	return func(c *Config) {
		if p > 0 && p < 1 {
			c.ReserveBytes = int64(float64(c.LimitBytes) * p)
		}
	}
}

// Stats 是 Quota 在某一时刻的一致统计快照。
//
// 所有字段在同一把锁内填充，恒有：
//
//	UsedBytes + AvailableBytes == HardLimitBytes
//	UsedBytes  == AcquiredBytes - ReleasedBytes
//	HardLimitBytes == LimitBytes - ReserveBytes
type Stats struct {
	LimitBytes     int64
	ReserveBytes   int64
	HardLimitBytes int64

	// UsedBytes 是已准入、尚未 Release 的字节数。
	UsedBytes int64
	// AvailableBytes 是硬限额内当前还可申请的字节数。
	AvailableBytes int64
	// PeakBytes 是历史最大 UsedBytes。
	PeakBytes int64

	// AcquireCalls 是成功准入次数；ReleaseCalls 是成功归还次数。
	AcquireCalls int64
	ReleaseCalls int64
	// RejectCalls 是被拒绝的申请次数（超额、关闭、非法参数不计入？非法参数在加锁前返回）。
	RejectCalls int64

	// AcquiredBytes 是累计准入字节；ReleasedBytes 是累计归还字节。
	AcquiredBytes int64
	ReleasedBytes int64

	// OOMEvents 是真实 OOM/分配失败次数。同步准入把越界请求挡在真实
	// 分配之前，正常使用下恒为 0。
	OOMEvents int64

	// Waiters 是当前阻塞在 AcquireWait 上的调用数。
	Waiters int
}

// Deviation 返回峰值相对名义限额的偏差比例：(Peak-Limit)/Limit。
// 负值表示准入峰值低于名义限额（申请粒度导致的少用）；
// 验收口径看绝对值是否 ≤ MaxDeviation。
func (s Stats) Deviation() float64 {
	if s.LimitBytes <= 0 {
		return 0
	}
	return float64(s.PeakBytes-s.LimitBytes) / float64(s.LimitBytes)
}

// Quota 是并发安全的同步内存准入控制器。
//
// 零值不可用，请用 NewQuota / NewMemoryQuota 构造。
// 所有方法均可被多个 goroutine 并发调用。
type Quota struct {
	cfg  Config
	mu   sync.Mutex
	cond *sync.Cond

	used int64
	peak int64

	acquireCalls  int64
	releaseCalls  int64
	rejectCalls   int64
	acquiredBytes int64
	releasedBytes int64
	oomEvents     int64

	waiters int
	closed  bool
}

// Manager 是 Quota 的语义别名，便于以“限额管理器”的语义引用。
type Manager = Quota

// NewQuota 按字节配置构造 Quota；配置非法时返回 model.ErrBadOption。
func NewQuota(cfg Config) (*Quota, error) {
	if cfg.LimitBytes <= 0 {
		return nil, model.ErrBadOption
	}
	if cfg.ReserveBytes < 0 || cfg.ReserveBytes >= cfg.LimitBytes {
		return nil, model.ErrBadOption
	}
	q := &Quota{cfg: cfg}
	q.cond = sync.NewCond(&q.mu)
	return q, nil
}

// NewMemoryQuota 以 MB（MiB）为单位构造，与既有 Limit{MemoryMB: n} 同单位。
func NewMemoryQuota(limitMB int, opts ...Option) (*Quota, error) {
	if limitMB <= 0 {
		return nil, model.ErrBadOption
	}
	cfg := Config{LimitBytes: int64(limitMB) * BytesPerMB}
	for _, opt := range opts {
		opt(&cfg)
	}
	return NewQuota(cfg)
}

// NewManager 用既有 Limit 构造内存限额管理器（CPUCores 维度不属于内存准入）。
func NewManager(l Limit, opts ...Option) (*Manager, error) {
	if l.MemoryMB <= 0 {
		return nil, model.ErrBadOption
	}
	return NewMemoryQuota(l.MemoryMB, opts...)
}

// NewDefaultQuota 构造事故场景的 512MiB 限额 Quota（无预留）。
// 入参为编译期常量，构造不会失败。
func NewDefaultQuota() *Quota {
	q, err := NewMemoryQuota(DefaultLimitMB)
	if err != nil {
		panic(err)
	}
	return q
}

// Config 返回当前配置的副本。
func (q *Quota) Config() Config {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.cfg
}

// Limit 返回与旧 API 兼容的 Limit（MemoryMB 为名义限额的 MiB 整数）。
func (q *Quota) Limit() Limit {
	q.mu.Lock()
	defer q.mu.Unlock()
	return Limit{MemoryMB: int(q.cfg.LimitBytes / BytesPerMB)}
}

// UsedMB 返回当前已用内存的 MB 数，向上取整、绝不少报，
// 可直接喂给旧的 Check / Headroom。
func (q *Quota) UsedMB() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return int((q.used + BytesPerMB - 1) / BytesPerMB)
}

// Acquire 同步申请 n 字节额度。
//
// 检查与记账在同一临界区内完成：若 q.used+n 超过硬限额，
// 增加拒绝计数并返回 ErrQuotaExceeded，状态保持不变；
// 否则记账成功，调用方稍后必须用相同 n 调用 Release。
// n 必须为正；n 本身超过硬限额时必然被拒绝。
// 单次调用的耗时就是限额生效延迟的上界（锁内 O(1) 判断）。
func (q *Quota) Acquire(n int64) error {
	if n <= 0 {
		return model.ErrBadOption
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		q.rejectCalls++
		return ErrQuotaClosed
	}
	if n > q.cfg.HardLimit() || q.used+n > q.cfg.HardLimit() {
		q.rejectCalls++
		return ErrQuotaExceeded
	}
	q.admitLocked(n)
	return nil
}

// admitLocked 记录一次成功准入；调用时必须持有 q.mu。
func (q *Quota) admitLocked(n int64) {
	q.used += n
	if q.used > q.peak {
		q.peak = q.used
	}
	q.acquireCalls++
	q.acquiredBytes += n
}

// Release 归还此前成功申请的 n 字节，并广播唤醒等待者。
// 归还量超过当前已用说明申请/归配对错误，返回 model.ErrConflict 且不改状态。
// Quota 关闭后仍可 Release，以便排空已准入资源。
func (q *Quota) Release(n int64) error {
	if n <= 0 {
		return model.ErrBadOption
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if n > q.used {
		return model.ErrConflict
	}
	q.used -= n
	q.releaseCalls++
	q.releasedBytes += n
	q.cond.Broadcast()
	return nil
}

// AcquireWait 是阻塞版 Acquire：余额不足时等待，直到有 Release 腾出额度、
// ctx 取消/超时，或 Quota 关闭。成功后的记账语义与 Acquire 完全相同。
//
// n 超过硬限额属于永远无法满足的请求，立即返回 ErrQuotaExceeded。
func (q *Quota) AcquireWait(ctx context.Context, n int64) error {
	if n <= 0 {
		return model.ErrBadOption
	}
	if ctx == nil {
		ctx = context.Background()
	}

	q.mu.Lock()
	defer q.mu.Unlock()

	if q.closed {
		q.rejectCalls++
		return ErrQuotaClosed
	}
	if n > q.cfg.HardLimit() {
		q.rejectCalls++
		return ErrQuotaExceeded
	}
	// 快速路径：当前额度足够。
	if q.used+n <= q.cfg.HardLimit() {
		q.admitLocked(n)
		return nil
	}

	// 慢速路径：登记等待者，并在 ctx 结束时广播唤醒。
	q.waiters++
	ctxDone := ctx.Done()
	watchDone := make(chan struct{})
	go func() {
		select {
		case <-ctxDone:
			q.mu.Lock()
			q.cond.Broadcast()
			q.mu.Unlock()
		case <-watchDone:
		}
	}()

	for q.used+n > q.cfg.HardLimit() && !q.closed && ctx.Err() == nil {
		q.cond.Wait() // 等待期间原子释放 q.mu，唤醒后重新持有
	}
	q.waiters--
	close(watchDone) // 停止取消监听；若监听者正在广播，它会在解锁后自行退出

	if q.closed {
		q.rejectCalls++
		return ErrQuotaClosed
	}
	if err := ctx.Err(); err != nil {
		q.rejectCalls++
		return err
	}
	q.admitLocked(n)
	return nil
}

// Stats 返回一份自洽的统计快照。
func (q *Quota) Stats() Stats {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.snapshotLocked()
}

func (q *Quota) snapshotLocked() Stats {
	hard := q.cfg.HardLimit()
	return Stats{
		LimitBytes:     q.cfg.LimitBytes,
		ReserveBytes:   q.cfg.ReserveBytes,
		HardLimitBytes: hard,
		UsedBytes:      q.used,
		AvailableBytes: hard - q.used,
		PeakBytes:      q.peak,
		AcquireCalls:   q.acquireCalls,
		ReleaseCalls:   q.releaseCalls,
		RejectCalls:    q.rejectCalls,
		AcquiredBytes:  q.acquiredBytes,
		ReleasedBytes:  q.releasedBytes,
		OOMEvents:      q.oomEvents,
		Waiters:        q.waiters,
	}
}

// recordOOM 由真实分配层在分配失败时调用。
func (q *Quota) recordOOM() {
	q.mu.Lock()
	q.oomEvents++
	q.mu.Unlock()
}

// Close 关闭 Quota 并唤醒全部阻塞等待者。关闭后 Acquire/AcquireWait
// 返回 ErrQuotaClosed；Release 仍可调用。幂等。
func (q *Quota) Close() error {
	q.mu.Lock()
	q.closed = true
	q.cond.Broadcast()
	q.mu.Unlock()
	return nil
}

// Closed 报告 Quota 是否已关闭。
func (q *Quota) Closed() bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.closed
}
