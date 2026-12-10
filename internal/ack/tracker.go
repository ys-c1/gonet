package ack

import (
	"context"
	"sync"
	"time"

	"gonet/internal/model"
)

// 生产默认参数。默认超时取事故中的 5 秒；扫描周期远小于 10 秒重投延迟预算，
// 使“超时发生 → 扫描发现 → 锁外重投回调”的额外延迟只在百毫秒量级。
const (
	// DefaultTimeout 是单次投递等待确认的默认超时。
	DefaultTimeout = 5 * time.Second
	// DefaultSweepInterval 是后台超时扫描的默认周期。
	DefaultSweepInterval = 100 * time.Millisecond
	// DefaultDedupTTL 是消费幂等记忆的默认保留时长，覆盖两次超时的完整周期。
	DefaultDedupTTL = 30 * time.Second
	// DefaultTerminalTTL 是已终结（已确认/已死信）条目在跟踪表中的保留时长，
	// 用于承接迟到的 Ack 与计数核对，到期后由扫描回收。
	DefaultTerminalTTL = 60 * time.Second
	// DefaultMaxPending 是跟踪表条目数的硬上限，约 6.5 万条，
	// 单条记录仅百余字节，整表内存远低于 32MiB 预算。
	DefaultMaxPending = 64 << 10
	// DefaultMaxSeen 是幂等集合键数的硬上限。
	DefaultMaxSeen = 1 << 16
)

// Clock 是可注入的时间源。生产用 SystemClock，测试用假时钟精确驱动超时边界。
type Clock interface {
	Now() time.Time
}

// SystemClock 读取墙上时钟。
type SystemClock struct{}

// Now 返回当前时间。
func (SystemClock) Now() time.Time { return time.Now() }

// ClockFunc 把一个返回时间的函数适配为 Clock。
type ClockFunc func() time.Time

// Now 实现 Clock。
func (f ClockFunc) Now() time.Time { return f() }

// Config 配置 Tracker。所有 Duration/int 字段为零值时取默认值。
type Config struct {
	// Timeout 是投递后等待确认的超时；边界判定为 now >= sentAt+Timeout。
	Timeout time.Duration
	// SweepInterval 是 Run 后台扫描周期。
	SweepInterval time.Duration
	// TerminalTTL 是终态条目保留时长。
	TerminalTTL time.Duration
	// MaxPending 是跟踪条目硬上限，Track 超限时返回 model.ErrFull。
	MaxPending int
	// Clock 时间源；nil 用 SystemClock。
	Clock Clock
	// OnRedeliver 在每次扫描产生重投后于锁外调用，ids 为本批新重投的 ID。
	// 每个 ID 在整个生命周期内至多出现在这里一次。可为 nil。
	OnRedeliver func(ids []int)
	// OnDead 在消息重投耗尽进入死信后于锁外调用。每个 ID 至多一次。可为 nil。
	OnDead func(ids []int)
}

func (c *Config) withDefaults() error {
	if c.Timeout < 0 || c.SweepInterval < 0 || c.TerminalTTL < 0 || c.MaxPending < 0 {
		return model.ErrBadOption
	}
	if c.Timeout == 0 {
		c.Timeout = DefaultTimeout
	}
	if c.SweepInterval == 0 {
		c.SweepInterval = DefaultSweepInterval
	}
	if c.TerminalTTL == 0 {
		c.TerminalTTL = DefaultTerminalTTL
	}
	if c.MaxPending == 0 {
		c.MaxPending = DefaultMaxPending
	}
	if c.Clock == nil {
		c.Clock = SystemClock{}
	}
	return nil
}

// 条目状态机：
//
//	waiting ──超时且重投额度未用──▶ redelivered ──再次超时──▶ dead（终态）
//	   │                              │
//	   └──────────── Ack ────────────┴──────────────▶ acked（终态）
//
// 所有转移都在 Tracker.mu 保护下完成，因此 Ack 与 Sweep 并发时，
// 同一个 ID 的状态转移只可能发生一次，计数不会重、不会漏。
const (
	stateWaiting uint8 = iota
	stateRedelivered
	stateAcked
	stateDead
)

type entry struct {
	id         int
	state      uint8
	sentAt     time.Time // 最近一次投递时间
	deadline   time.Time // sentAt + Timeout
	finishedAt time.Time // 进入终态的时间
	redelivers int       // 已重投次数（0 或 1）
}

// Stats 是 Tracker 的一致性计数快照。所有计数在同一把锁内采集。
type Stats struct {
	// Tracked 是累计成功登记的消息数（重复 ID 登记失败不计）。
	Tracked int64
	// Acked 是从活跃状态转入已确认的不同消息数；幂等重复 Ack 不计。
	Acked int64
	// Redelivered 是重投事件数；每条消息至多 1。
	Redelivered int64
	// Dead 是重投耗尽进入死信的消息数。
	Dead int64
	// LateAck 是消息已进入死信后才到达的 Ack 数。
	LateAck int64
	// Pruned 是累计回收的过期终态条目数。
	Pruned int64
	// Active 是当前仍在等待确认的条目数（waiting + redelivered）。
	Active int
	// Terminal 是表内保留的终态条目数（acked + dead，等待 TTL 回收）。
	Terminal int
	// Entries 是跟踪表当前条目总数。
	Entries int
}

// SweepResult 描述一次扫描的状态转移结果。
type SweepResult struct {
	// Redelivered 是本次新触发重投的消息 ID（每 ID 至多一次）。
	Redelivered []int
	// Dead 是本次新进入死信的消息 ID。
	Dead []int
	// Pruned 是本次回收的过期终态条目数。
	Pruned int
}

// Tracker 是并发安全的确认/超时重投状态机。
//
// 设计要点：
//   - 一次 Sweep 在单把锁内完成“修剪 + 线性扫描 + 状态转移 + 计数”，
//     复杂度 O(条目数) 且每条目常数开销，不会因重投轮次累积而退化；
//   - OnRedeliver/OnDead 回调在解锁后执行，慢回调不会阻塞 Ack 或后续扫描，
//     这正是旧实现重投延迟随积压从 5s 涨到 80s 的主要诱因之一；
//   - 重投上限 MaxRedeliver 在状态转移条件中硬性生效，没有第三轮重投。
type Tracker struct {
	cfg   Config
	clock Clock

	mu      sync.Mutex
	entries map[int]*entry
	stats   Stats

	startOnce sync.Once
	cancel    context.CancelFunc
	wg        sync.WaitGroup
}

// New 创建 Tracker。配置非法（负的时长/容量）返回 model.ErrBadOption。
func New(cfg Config) (*Tracker, error) {
	if err := cfg.withDefaults(); err != nil {
		return nil, err
	}
	return &Tracker{
		cfg:     cfg,
		clock:   cfg.Clock,
		entries: make(map[int]*entry),
	}, nil
}

// Track 登记一条刚刚完成首次投递、等待确认的消息，投递时间记为当前时钟，
// 超时截止时间为 now+Timeout。同一 ID 仍在表中时返回 model.ErrConflict；
// 表容量达到 MaxPending 时返回 model.ErrFull。
func (t *Tracker) Track(id int) error {
	now := t.clock.Now()

	t.mu.Lock()
	defer t.mu.Unlock()

	if _, ok := t.entries[id]; ok {
		return model.ErrConflict
	}
	if len(t.entries) >= t.cfg.MaxPending {
		return model.ErrFull
	}
	t.entries[id] = &entry{
		id:       id,
		state:    stateWaiting,
		sentAt:   now,
		deadline: now.Add(t.cfg.Timeout),
	}
	t.stats.Tracked++
	return nil
}

// Ack 确认一条消息。
//
// 语义：
//   - 处于 waiting/redelivered：原子转入 acked，Acked 计数加一；
//   - 已是 acked：幂等返回 nil，不重复计数；
//   - 已是 dead（迟到确认）：返回 nil 并累加 LateAck，不改变死信计数；
//   - ID 不在表中（从未登记或已被 TTL 回收）：返回 model.ErrNotFound。
func (t *Tracker) Ack(id int) error {
	now := t.clock.Now()

	t.mu.Lock()
	defer t.mu.Unlock()

	e, ok := t.entries[id]
	if !ok {
		return model.ErrNotFound
	}
	switch e.state {
	case stateAcked:
		return nil
	case stateDead:
		t.stats.LateAck++
		return nil
	default:
		e.state = stateAcked
		e.finishedAt = now
		t.stats.Acked++
		return nil
	}
}

// Sweep 执行一次超时扫描。now 由调用方提供（后台循环传入时钟当前值，
// 测试可传入假时钟时间），边界判定含等号：now >= deadline 即超时。
//
// 扫描先回收超过 TerminalTTL 的终态条目，再对活跃条目做状态转移；
// 重投/死信回调在锁外触发。返回本批转移结果，便于确定性测试断言。
func (t *Tracker) Sweep(now time.Time) SweepResult {
	var res SweepResult

	t.mu.Lock()

	// 1) 回收过期终态条目，保证长期运行下表大小有界。
	for id, e := range t.entries {
		if (e.state == stateAcked || e.state == stateDead) &&
			now.Sub(e.finishedAt) >= t.cfg.TerminalTTL {
			delete(t.entries, id)
			t.stats.Pruned++
			res.Pruned++
		}
	}

	// 2) 扫描活跃条目并做状态转移。整段持有同一把锁，与 Ack/并发 Sweep 互斥。
	for _, e := range t.entries {
		if e.state != stateWaiting && e.state != stateRedelivered {
			continue
		}
		if now.Before(e.deadline) {
			// now < deadline：尚未超时；now == deadline 时落到下面的转移。
			continue
		}

		switch e.state {
		case stateWaiting:
			// 第一次超时：使用唯一一次重投额度。
			e.state = stateRedelivered
			e.redelivers++
			e.sentAt = now
			e.deadline = now.Add(t.cfg.Timeout)
			t.stats.Redelivered++
			res.Redelivered = append(res.Redelivered, e.id)
		case stateRedelivered:
			// 重投后再次超时：额度已用完，转入死信，绝不第三次重投。
			e.state = stateDead
			e.finishedAt = now
			t.stats.Dead++
			res.Dead = append(res.Dead, e.id)
		}
	}

	cbRedeliver := t.cfg.OnRedeliver
	cbDead := t.cfg.OnDead
	t.mu.Unlock()

	// 3) 锁外回调：回调里可能再调用 Ack（幂等），也可能执行实际投递，
	// 绝不能持锁执行，否则慢消费者会放大所有确认与扫描的延迟。
	if len(res.Redelivered) > 0 && cbRedeliver != nil {
		cbRedeliver(res.Redelivered)
	}
	if len(res.Dead) > 0 && cbDead != nil {
		cbDead(res.Dead)
	}
	return res
}

// Stats 返回当前一致性计数快照。
func (t *Tracker) Stats() Stats {
	t.mu.Lock()
	defer t.mu.Unlock()

	s := t.stats
	for _, e := range t.entries {
		switch e.state {
		case stateAcked, stateDead:
			s.Terminal++
		default:
			s.Active++
		}
	}
	s.Entries = len(t.entries)
	return s
}

// EntryState 返回某 ID 的内部状态（主要供白盒测试与诊断使用）。
// 第二个返回值为 false 表示 ID 不在表中。
func (t *Tracker) EntryState(id int) (uint8, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	e, ok := t.entries[id]
	if !ok {
		return 0, false
	}
	return e.state, true
}

// Run 按 SweepInterval 周期性执行 Sweep，直到 ctx 取消。
// 它阻塞运行，典型用法是 `go tr.Run(ctx)`；ctx 取消后 ticker 与 goroutine
// 都会退出，不会遗留定时器。
func (t *Tracker) Run(ctx context.Context) {
	ticker := time.NewTicker(t.cfg.SweepInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			t.Sweep(t.clock.Now())
		}
	}
}

// Start 在内部 context 中启动后台扫描；重复调用安全（只启动一个循环）。
// 配合 Close 使用。
func (t *Tracker) Start() {
	t.startOnce.Do(func() {
		ctx, cancel := context.WithCancel(context.Background())
		t.cancel = cancel
		t.wg.Add(1)
		go func() {
			defer t.wg.Done()
			t.Run(ctx)
		}()
	})
}

// Close 停止 Start 启动的后台扫描并等待其退出。未调用 Start 时为空操作。
// 可重复调用。
func (t *Tracker) Close() {
	if t.cancel != nil {
		t.cancel()
	}
	t.wg.Wait()
}
