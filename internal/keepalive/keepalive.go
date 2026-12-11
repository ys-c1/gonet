// Package keepalive 做保活探测、连续丢失判定与探测预算。
//
// 判定只看“当前”连续丢失：一次成功探测会把计数清零。若拿整段历史里的
// 最长连续丢失做判定，长跑进程一旦出现过一次连续丢失就再也恢复不了，
// 这正是长期运行后误杀正常连接的根因之一。
package keepalive

import (
	"math"
	"sync"

	"gonet/internal/model"
)

// Probe 是一次探测记录。
type Probe struct {
	RTT  int
	Lost bool
	At   int
}

// 验收预算与默认口径。
const (
	DetectionBudgetMS = 15000   // 故障发现不超过 15 秒
	OverheadLimit     = 0.01    // 探测开销低于带宽 1%
	MemoryBudgetBytes = 8 << 20 // 连接状态不超过 8 MiB

	// DefaultProbeBytes 是一次探测往返的链路占用：探测包与应答包各
	// 20B IPv4 头 + 20B TCP 头 + 1B 载荷，共 82B。
	DefaultProbeBytes = 82

	// StateBytes 是 Registry 中每条连接的定长状态开销。
	StateBytes = 24
)

// Config 是保活参数。
type Config struct {
	IntervalMS int // 两次探测的间隔
	TimeoutMS  int // 单次探测等待应答的超时
	Threshold  int // 连续丢失多少次后断开
}

// Default 返回默认参数：2 秒探测一次、2 秒超时、连续丢失 5 次断开。
// 最坏故障发现时间为 Timeout+Threshold*Interval = 12 秒，
// 探测开销为 82B/2s = 41 B/s。
func Default() Config {
	return Config{IntervalMS: 2000, TimeoutMS: 2000, Threshold: 5}
}

// DetectionMS 返回从故障发生到判定断开的最坏耗时。
//
// 探测按 Interval 等间隔发出：第 k 次丢失探测在 k*Interval 发出，
// 经 Timeout 确认。阈值 N 时第 N 次丢失在 N*Interval 发出、再经 Timeout
// 确认，故最坏耗时是 Timeout+N*Interval；这对应故障恰好发生在上一次
// 探测成功确认之后、要白等一个 Interval 才发出首次丢失探测的情形。
func DetectionMS(c Config) int {
	if c.Threshold <= 0 || c.IntervalMS <= 0 || c.TimeoutMS < 0 {
		return 0
	}
	return c.TimeoutMS + c.Threshold*c.IntervalMS
}

// Validate 检查参数能否同时满足零误杀与 15 秒发现预算。
func Validate(c Config) error {
	if c.Threshold < 2 {
		// 阈值 1 会把单次抖动当成故障，正是正常连接被误杀的根因。
		return model.ErrBadOption
	}
	// 超时不得大于间隔，避免探测重叠、丢失计数互相干扰。
	if c.IntervalMS <= 0 || c.TimeoutMS <= 0 || c.TimeoutMS > c.IntervalMS {
		return model.ErrBadOption
	}
	if DetectionMS(c) > DetectionBudgetMS {
		return model.ErrBadOption
	}
	return nil
}

// Overhead 返回探测占用链路带宽的比例。链路速率未知时传入 <=0，
// 返回 +Inf，表示无法证明满足开销预算。
func Overhead(c Config, linkBytesPerSec int) float64 {
	if c.IntervalMS <= 0 || linkBytesPerSec <= 0 {
		return math.Inf(1)
	}
	perSec := float64(DefaultProbeBytes) * 1000 / float64(c.IntervalMS)
	return perSec / float64(linkBytesPerSec)
}

// MemoryBytes 返回 conns 条连接的保活状态占用。
func MemoryBytes(conns int) int {
	if conns <= 0 {
		return 0
	}
	return conns * StateBytes
}

// MaxConns 返回 8 MiB 预算内可容纳的连接数。
func MaxConns() int { return MemoryBudgetBytes / StateBytes }

// Check 按验收口径整体校验：零误杀、发现时间、探测开销与内存。
func Check(c Config, linkBytesPerSec, conns int) error {
	if err := Validate(c); err != nil {
		return err
	}
	if conns < 0 {
		return model.ErrBadOption
	}
	if MemoryBytes(conns) > MemoryBudgetBytes {
		return model.ErrFull
	}
	if Overhead(c, linkBytesPerSec) >= OverheadLimit {
		return model.ErrBadOption
	}
	return nil
}

// ConsecutiveLoss 返回历史中最长连续丢失次数，仅作统计；
// 判定请用 TrailingLoss/ShouldClose，避免历史记录影响当前状态。
func ConsecutiveLoss(ps []Probe) int {
	best, cur := 0, 0
	for _, p := range ps {
		if p.Lost {
			cur++
			if cur > best {
				best = cur
			}
			continue
		}
		cur = 0
	}
	return best
}

// TrailingLoss 返回末尾仍连续的丢失次数，遇到成功探测即停止。
func TrailingLoss(ps []Probe) int {
	n := 0
	for i := len(ps) - 1; i >= 0; i-- {
		if !ps[i].Lost {
			break
		}
		n++
	}
	return n
}

// ShouldClose 判断当前连续丢失是否达到阈值；恰好等于阈值即断开。
// 只看末尾连续段，因此成功探测后长跑连接会恢复，不会因历史最长段被误杀。
func ShouldClose(ps []Probe, threshold int) bool {
	return threshold > 0 && TrailingLoss(ps) >= threshold
}

// FalseKillRisk 返回阈值取 1 时会发生的误断次数，即历史中丢失段的个数。
func FalseKillRisk(ps []Probe) int {
	n := 0
	for i, p := range ps {
		if p.Lost && (i == 0 || !ps[i-1].Lost) {
			n++
		}
	}
	return n
}

// Detector 维护单条连接的连续丢失计数，可被多个探测协程并发调用。
type Detector struct {
	mu        sync.Mutex
	threshold int
	streak    int
	probes    int
	lost      int
	closed    bool
}

// NewDetector 建单连接判定器。参数需通过 Validate，避免部署出阈值 1 的配置。
func NewDetector(c Config) (*Detector, error) {
	if err := Validate(c); err != nil {
		return nil, err
	}
	return &Detector{threshold: c.Threshold}, nil
}

// RecordLoss 记一次丢失并返回是否应断开。断开后继续计数，便于并发对账。
func (d *Detector) RecordLoss() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.probes++
	d.lost++
	d.streak++
	if d.streak >= d.threshold {
		d.closed = true
	}
	return d.closed
}

// RecordSuccess 记一次成功探测；已判定断开的连接不会被重新打开。
func (d *Detector) RecordSuccess() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.probes++
	if !d.closed {
		d.streak = 0
	}
}

// Record 按探测结果记账，返回是否已断开。
func (d *Detector) Record(lost bool) bool {
	if lost {
		return d.RecordLoss()
	}
	d.RecordSuccess()
	return d.Closed()
}

// Streak 返回当前连续丢失次数。
func (d *Detector) Streak() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.streak
}

// Closed 返回是否已触发断开。
func (d *Detector) Closed() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.closed
}

// Stats 返回探测总数与丢失总数。
func (d *Detector) Stats() (probes, lost int) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.probes, d.lost
}

// Registry 为固定数量连接保存定长状态，建表时即可算清内存。
// 所有连接共用一把锁：探测是秒级频率，锁竞争可忽略，换来的是
// 并发记账下计数不会丢更新，所有协程观测到的失败数一致。
type Registry struct {
	mu     sync.Mutex
	cfg    Config
	states []connState
}

// connState 是单条连接的紧凑状态。
type connState struct {
	streak int
	lost   int
	closed bool
}

// NewRegistry 按连接容量建表，超过 8 MiB 预算返回 ErrFull。
func NewRegistry(conns int, c Config) (*Registry, error) {
	if err := Validate(c); err != nil {
		return nil, err
	}
	if conns <= 0 {
		return nil, model.ErrBadOption
	}
	if MemoryBytes(conns) > MemoryBudgetBytes {
		return nil, model.ErrFull
	}
	return &Registry{cfg: c, states: make([]connState, conns)}, nil
}

// Record 记录连接 id 的一次探测，返回是否应断开。
func (r *Registry) Record(id int, lost bool) (bool, error) {
	if id < 0 || id >= len(r.states) {
		return false, model.ErrNotFound
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	s := &r.states[id]
	if lost {
		s.streak++
		s.lost++
		if s.streak >= r.cfg.Threshold {
			s.closed = true
		}
	} else if !s.closed {
		s.streak = 0
	}
	return s.closed, nil
}

// Streak 返回连接当前连续丢失次数。
func (r *Registry) Streak(id int) (int, error) {
	if id < 0 || id >= len(r.states) {
		return 0, model.ErrNotFound
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.states[id].streak, nil
}

// Closed 返回连接是否已判定断开。
func (r *Registry) Closed(id int) (bool, error) {
	if id < 0 || id >= len(r.states) {
		return false, model.ErrNotFound
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.states[id].closed, nil
}

// Lost 返回连接累计丢失的探测数。
func (r *Registry) Lost(id int) (int, error) {
	if id < 0 || id >= len(r.states) {
		return 0, model.ErrNotFound
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.states[id].lost, nil
}

// LostTotal 返回所有连接累计丢失的探测数，用于并发后对账。
func (r *Registry) LostTotal() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for i := range r.states {
		n += r.states[i].lost
	}
	return n
}

// ClosedCount 返回已断开的连接数。
func (r *Registry) ClosedCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for i := range r.states {
		if r.states[i].closed {
			n++
		}
	}
	return n
}

// Len 返回连接容量。
func (r *Registry) Len() int { return len(r.states) }
