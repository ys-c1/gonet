// Package retransmit 管理重传队列与自适应超时估算。
//
// 替代固定 200ms 超时的方案：按 RFC 6298 维护平滑 RTT（SRTT）与
// RTT 偏差（RTTVAR），RTO = SRTT + 4*RTTVAR，并做上下限钳制；
// 重传超时指数退避但封顶，避免恢复时间随退避无限拉长；
// RTT 突变时用高增益快速跟踪，且伪超时（Karn 拿不到样本）走专门的
// 快速上拉路径，保证突变边界不退化。
//
// 所有时间均为整数毫秒；内部定点（shift=8）保证增益 1/8、1/4 的精度。
package retransmit

import (
	"sync"

	"gonet/internal/model"
)

// shift 是内部定点小数位数。
const shift = 8

// 默认参数（毫秒）。
const (
	// DefaultInitialRTO 是首个 RTT 样本到达前的 RTO。RFC 6298 建议 1s，
	// 这里受 DefaultMaxRTO 硬上限约束取 500ms，保证冷启动也满足恢复口径。
	DefaultInitialRTO = 500
	DefaultMinRTO     = 20  // 下限，防止抖动下 RTO 被压到 0
	DefaultMaxRTO     = 500 // 退避封顶，保证恢复时间在 1s 内
	// DefaultBackoffCap 限制有效 RTO 不超过基础 RTO 的倍数。
	DefaultBackoffCap = 4
)

// Config 是估算器参数。
type Config struct {
	InitialRTO int // 首个 RTT 样本到达前使用的 RTO，需 >= MinRTO
	MinRTO     int // RTO 下限
	MaxRTO     int // RTO 上限（含退避），需 > MinRTO
	BackoffCap int // 退避倍数上限，需 >= 1
}

// DefaultConfig 返回默认配置。
func DefaultConfig() Config {
	return Config{
		InitialRTO: DefaultInitialRTO,
		MinRTO:     DefaultMinRTO,
		MaxRTO:     DefaultMaxRTO,
		BackoffCap: DefaultBackoffCap,
	}
}

// Estimator 是自适应 RTO 估算器，可被多 goroutine 并发使用。
type Estimator struct {
	mu sync.Mutex

	cfg Config

	srtt   int // 定点 SRTT（<<shift）
	rttvar int // 定点 RTTVAR（<<shift）
	have   bool

	backoff int // 当前退避倍数，1 表示未退避
}

// New 按配置建估算器，零值 Config 等价于 DefaultConfig；
// 部分字段为零值时用默认值补齐。
func New(cfg Config) (*Estimator, error) {
	d := DefaultConfig()
	if cfg == (Config{}) {
		cfg = d
	}
	if cfg.MinRTO == 0 {
		cfg.MinRTO = d.MinRTO
	}
	if cfg.MaxRTO == 0 {
		cfg.MaxRTO = d.MaxRTO
	}
	if cfg.BackoffCap == 0 {
		cfg.BackoffCap = d.BackoffCap
	}
	if cfg.InitialRTO == 0 {
		cfg.InitialRTO = d.InitialRTO
	}
	// InitialRTO 必须落在钳制区间内，否则首个 RTO 会被静默改写。
	if cfg.MinRTO <= 0 || cfg.MaxRTO <= cfg.MinRTO ||
		cfg.InitialRTO < cfg.MinRTO || cfg.InitialRTO > cfg.MaxRTO ||
		cfg.BackoffCap < 1 {
		return nil, model.ErrBadOption
	}
	return &Estimator{cfg: cfg, backoff: 1}, nil
}

// Update 用一个有效 RTT 样本（毫秒）更新 SRTT/RTTVAR。
//
// 重传段的 ACK 不能区分新旧数据，不能用于采样（Karn 算法），
// 那种场景改由 OnSpuriousTimeout 处理，不要调本方法。
func (e *Estimator) Update(rtt int) {
	if rtt <= 0 {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()

	sample := rtt << shift
	if !e.have {
		// RFC 6298：首个样本 SRTT=R，RTTVAR=R/2
		e.srtt = sample
		e.rttvar = sample >> 1
		e.have = true
		return
	}

	// 突变快速跟踪：样本超出当前 RTO 覆盖范围时用高增益，
	// 正常样本仍用 RFC 6298 的 1/8、1/4 增益保持平滑。
	fast := rtt > e.baseRTOLocked()

	if fast {
		delta := sample - e.srtt
		if delta < 0 {
			delta = -delta
		}
		// RTTVAR 吃满整段偏差，SRTT 用 1/2 增益两步内跟上。
		e.rttvar += (delta - e.rttvar) >> 2
		e.srtt += (sample - e.srtt) >> 1
		return
	}

	delta := sample - e.srtt
	if delta < 0 {
		delta = -delta
	}
	// RTTVAR <- (1 - 1/4)*RTTVAR + 1/4*|delta|
	e.rttvar += (delta - e.rttvar) >> 2
	// SRTT <- (1 - 1/8)*SRTT + 1/8*sample
	e.srtt += (sample - e.srtt) >> 3
}

// OnTimeout 发生一次重传超时：指数退避并封顶。
// 返回退避后的有效 RTO。
func (e *Estimator) OnTimeout() int {
	e.mu.Lock()
	defer e.mu.Unlock()

	e.backoff <<= 1
	if e.backoff > e.cfg.BackoffCap {
		e.backoff = e.cfg.BackoffCap
	}
	return e.effectiveRTOLocked()
}

// OnSpuriousTimeout 确认超时是伪超时（原始发送在 RTO 后才被 ACK，
// 没有真实丢包，Karn 算法下无法用该 ACK 采样）。
//
// 直接把 SRTT/RTTVAR 向观测 RTT 快速上拉，并把退避降一档，
// 保证 RTT 突增后不会连续误重传。
func (e *Estimator) OnSpuriousTimeout(observedRTT int) {
	if observedRTT <= 0 {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.backoff > 1 {
		e.backoff >>= 1
	}
	if !e.have {
		e.srtt = observedRTT << shift
		e.rttvar = (observedRTT << shift) >> 1
		e.have = true
		return
	}
	sample := observedRTT << shift
	delta := sample - e.srtt
	if delta < 0 {
		delta = -delta
	}
	e.rttvar += (delta - e.rttvar) >> 2
	e.srtt += (sample - e.srtt) >> 1
}

// OnAck 收到正常 ACK（数据被确认、无超时）后复位退避。
func (e *Estimator) OnAck() {
	e.mu.Lock()
	e.backoff = 1
	e.mu.Unlock()
}

// RTO 返回当前有效 RTO（含退避、已钳制），单位毫秒。
// 尚无样本时返回 InitialRTO。
func (e *Estimator) RTO() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.effectiveRTOLocked()
}

// SRTT 返回平滑 RTT（毫秒，四舍五入），尚无样本返回 0。
func (e *Estimator) SRTT() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	if !e.have {
		return 0
	}
	return (e.srtt + (1 << (shift - 1))) >> shift
}

// RTTVAR 返回平滑 RTT 偏差（毫秒，四舍五入），尚无样本返回 0。
func (e *Estimator) RTTVAR() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	if !e.have {
		return 0
	}
	return (e.rttvar + (1 << (shift - 1))) >> shift
}

// baseRTOLocked 不含退避的基础 RTO，调用方持锁。
func (e *Estimator) baseRTOLocked() int {
	if !e.have {
		return e.cfg.InitialRTO
	}
	rto := (e.srtt + 4*e.rttvar + (1 << (shift - 1))) >> shift
	return e.clampLocked(rto)
}

// effectiveRTOLocked 应用退避后的有效 RTO，调用方持锁。
func (e *Estimator) effectiveRTOLocked() int {
	return e.clampLocked(e.baseRTOLocked() * e.backoff)
}

func (e *Estimator) clampLocked(rto int) int {
	if rto < e.cfg.MinRTO {
		return e.cfg.MinRTO
	}
	if rto > e.cfg.MaxRTO {
		return e.cfg.MaxRTO
	}
	return rto
}
