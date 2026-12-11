// Package connrate 做连接速率限制。
//
// 令牌桶按真实时间惰性补充：令牌以 Rate 个/秒的速度连续累积，
// 突发量受 Burst 封顶，不再依赖外部节拍调用 Refill——节拍调用
// 多少次都不可能超过墙钟时间对应的令牌数，从根上消除突发放量。
package connrate

import (
	"sync"
	"sync/atomic"
	"time"

	"gonet/internal/model"
)

// scale 把令牌放大 1e9 倍记账，纳秒级时间差直接做整数运算，
// 亚毫秒级的补充也不会因取整丢失，全程无浮点、无分配。
const scale = int64(time.Second)

// Limiter 是连接限速器，并发安全。
type Limiter struct {
	mu sync.Mutex

	rate   int64 // 每秒补充的令牌数
	burst  int64 // 令牌上限（突发量）
	tokens int64 // 当前令牌数，放大 scale 倍
	lastNS int64 // 上次记账的纳秒时间戳

	allowed  atomic.Int64 // 放行计数
	rejected atomic.Int64 // 拒绝计数，拒绝路径必记

	// nowNS 返回当前纳秒时间戳，生产环境用 time.Now，测试可替换为虚拟时钟。
	nowNS func() int64
}

// defaultBurst 是未显式指定突发量时的默认值：速率的 10%，至少 1。
// rate=1000 时默认突发 100，任一秒窗口最多放行 1100，低于 1200 的验收线。
func defaultBurst(rate int) int {
	b := (rate + 9) / 10
	if b < 1 {
		return 1
	}
	return b
}

// maxBurst 是突发量的硬顶：严格低于速率的 20%，至少 1。
// 显式传入的突发量超过硬顶会被收敛，防止配置把突发放大到限速之上。
// rate=1000 时硬顶 199，叠加一秒内新补充的 1000，任一秒窗口最多放行 1199。
func maxBurst(rate int) int {
	b := (rate - 1) / 5
	if b < 1 {
		return 1
	}
	return b
}

// New 建限速器。rate 为每秒允许的新建连接数，必须为正；
// burst<=0 时取默认突发量（rate 的 10%），超过硬顶（rate 的 20%）则收敛到硬顶。
func New(rate, burst int) (*Limiter, error) {
	if rate <= 0 {
		return nil, model.ErrBadOption
	}
	if burst <= 0 {
		burst = defaultBurst(rate)
	}
	if cap := maxBurst(rate); burst > cap {
		burst = cap
	}
	l := &Limiter{
		rate:   int64(rate),
		burst:  int64(burst),
		tokens: int64(burst) * scale, // 初始满桶
		nowNS:  func() int64 { return time.Now().UnixNano() },
	}
	l.lastNS = l.nowNS()
	return l, nil
}

// newWithClock 用自定义时钟构造，仅供包内测试做确定性验证。
func newWithClock(rate, burst int, nowNS func() int64) (*Limiter, error) {
	l, err := New(rate, burst)
	if err != nil {
		return nil, err
	}
	l.nowNS = nowNS
	l.lastNS = nowNS()
	return l, nil
}

// refill 按真实经过时间补充令牌，调用方须持有 mu。
func (l *Limiter) refill(now int64) {
	delta := now - l.lastNS
	if delta <= 0 {
		// 时钟回拨：不补令牌，重新锚定时间，避免令牌凭空增减。
		l.lastNS = now
		return
	}
	l.lastNS = now
	l.tokens += delta * l.rate
	if cap := l.burst * scale; l.tokens > cap {
		l.tokens = cap
	}
}

// Allow 判断能否新建连接：取到令牌则放行并计数，否则拒绝且拒绝数同样落账。
func (l *Limiter) Allow() bool {
	l.mu.Lock()
	l.refill(l.nowNS())
	if l.tokens >= scale {
		l.tokens -= scale
		l.mu.Unlock()
		l.allowed.Add(1)
		return true
	}
	l.mu.Unlock()
	l.rejected.Add(1)
	return false
}

// Available 返回当前整令牌数（会先按当前时间补满记账）。
func (l *Limiter) Available() int {
	l.mu.Lock()
	l.refill(l.nowNS())
	n := l.tokens / scale
	l.mu.Unlock()
	return int(n)
}

// Stats 返回累计放行数与拒绝数。
func (l *Limiter) Stats() (allowed, rejected int64) {
	return l.allowed.Load(), l.rejected.Load()
}

// RejectRate 返回本限速器观测到的真实拒绝率：拒绝数 / 总建连尝试数。
func (l *Limiter) RejectRate() float64 {
	return RejectRate(int(l.allowed.Load()+l.rejected.Load()), int(l.rejected.Load()))
}

// RejectRate 按统一口径计算拒绝率：rejected/total。total 为建连尝试总数。
func RejectRate(total, rejected int) float64 {
	if total <= 0 {
		return 0
	}
	return float64(rejected) / float64(total)
}
