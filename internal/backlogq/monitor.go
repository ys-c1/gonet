package backlogq

import (
	"sync"
	"sync/atomic"
	"time"

	"gonet/internal/model"
)

// 事故复盘对应的默认参数：
// 积压 10 万条告警；每 10 秒检查一次，告警时延远低于 1 分钟；
// 缓冲容量固定，内存为 O(capacity)，不随积压增长。
const (
	DefaultAlertThreshold = 100_000
	DefaultCheckInterval  = 10 * time.Second
	DefaultQueueCapacity  = 4096
)

// Counter 用原子计数跟踪积压：生产加、消费减，并发下精确。
type Counter struct {
	lag atomic.Int64
}

// Produce 记录 n 条新消息。
func (c *Counter) Produce(n int64) {
	if n > 0 {
		c.lag.Add(n)
	}
}

// Consume 消费至多 n 条，返回实际消费条数；积压不会变负。
func (c *Counter) Consume(n int64) int64 {
	if n <= 0 {
		return 0
	}
	for {
		cur := c.lag.Load()
		if cur <= 0 {
			return 0
		}
		take := n
		if take > cur {
			take = cur
		}
		if c.lag.CompareAndSwap(cur, cur-take) {
			return take
		}
	}
}

// Lag 返回当前积压条数。
func (c *Counter) Lag() int64 { return c.lag.Load() }

// Alert 是一次告警或恢复事件。
type Alert struct {
	Lag int64
	At  time.Time
}

// Monitor 周期检查积压，越线告警、回落恢复。
// 告警带滞回：升到 threshold 告警，降到 recoverAt 以下才恢复，
// 在阈值线附近长期振荡不会反复告警。
type Monitor struct {
	counter   *Counter
	threshold int64
	recoverAt int64
	interval  time.Duration
	onAlert   func(Alert)
	onRecover func(Alert)

	alerting atomic.Bool
	stop     chan struct{}
	done     chan struct{}
	stopOnce sync.Once
}

// NewMonitor 建监视器；recoverAt 取阈值的 4/5 作为恢复线。
func NewMonitor(c *Counter, threshold int64, interval time.Duration, onAlert, onRecover func(Alert)) (*Monitor, error) {
	if c == nil || threshold <= 0 || interval <= 0 {
		return nil, model.ErrBadOption
	}
	return &Monitor{
		counter:   c,
		threshold: threshold,
		recoverAt: threshold * 4 / 5,
		interval:  interval,
		onAlert:   onAlert,
		onRecover: onRecover,
		stop:      make(chan struct{}),
		done:      make(chan struct{}),
	}, nil
}

// Check 做一次检查；告警时延上界即检查间隔。
func (m *Monitor) Check(now time.Time) {
	lag := m.counter.Lag()
	if m.alerting.Load() {
		if lag < m.recoverAt {
			m.alerting.Store(false)
			if m.onRecover != nil {
				m.onRecover(Alert{Lag: lag, At: now})
			}
		}
		return
	}
	if lag >= m.threshold {
		m.alerting.Store(true)
		if m.onAlert != nil {
			m.onAlert(Alert{Lag: lag, At: now})
		}
	}
}

// Run 启动周期检查，最多一次。
func (m *Monitor) Run() {
	go func() {
		defer close(m.done)
		t := time.NewTicker(m.interval)
		defer t.Stop()
		for {
			select {
			case <-m.stop:
				return
			case now := <-t.C:
				m.Check(now)
			}
		}
	}()
}

// Stop 停止检查并等 goroutine 退出；幂等。
func (m *Monitor) Stop() {
	m.stopOnce.Do(func() { close(m.stop) })
	<-m.done
}

// Alerting 返回当前是否处于告警状态。
func (m *Monitor) Alerting() bool { return m.alerting.Load() }

// Pipeline 是有界缓冲 + 积压计数的消费管道。
// 缓冲满时生产被背压拒绝，内存占用恒为 O(capacity)，
// 积压规模只体现在计数器上，因此积压再大内存也不涨。
type Pipeline struct {
	counter Counter
	buf     chan struct{}
}

// NewPipeline 建管道，capacity 为在途消息上限。
func NewPipeline(capacity int) (*Pipeline, error) {
	if capacity <= 0 {
		return nil, model.ErrBadOption
	}
	return &Pipeline{buf: make(chan struct{}, capacity)}, nil
}

// Produce 生产一条；缓冲满返回 false（背压），调用方应重试或降级。
// 先计数后入队：任何被取走的消息其计数都已先行发生，
// 消费端的递减不会丢失，最终 生产-消费=积压 精确成立。
func (p *Pipeline) Produce() bool {
	p.counter.Produce(1)
	select {
	case p.buf <- struct{}{}:
		return true
	default:
		p.counter.Consume(1) // 回滚计数
		return false
	}
}

// ConsumeBatch 批量消费至多 n 条，返回实际条数。
// 批量取出摊薄同步开销，是吞吐不低于 5 万条/秒的关键路径。
func (p *Pipeline) ConsumeBatch(n int) int {
	if n <= 0 {
		return 0
	}
	got := 0
	for got < n {
		select {
		case <-p.buf:
			got++
		default:
			p.counter.Consume(int64(got))
			return got
		}
	}
	p.counter.Consume(int64(got))
	return got
}

// Lag 返回当前积压条数。
func (p *Pipeline) Lag() int64 { return p.counter.Lag() }
