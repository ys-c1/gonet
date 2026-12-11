// Package metrics 汇总连接指标口径。
//
// 旧实现用累计计数器做差值（Accepted-Closed-Reset）推算打开数，重复或多路径
// 的关闭事件会被重复计数，失败尝试也不进入成功率分母，导致打开数虚高、关闭数
// 多算、成功率失真。本包改为按连接 ID 的事件溯源状态机：
//
//   - 每个连接 ID 只在 Accept 时进入 live 集合，打开数就是 live 集合大小；
//   - Close/Reset/Fail 均为幂等终态事件，同一连接的重复事件直接丢弃，
//     从根上消除一条关闭被多条路径各记一次的问题；
//   - 成功率分母按 ID 去重，覆盖全部建立成功与失败的尝试；
//   - 关闭速率用固定 60 槽环形桶统计最近 60 秒，无 goroutine、无每连接定时器。
package metrics

import (
	"sync"
	"time"
)

// Counter 是连接计数快照。
type Counter struct {
	Accepted int
	Closed   int
	Reset    int
	Failed   int
}

// Open 返回当前打开连接数。
func Open(c Counter) int {
	n := c.Accepted - c.Closed - c.Reset
	if n < 0 {
		return 0
	}
	return n
}

// SuccessRate 返回成功建立比例。
func SuccessRate(c Counter) float64 {
	total := c.Accepted + c.Failed
	if total <= 0 {
		return 0
	}
	return float64(c.Accepted) / float64(total)
}

// Mismatch 判断口径是否自洽：关闭类事件多于接受。
func Mismatch(c Counter) bool {
	return c.Closed+c.Reset > c.Accepted
}

// EventType 是连接生命周期事件类型。零值非法，会被 Tracker 忽略。
type EventType int

const (
	// EventAccept 连接成功建立，进入 live 集合。
	EventAccept EventType = iota + 1
	// EventClose 连接正常关闭。
	EventClose
	// EventReset 连接被 RST 异常关闭。
	EventReset
	// EventFail 连接尝试失败（从未建立成功）。
	EventFail
)

// Event 是一条带连接 ID 的生命周期事件。
type Event struct {
	ID   int64
	Type EventType
}

// minuteBuckets 是关闭速率环形桶的槽位数，每槽对应 1 秒。
const minuteBuckets = 60

// maxFailedTracked 限制失败 ID 去重集合的上限，防止超长运行期内存无界增长。
// 触顶后清空重建：仅在极端规模下发生，语义上放宽失败去重窗口，不影响其它口径。
const maxFailedTracked = 1 << 18

// closeSlot 是关闭速率环形桶的一个秒槽。
type closeSlot struct {
	sec int64 // 该槽当前归属的 unix 秒；与查询时间不匹配即视为过期空槽
	n   int
}

// Tracker 是并发安全的连接指标追踪器，按连接 ID 去重维护真实生命周期。
// 零值不可用，请用 NewTracker 构造。
type Tracker struct {
	mu sync.RWMutex

	// live 是当前真正打开的连接 ID 集合，打开数即其长度。
	live map[int64]struct{}
	// failed 记录已计入失败的尝试 ID，用于失败事件去重。
	failed map[int64]struct{}

	accepted int
	closed   int
	reset    int
	failN    int

	// 最近 60 秒关闭量环形桶，只在连接首次进入终态时记一次。
	slots [minuteBuckets]closeSlot

	now func() time.Time
}

// NewTracker 构造追踪器。
func NewTracker() *Tracker {
	return &Tracker{
		live:   make(map[int64]struct{}),
		failed: make(map[int64]struct{}),
		now:    time.Now,
	}
}

// Apply 记录一条生命周期事件，重复或与当前状态矛盾的事件被幂等忽略。
func (t *Tracker) Apply(ev Event) {
	t.ApplyAt(ev, t.now())
}

// ApplyAt 与 Apply 相同，但使用指定时间（用于关闭速率窗口的确定性测试）。
func (t *Tracker) ApplyAt(ev Event, at time.Time) {
	if ev.ID == 0 || ev.Type < EventAccept || ev.Type > EventFail {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()

	switch ev.Type {
	case EventAccept:
		if _, ok := t.live[ev.ID]; ok {
			return // 重复 Accept，忽略
		}
		// 同 ID 先前失败过、重试成功：撤回先前的失败计数，保证每个 ID 在
		// accepted+failed 中恰好出现一次，成功率不被一次尝试污染两个口径。
		if _, ok := t.failed[ev.ID]; ok {
			delete(t.failed, ev.ID)
			t.failN--
		}
		t.live[ev.ID] = struct{}{}
		t.accepted++
	case EventClose, EventReset:
		if _, ok := t.live[ev.ID]; !ok {
			return // 未建立或已终态：重复关闭/乱序事件，直接丢弃
		}
		delete(t.live, ev.ID)
		if ev.Type == EventClose {
			t.closed++
		} else {
			t.reset++
		}
		t.recordClose(at.Unix())
	case EventFail:
		if _, ok := t.live[ev.ID]; ok {
			return // 已建立的连接应走 Reset，不能再记 Fail
		}
		if _, ok := t.failed[ev.ID]; ok {
			return // 同一尝试的重复失败事件
		}
		if len(t.failed) >= maxFailedTracked {
			t.failed = make(map[int64]struct{}, maxFailedTracked)
		}
		t.failed[ev.ID] = struct{}{}
		t.failN++
	}
}

// recordClose 在秒槽中记一次关闭；调用方须持有写锁。
func (t *Tracker) recordClose(sec int64) {
	idx := sec % minuteBuckets
	if t.slots[idx].sec != sec {
		t.slots[idx] = closeSlot{sec: sec, n: 1}
		return
	}
	t.slots[idx].n++
}

// Snapshot 返回累计计数快照。恒满足
// Accepted == Closed + Reset + Open()，口径自洽由状态机构造保证。
func (t *Tracker) Snapshot() Counter {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return Counter{
		Accepted: t.accepted,
		Closed:   t.closed,
		Reset:    t.reset,
		Failed:   t.failN,
	}
}

// Open 返回当前真实打开连接数（live 集合大小，非差值推算）。
func (t *Tracker) Open() int {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return len(t.live)
}

// SuccessRate 返回成功建立比例：去重后的成功建立数 / 全部建立尝试数。
func (t *Tracker) SuccessRate() float64 {
	t.mu.RLock()
	defer t.mu.RUnlock()
	total := t.accepted + t.failN
	if total <= 0 {
		return 0
	}
	return float64(t.accepted) / float64(total)
}

// ClosesPerMinute 返回最近 60 秒内去重后的关闭（Close+Reset）次数。
func (t *Tracker) ClosesPerMinute() int {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.closesSince(t.now().Unix())
}

// closesSince 统计 (nowSec-60, nowSec] 窗口内的关闭量；调用方须持有读锁。
func (t *Tracker) closesSince(nowSec int64) int {
	cutoff := nowSec - minuteBuckets
	n := 0
	for i := range t.slots {
		if s := t.slots[i].sec; s > cutoff && s <= nowSec {
			n += t.slots[i].n
		}
	}
	return n
}
