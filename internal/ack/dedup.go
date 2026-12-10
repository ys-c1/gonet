package ack

import (
	"sync"
	"time"
)

// Dedup 是消费者侧的有界幂等闸门。
//
// Broker 侧的 Tracker 已经把每条消息的重投限制为至多 1 次，但“确认与超时
// 并发”时仍可能出现这样的边界交错：首次投递的业务还在执行、确认尚未到达，
// 超时扫描已把唯一一次重投副本发出。Dedup 以消息 ID 为幂等键，保证同一个
// ID 的业务函数在 TTL 窗口内只执行一次，从消费端把“重复处理”压到 0。
//
// 内存有双重上界：
//   - TTL：过期键在插入与 Prune 时被清理，覆盖“首次投递 + 一次重投”的
//     完整生命周期后即可回收；
//   - MaxKeys：键数超过硬上限时淘汰最旧键，保证长期高吞吐运行下堆不无限增长。
type Dedup struct {
	mu      sync.Mutex
	ttl     time.Duration
	maxKeys int
	clock   Clock
	// keys 记录每个 ID 第一次被见到的时间；重复判定为 now-at < ttl（含边界
	// now-at == ttl 视为过期，与超时判定的含等号口径一致）。
	keys map[int]time.Time
}

// NewDedup 创建幂等闸门。ttl<=0 或 maxKeys<=0 时取默认值；clock 为 nil
// 时使用系统时钟，测试可注入假时钟精确驱动边界。
func NewDedup(ttl time.Duration, maxKeys int, clock Clock) *Dedup {
	if ttl <= 0 {
		ttl = DefaultDedupTTL
	}
	if maxKeys <= 0 {
		maxKeys = DefaultMaxSeen
	}
	if clock == nil {
		clock = SystemClock{}
	}
	return &Dedup{
		ttl:     ttl,
		maxKeys: maxKeys,
		clock:   clock,
		keys:    make(map[int]time.Time),
	}
}

// Once 保证 id 的业务函数在幂等窗口内至多执行一次。
//
// 返回 ran=false 表示本次是重复投递，work 不会被调用；ran=true 表示本次是
// 窗口内的首次执行，work 已被同步调用（若 work 为 nil 则只占位）。
// 键在调用 work 之前占位，因此两个 goroutine 并发处理同一 ID 时，只有一个
// 能成为执行者，另一个立即得到重复结论。
func (d *Dedup) Once(id int, now time.Time, work func() error) (ran bool, err error) {
	d.mu.Lock()
	if at, ok := d.keys[id]; ok && now.Sub(at) < d.ttl {
		d.mu.Unlock()
		return false, nil
	}
	d.keys[id] = now
	d.evictLocked(now)
	d.mu.Unlock()

	if work == nil {
		return true, nil
	}
	return true, work()
}

// Seen 报告 id 当前是否仍在幂等窗口内（不占位、不执行任何动作）。
func (d *Dedup) Seen(id int, now time.Time) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	at, ok := d.keys[id]
	return ok && now.Sub(at) < d.ttl
}

// Prune 清理所有过期键，返回清理数量。
func (d *Dedup) Prune(now time.Time) int {
	d.mu.Lock()
	defer d.mu.Unlock()
	n := 0
	for k, at := range d.keys {
		if now.Sub(at) >= d.ttl {
			delete(d.keys, k)
			n++
		}
	}
	return n
}

// Len 返回当前键数（含尚未被 Prune 的过期键）。
func (d *Dedup) Len() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return len(d.keys)
}

// evictLocked 先清过期键，再在超出硬上限时淘汰最旧键，使 len(keys) <= maxKeys。
// 调用方必须持有 d.mu。
func (d *Dedup) evictLocked(now time.Time) {
	for k, at := range d.keys {
		if now.Sub(at) >= d.ttl {
			delete(d.keys, k)
		}
	}
	for len(d.keys) > d.maxKeys {
		var oldest int
		var oldestAt time.Time
		first := true
		for k, at := range d.keys {
			if first || at.Before(oldestAt) {
				oldest, oldestAt = k, at
				first = false
			}
		}
		delete(d.keys, oldest)
	}
}
