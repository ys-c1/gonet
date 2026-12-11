// Package drain 做优雅停机与连接排空。
//
// 停机分两步走：
//
//  1. Shutdown 开始后立即停止接入新连接（Acquire 返回 model.ErrClosed），
//     已接入的活跃连接一律等它正常结束，绝不在此阶段断开；
//  2. 宽限期 graceMS 内仍未结束的连接才强制断开，断开数量计入 ForceClosed，
//     宽限期为 0 表示一停机就强制断开。
//
// 时间通过 Clock 注入，测试可用虚拟时钟确定性地推进；默认用墙上时钟。
package drain

import (
	"sync"
	"time"

	"gonet/internal/model"
)

// Conn 是一条连接。
type Conn struct {
	ID     int
	Active bool
	IdleMS int
}

// Plan 返回排空顺序：先关空闲最久的，再关活跃的。
//
// 注意：这只是顺序辅助，活跃连接排在最后并不意味着要主动断开它们；
// 真正的停机流程由 Drainer 负责，活跃连接必须等其正常结束，
// 只有超过宽限期仍未结束时才强制断开。
func Plan(cs []Conn, forceAfterMS int) ([]int, error) {
	if forceAfterMS < 0 {
		return nil, model.ErrBadOption
	}
	var idle, active []int
	for _, c := range cs {
		if c.Active {
			active = append(active, c.ID)
			continue
		}
		idle = append(idle, c.ID)
	}
	out := append([]int(nil), idle...)
	for i := len(active) - 1; i >= 0; i-- {
		out = append(out, active[i])
	}
	return out, nil
}

// MustForce 判断等待是否超时。
func MustForce(elapsedMS, forceAfterMS int) bool {
	return forceAfterMS > 0 && elapsedMS >= forceAfterMS
}

// Clock 抽象时间来源，毫秒为单位，单调不减。
type Clock func() int64

// RealClock 返回墙上时钟（毫秒）。
func RealClock() Clock {
	start := time.Now()
	return func() int64 {
		return time.Since(start).Milliseconds()
	}
}

// Config 是 Drainer 的配置。
type Config struct {
	// MaxConns 最大并发连接数，必须 > 0。
	MaxConns int
	// GraceMS 停机宽限期（毫秒）：超过后仍未结束的连接被强制断开。
	// 0 表示进入停机立即强制断开；不能为负。
	GraceMS int64
	// Now 时间来源，nil 时用 RealClock。
	Now Clock
}

// Result 是一次停机的统计结果。
type Result struct {
	// Completed 停机期间正常结束的连接数。
	Completed int
	// ForceClosed 超过宽限期被强制断开的连接数。
	ForceClosed int
	// Rejected 停机开始后被拒绝接入的请求数（拒绝而非处理失败，不会产生 5xx）。
	Rejected int
	// ElapsedMS 本次停机耗时（毫秒）。
	ElapsedMS int64
}

// Drainer 管理连接生命周期与优雅停机，零值不可用，用 New 构造。
// 所有方法并发安全；Shutdown 可被多个 goroutine 同时调用，拿到的结果一致。
type Drainer struct {
	now     Clock
	graceMS int64
	max     int

	mu     sync.Mutex
	cond   *sync.Cond   // 状态变化/宽限期到点时广播
	conns  map[int]bool // 在册连接，true 表示活跃（请求进行中）
	active int
	nextID int

	rejected  int
	completed int
	forced    int

	shutting bool
	startMS  int64
	done     bool
	result   Result

	// graceTimer 在宽限期到点时广播一次；提前收尾时会被 Stop 掉，避免 goroutine 残留。
	graceTimer *time.Timer
}

// New 构造 Drainer。
func New(cfg Config) (*Drainer, error) {
	if cfg.MaxConns <= 0 {
		return nil, model.ErrBadOption
	}
	if cfg.GraceMS < 0 {
		return nil, model.ErrBadOption
	}
	now := cfg.Now
	if now == nil {
		now = RealClock()
	}
	d := &Drainer{
		now:     now,
		graceMS: cfg.GraceMS,
		max:     cfg.MaxConns,
		conns:   make(map[int]bool),
	}
	d.cond = sync.NewCond(&d.mu)
	return d, nil
}

// Acquire 接入一条新连接并标记为活跃。
//
// 停机开始后返回 model.ErrClosed（拒绝接入，不是处理失败，不会产生 5xx）；
// 连接数打满时返回 model.ErrFull。
func (d *Drainer) Acquire() (int, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.shutting {
		d.rejected++
		return 0, model.ErrClosed
	}
	if len(d.conns) >= d.max {
		return 0, model.ErrFull
	}
	d.nextID++
	id := d.nextID
	d.conns[id] = true
	d.active++
	return id, nil
}

// Release 标记请求处理完成：连接回到空闲态，仍在册等待复用或关闭。
// 对不存在或已结束的连接调用是空操作。
func (d *Drainer) Release(id int) {
	d.mu.Lock()
	defer d.mu.Unlock()
	active, ok := d.conns[id]
	if !ok || !active {
		return
	}
	d.conns[id] = false
	d.active--
	if d.shutting {
		d.cond.Broadcast()
	}
}

// Close 正常关闭一条连接。
//
// 若连接仍活跃（请求没走完），计入 Completed 并移除；
// 已经 Release 回到空闲态的连接直接移除。停机流程中的强制断开不走这里。
func (d *Drainer) Close(id int) {
	d.mu.Lock()
	defer d.mu.Unlock()
	active, ok := d.conns[id]
	if !ok {
		return
	}
	delete(d.conns, id)
	if active {
		d.active--
	}
	d.completed++
	if d.shutting {
		d.cond.Broadcast()
	}
}

// Len 返回当前在册连接数。
func (d *Drainer) Len() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return len(d.conns)
}

// Active 返回活跃（请求进行中）连接数。
func (d *Drainer) Active() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.active
}

// ShuttingDown 报告是否已进入停机。
func (d *Drainer) ShuttingDown() bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.shutting
}

// Rejected 返回停机开始后被拒绝接入的请求数。
func (d *Drainer) Rejected() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.rejected
}

// finishLocked 收尾：强制断开全部残留连接并固化结果。调用时须持有锁。
func (d *Drainer) finishLocked() {
	if d.graceTimer != nil {
		d.graceTimer.Stop()
	}
	for id, active := range d.conns {
		if active {
			d.active--
		}
		d.forced++
		delete(d.conns, id)
	}
	d.done = true
	d.result = Result{
		Completed:   d.completed,
		ForceClosed: d.forced,
		Rejected:    d.rejected,
		ElapsedMS:   d.now() - d.startMS,
	}
	d.cond.Broadcast()
}

// ShutdownStep 推进一次停机状态机，不阻塞，返回当前累计结果。
//
// 第一次调用进入停机：停止接入、立即清退空闲连接；之后每次调用按 now()
// 检查宽限期是否到点，到点则强制断开全部残留活跃连接。连接已全部正常
// 结束时立即收尾，不必等满宽限期。可重复调用，完成后结果保持不变。
func (d *Drainer) ShutdownStep() Result {
	d.mu.Lock()
	defer d.mu.Unlock()

	if !d.shutting {
		d.shutting = true
		d.startMS = d.now()
		// 第一阶段：清退所有空闲连接，活跃连接一律保留等待正常结束。
		for id, active := range d.conns {
			if active {
				continue
			}
			delete(d.conns, id)
			d.completed++
		}
	}

	// 连接已全部归零则立即收尾；否则宽限期到点后强制断开残留连接。
	if !d.done && (len(d.conns) == 0 || d.now()-d.startMS >= d.graceMS) {
		d.finishLocked()
	}

	if d.done {
		return d.result
	}
	return Result{
		Completed:   d.completed,
		ForceClosed: d.forced,
		Rejected:    d.rejected,
		ElapsedMS:   d.now() - d.startMS,
	}
}

// Shutdown 阻塞到停机完成：所有连接正常结束，或超过 graceMS 后强制断开。
// 多个 goroutine 并发调用时，只有第一次真正启动停机，其余在条件变量上
// 挂起等待同一结果，因此各调用方观测到的断开数完全一致，也不会空转抢锁。
func (d *Drainer) Shutdown() Result {
	d.mu.Lock()
	if !d.shutting {
		d.shutting = true
		d.startMS = d.now()
		for id, active := range d.conns {
			if active {
				continue
			}
			delete(d.conns, id)
			d.completed++
		}
	}
	// 宽限期定时器惰性创建：纯轮询 ShutdownStep 的用户不需要它；
	// 先 Step 后阻塞等待时也能在这里补上，避免没有连接事件时永久等待。
	// AfterFunc 自带内部 goroutine，被 finishLocked 里的 Stop 取消后不会残留。
	if d.graceMS > 0 && d.graceTimer == nil {
		d.graceTimer = time.AfterFunc(time.Duration(d.graceMS)*time.Millisecond, func() {
			d.mu.Lock()
			d.cond.Broadcast()
			d.mu.Unlock()
		})
	}
	for !d.done {
		// 连接归零立即收尾，否则等连接事件或宽限期定时器广播。
		if len(d.conns) == 0 || d.now()-d.startMS >= d.graceMS {
			d.finishLocked()
			break
		}
		d.cond.Wait()
	}
	r := d.result
	d.mu.Unlock()
	return r
}
