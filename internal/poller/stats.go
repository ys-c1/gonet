package poller

import "sync/atomic"

// Counters 是 Stats 的不可变快照，便于报告与断言。
type Counters struct {
	Rounds        uint64 // 事件循环轮数（每次 Wait 唤醒后处理一批就绪 FD）
	Notifications uint64 // Wait 返回的唤醒次数（含超时空转）
	ReadyFDs      uint64 // 被派发的就绪 FD 次数
	ReadCalls     uint64 // 非阻塞 Read 调用次数
	BytesRead     uint64 // 从内核/模拟队列读到的字节数
	DrainLoops    uint64 // 单个 FD 的 drain 内层循环次数（读到 EAGAIN 为止）
	WouldBlock    uint64 // 读到 EAGAIN/EWOULDBLOCK 的次数（drain 完成标志）
	EOFCount      uint64 // 读到 EOF 的次数（对端关闭）
	Frames        uint64 // 重组出的完整帧数量
	FrameBytes    uint64 // 完整帧载荷字节总数
	Dispatched    uint64 // 实际交给 Handler 的帧数
	WorkerJobs    uint64 // 进入 worker 池的帧任务数
	Errors        uint64 // 读/等待路径的非预期错误数
	BufferRejects uint64 // 触发内存/缓冲硬上限而拒绝继续喂入的次数
	MissedEvents  uint64 // 对照基线模型统计的漏派发事件数（修复后的引擎恒为 0）
}

// Stats 是派发器的并发安全计数集合。
//
// 所有热路径计数都走 atomic，worker 池与事件循环可并发更新；
// 内存记账用 atomic.Int64 并以 CAS 维护峰值。零值可用，
// 但通常由 NewStats 创建并通过 Config.Stats 注入。
type Stats struct {
	rounds        atomic.Uint64
	notifications atomic.Uint64
	readyFDs      atomic.Uint64
	readCalls     atomic.Uint64
	bytesRead     atomic.Uint64
	drainLoops    atomic.Uint64
	wouldBlock    atomic.Uint64
	eof           atomic.Uint64
	frames        atomic.Uint64
	frameBytes    atomic.Uint64
	dispatched    atomic.Uint64
	workerJobs    atomic.Uint64
	errors        atomic.Uint64
	bufferRejects atomic.Uint64
	missedEvents  atomic.Uint64

	memUsed atomic.Int64
	memPeak atomic.Int64
}

// NewStats 创建一组零值统计。
func NewStats() *Stats {
	s := &Stats{}
	s.memPeak.Store(0)
	return s
}

func (s *Stats) addRounds(n uint64)        { s.rounds.Add(n) }
func (s *Stats) addNotifications(n uint64) { s.notifications.Add(n) }
func (s *Stats) addReadyFDs(n uint64)      { s.readyFDs.Add(n) }
func (s *Stats) addReadCalls(n uint64)     { s.readCalls.Add(n) }
func (s *Stats) addBytesRead(n uint64)     { s.bytesRead.Add(n) }
func (s *Stats) addDrainLoops(n uint64)    { s.drainLoops.Add(n) }
func (s *Stats) addWouldBlock(n uint64)    { s.wouldBlock.Add(n) }
func (s *Stats) addEOF(n uint64)           { s.eof.Add(n) }
func (s *Stats) addFrames(n uint64)        { s.frames.Add(n) }
func (s *Stats) addFrameBytes(n uint64)    { s.frameBytes.Add(n) }
func (s *Stats) addDispatched(n uint64)    { s.dispatched.Add(n) }
func (s *Stats) addWorkerJobs(n uint64)    { s.workerJobs.Add(n) }
func (s *Stats) addErrors(n uint64)        { s.errors.Add(n) }
func (s *Stats) addBufferRejects(n uint64) { s.bufferRejects.Add(n) }
func (s *Stats) addMissedEvents(n uint64)  { s.missedEvents.Add(n) }

// AddMem 增加引擎当前持有的记账字节（重组残留 + 在途帧副本），并更新峰值。
func (s *Stats) AddMem(n int64) {
	if n <= 0 {
		return
	}
	used := s.memUsed.Add(n)
	for {
		peak := s.memPeak.Load()
		if used <= peak || s.memPeak.CompareAndSwap(peak, used) {
			return
		}
	}
}

// ReleaseMem 释放记账字节。
func (s *Stats) ReleaseMem(n int64) {
	if n <= 0 {
		return
	}
	for {
		cur := s.memUsed.Load()
		next := cur - n
		if next < 0 {
			next = 0 // 记账误差兜底，不允许出现负占用
		}
		if s.memUsed.CompareAndSwap(cur, next) {
			return
		}
	}
}

// MemUsed 返回当前记账内存字节数。
func (s *Stats) MemUsed() int64 { return s.memUsed.Load() }

// MemPeak 返回运行期间记账内存峰值字节数。
func (s *Stats) MemPeak() int64 { return s.memPeak.Load() }

// Snapshot 返回当前所有计数器的值。
func (s *Stats) Snapshot() Counters {
	return Counters{
		Rounds:        s.rounds.Load(),
		Notifications: s.notifications.Load(),
		ReadyFDs:      s.readyFDs.Load(),
		ReadCalls:     s.readCalls.Load(),
		BytesRead:     s.bytesRead.Load(),
		DrainLoops:    s.drainLoops.Load(),
		WouldBlock:    s.wouldBlock.Load(),
		EOFCount:      s.eof.Load(),
		Frames:        s.frames.Load(),
		FrameBytes:    s.frameBytes.Load(),
		Dispatched:    s.dispatched.Load(),
		WorkerJobs:    s.workerJobs.Load(),
		Errors:        s.errors.Load(),
		BufferRejects: s.bufferRejects.Load(),
		MissedEvents:  s.missedEvents.Load(),
	}
}
