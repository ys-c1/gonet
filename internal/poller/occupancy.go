package poller

import (
	"context"
	"sync/atomic"
	"time"
)

// OccupancyReport 用进程 CPU 时间/墙钟时间度量派发循环的真实处理占用，
// 单位是“占满一个核的百分比”（单核口径，与题面 12%/65% 的循环占用同口径）。
type OccupancyReport struct {
	DurationMS     float64 `json:"durationMs"`
	TargetFPS      int     `json:"targetFps"`
	FixedCorePct   float64 `json:"fixedEventDrivenCorePct"`
	FixedFrames    int64   `json:"fixedFrames"`
	FixedInjected  int64   `json:"fixedInjected"`
	SpinCorePct    float64 `json:"naiveLTSpinCorePct"`
	SpinRounds     int64   `json:"spinRounds"`
	SpinFrames     int64   `json:"spinFrames"`
	SpinInjected   int64   `json:"spinInjected"`
	FixedGatePct   float64 `json:"fixedGatePct"`
	FixedPass      bool    `json:"fixedPass"`
	SpinContrastOK bool    `json:"spinContrastOk"`
}

// MeasureOccupancy 在同一进程内先后跑两个等长阶段并采样 rusage：
//   - fixed：真实 Dispatcher（ET 式唤醒 + drain，空闲阻塞在 Wait）；
//   - spin ：朴素 LT 忙轮询（每轮无阻塞扫描全部 FD，复现 65% 一类的高占用）。
func MeasureOccupancy(duration time.Duration, fps, fds int, fixedGatePct float64) (*OccupancyReport, error) {
	if duration <= 0 {
		duration = 1500 * time.Millisecond
	}
	if fps <= 0 {
		fps = 1000
	}
	if fds <= 0 {
		fds = 64
	}
	if fixedGatePct <= 0 {
		fixedGatePct = 20
	}

	// 阶段 1：事件驱动修复路径。
	cpu0 := rusageCPUNS()
	wall0 := time.Now()
	fixedFrames, fixedInjected := runFixedOccupancyPhase(duration, fps, fds)
	cpu1 := rusageCPUNS()
	wall1 := time.Now()
	fixedPct := cpuRatioPct(cpu1-cpu0, wall1.Sub(wall0))

	// 阶段 2：朴素 LT 忙等对照。
	cpu2 := rusageCPUNS()
	wall2 := time.Now()
	spinRounds, spinFrames, spinInjected := runSpinOccupancyPhase(duration, fps, fds)
	cpu3 := rusageCPUNS()
	wall3 := time.Now()
	spinPct := cpuRatioPct(cpu3-cpu2, wall3.Sub(wall2))

	return &OccupancyReport{
		DurationMS:    float64(duration.Milliseconds()),
		TargetFPS:     fps,
		FixedCorePct:  round2(fixedPct),
		FixedFrames:   fixedFrames,
		FixedInjected: fixedInjected,
		SpinCorePct:   round2(spinPct),
		SpinRounds:    spinRounds,
		SpinFrames:    spinFrames,
		SpinInjected:  spinInjected,
		FixedGatePct:  fixedGatePct,
		FixedPass:     fixedPct <= fixedGatePct,
		// 忙等对照应当显著高占用（>=40% 单核），用于证明度量能区分两种策略。
		SpinContrastOK: spinPct >= 40,
	}, nil
}

// pacingInterval 把请求帧率换算成 tick 间隔；本环境（WSL2）定时器粒度约 1ms，
// 小于 1ms 的间隔会被合并，因此钳到 1ms，避免给出名义上达不到的速率。
func pacingInterval(fps int) time.Duration {
	d := time.Second / time.Duration(fps)
	if d < time.Millisecond {
		d = time.Millisecond
	}
	return d
}

func cpuRatioPct(cpuNS int64, wall time.Duration) float64 {
	if wall <= 0 || cpuNS <= 0 {
		return 0
	}
	return float64(cpuNS) / float64(wall.Nanoseconds()) * 100
}

func round2(v float64) float64 {
	return float64(int(v*100+0.5)) / 100
}

// runFixedOccupancyPhase 以 fps 速率向 fds 注入小帧，Dispatcher 事件驱动派发。
func runFixedOccupancyPhase(duration time.Duration, fps, fds int) (frames int64, injected int64) {
	conns := make(map[int]*SimConn, fds)
	for fd := 0; fd < fds; fd++ {
		conns[fd] = NewSimConn(fd)
	}
	var delivered, sent atomic.Int64
	waiter := NewChanWaiter()
	d := NewDispatcher(waiter, simReadFunc(conns),
		WithHandler(func(_ int, _ uint64, _ []byte) { delivered.Add(1) }),
		WithStats(NewStats()),
	)
	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan struct{})
	go func() { _ = d.Run(ctx); close(runDone) }()

	prodDone := make(chan struct{})
	go func() {
		defer close(prodDone)
		ticker := time.NewTicker(pacingInterval(fps))
		defer ticker.Stop()
		deadline := time.Now().Add(duration)
		i := 0
		for time.Now().Before(deadline) {
			select {
			case <-ticker.C:
				fd := i % fds
				payload := []byte("poller-occupancy-frame-0000000000")
				conns[fd].Inject(EncodeFrame(payload), mark{seq: i})
				waiter.Notify(fd)
				sent.Add(1)
				i++
			case <-ctx.Done():
				return
			}
		}
	}()
	<-prodDone
	// 等待引擎把注入的帧全部派发，再停止计时阶段。
	deadline := time.Now().Add(2 * time.Second)
	for delivered.Load() < sent.Load() && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	<-runDone
	d.Close()
	_ = waiter.Close()
	return delivered.Load(), sent.Load()
}

// runSpinOccupancyPhase 是朴素 LT 忙轮询：每轮无阻塞扫描全部 FD 并尽量读，
// 队列空时仍持续扫描（这正是水平触发误用导致高占用的形态）。
func runSpinOccupancyPhase(duration time.Duration, fps, fds int) (rounds, frames, injected int64) {
	conns := make(map[int]*SimConn, fds)
	asms := make(map[int]*Assembler, fds)
	for fd := 0; fd < fds; fd++ {
		conns[fd] = NewSimConn(fd)
		asms[fd] = NewAssembler(0, 0)
	}
	stop := make(chan struct{})
	var produced atomic.Int64
	go func() {
		ticker := time.NewTicker(pacingInterval(fps))
		defer ticker.Stop()
		i := 0
		for {
			select {
			case <-ticker.C:
				fd := i % fds
				payload := []byte("poller-spin-occupancy-frame-00000000000")
				conns[fd].Inject(EncodeFrame(payload), mark{seq: i})
				produced.Add(1)
				i++
			case <-stop:
				return
			}
		}
	}()

	scratch := make([]byte, 8192)
	deadline := time.Now().Add(duration)
	for time.Now().Before(deadline) {
		atomic.AddInt64(&rounds, 1)
		for fd := 0; fd < fds; fd++ {
			n, _ := conns[fd].ReadNonBlocking(scratch)
			if n > 0 {
				fs, _ := asms[fd].Push(scratch[:n])
				atomic.AddInt64(&frames, int64(len(fs)))
			}
		}
	}
	close(stop)
	time.Sleep(50 * time.Millisecond)
	return atomic.LoadInt64(&rounds), atomic.LoadInt64(&frames), produced.Load()
}
