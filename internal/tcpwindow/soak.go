package tcpwindow

import (
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// SoakConfig 配置“窗口为零”边界长期运行场景。
type SoakConfig struct {
	// Cycles 零窗口开合循环数。
	Cycles int `json:"cycles"`
	// RingBytes 接收环容量与窗口上限（字节）。
	RingBytes int `json:"ringBytes"`
	// Chunk 发送/读取块大小。
	Chunk int `json:"chunk"`
}

// DefaultSoakConfig 是验收命令的默认长稳配置。
func DefaultSoakConfig() SoakConfig {
	return SoakConfig{Cycles: 200, RingBytes: 128 << 10, Chunk: 16 << 10}
}

// SoakCycle 记录单个零窗口循环的时序。
type SoakCycle struct {
	Index       int     `json:"index"`
	FillMS      float64 `json:"fillMs"`     // 本轮启动到发送方停在零窗口
	RecoveryMS  float64 `json:"recoveryMs"` // 放开 drain 到本轮全部字节交付完成
	ReachedZero bool    `json:"reachedZero"`
	Bytes       int64   `json:"bytes"`
}

// SoakReport 是零窗口长稳报告。
type SoakReport struct {
	Config             SoakConfig      `json:"config"`
	CompletedCycles    int             `json:"completedCycles"`
	TotalBytes         int64           `json:"totalBytes"`
	DeliveredBytes     int64           `json:"deliveredBytes"`
	Mismatches         int64           `json:"mismatches"`
	OverflowEvents     int64           `json:"overflowEvents"`
	WindowViolations   int64           `json:"windowViolations"`
	ZeroReachedCycles  int             `json:"zeroReachedCycles"`
	Cycles             []SoakCycle     `json:"cycleTiming"`
	FirstThirdMedianMS float64         `json:"firstThirdMedianRecoveryMs"`
	LastThirdMedianMS  float64         `json:"lastThirdMedianRecoveryMs"`
	DegradationRatio   float64         `json:"degradationRatio"`
	MaxRecoveryMS      float64         `json:"maxRecoveryMs"`
	GoroutinesBefore   int             `json:"goroutinesBefore"`
	GoroutinesAfter    int             `json:"goroutinesAfter"`
	GoroutineGrowth    int             `json:"goroutineGrowth"`
	HeapBeforeMiB      float64         `json:"heapBeforeMiB"`
	HeapAfterMiB       float64         `json:"heapAfterMiB"`
	HeapDriftRatio     float64         `json:"heapDriftRatio"`
	DurationMS         float64         `json:"durationMs"`
	Gates              map[string]bool `json:"gates"`
	Pass               bool            `json:"pass"`
}

// pauseGate 控制接收应用是否继续 drain；初始可处于暂停态，
// Resume 广播唤醒所有等待者。
type pauseGate struct {
	mu     sync.Mutex
	cond   *sync.Cond
	paused bool
}

func newPauseGate(initialPaused bool) *pauseGate {
	g := &pauseGate{paused: initialPaused}
	g.cond = sync.NewCond(&g.mu)
	return g
}

func (g *pauseGate) resume() {
	g.mu.Lock()
	g.paused = false
	g.cond.Broadcast()
	g.mu.Unlock()
}

func (g *pauseGate) waitWhilePaused() {
	g.mu.Lock()
	defer g.mu.Unlock()
	for g.paused {
		g.cond.Wait()
	}
}

func waitUntilTimeout(timeout time.Duration, step time.Duration, fn func() bool) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if fn() {
			return true
		}
		time.Sleep(step)
	}
	return fn()
}

// waitWGTimeout 等待 WaitGroup 归零或超时，避免异常场景把验收永久挂住。
func waitWGTimeout(wg *sync.WaitGroup, timeout time.Duration) bool {
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
		return true
	case <-time.After(timeout):
		return false
	}
}

func medianFloat(xs []float64) float64 {
	if len(xs) == 0 {
		return 0
	}
	sorted := append([]float64(nil), xs...)
	sort.Float64s(sorted)
	n := len(sorted)
	if n%2 == 1 {
		return sorted[n/2]
	}
	return (sorted[n/2-1] + sorted[n/2]) / 2
}

// RunZeroWindowSoak 执行多轮独立的零窗口边界循环。
//
// 每一轮：
//  1. 新建控制器与容量 RingBytes 的接收环，drain 初始暂停；
//  2. 发送量 = 4×RingBytes（大于窗口），因此环填满、对端窗口归零时
//     发送方必然在 WaitGrant 的 Cond 上真实停放（以 ZeroWindowWaits
//     计数 + ring.Free()==0 双重确认）；
//  3. 放开 drain，测量从恢复到本轮全部字节精确交付的时延；
//  4. 三个 goroutine 全部 Join，再进入下一轮。
//
// 多轮之间状态完全重建，配合跨轮时延/内存中位数对比与 goroutine 计数，
// 验证“窗口为零这一边界上长期运行不退化、不泄漏、计数不错”。
func RunZeroWindowSoak(cfg SoakConfig) SoakReport {
	if cfg.Cycles <= 0 {
		cfg.Cycles = 200
	}
	if cfg.RingBytes <= 0 {
		cfg.RingBytes = 128 << 10
	}
	if cfg.Chunk <= 0 || cfg.Chunk > cfg.RingBytes {
		cfg.Chunk = 16 << 10
		if cfg.Chunk > cfg.RingBytes {
			cfg.Chunk = cfg.RingBytes
		}
	}
	rep := SoakReport{Config: cfg, Gates: map[string]bool{}}

	runtime.GC()
	var ms0 runtime.MemStats
	runtime.ReadMemStats(&ms0)
	g0 := runtime.NumGoroutine()
	startAll := time.Now()

	const parkTimeout = 5 * time.Second
	const cycleTimeout = 15 * time.Second

	cycles := make([]SoakCycle, 0, cfg.Cycles)
	heapSamples := make([]float64, 0, cfg.Cycles)
	var totalDelivered, totalMismatch, totalOverflow, totalViolations int64
	zeroReached := 0
	allCyclesOK := true

	for i := 0; i < cfg.Cycles; i++ {
		cycleBytes := int64(cfg.RingBytes) * 4
		ctrl, err := NewController(cfg.RingBytes, cfg.RingBytes)
		if err != nil {
			allCyclesOK = false
			break
		}
		ring, err := newByteRing(cfg.RingBytes)
		if err != nil {
			allCyclesOK = false
			break
		}
		gate := newPauseGate(true) // drain 一开始暂停，制造零窗口
		segCh := make(chan *segment, 4)

		var delivered, mismatches, overflowEvents int64
		var wg sync.WaitGroup
		tStart := time.Now()

		// 接收 drain：先在 gate 上等待，resume 后批量读环并校验。
		wg.Add(1)
		go func() {
			defer wg.Done()
			buf := make([]byte, cfg.Chunk)
			var off int64
			gate.waitWhilePaused()
			for {
				n, ok := ring.ReadBlocks(buf)
				if !ok {
					return
				}
				for j := 0; j < n; j++ {
					if buf[j] != patternByte(off+int64(j)) {
						atomic.AddInt64(&mismatches, 1)
						break
					}
				}
				off += int64(n)
				atomic.AddInt64(&delivered, int64(n))
				_ = ctrl.SetPeerWin(ring.Free())
			}
		}()

		// 链路泵。
		wg.Add(1)
		go func() {
			defer wg.Done()
			for seg := range segCh {
				n, werr := ring.Write(seg.data)
				if werr != nil {
					atomic.AddInt64(&overflowEvents, 1)
				}
				_ = ctrl.ReportArrival(n, ring.Free())
				putSegmentBuf(seg.data)
			}
			ring.Close()
		}()

		// 发送循环：数据量大于窗口，必然在零窗口处停放。
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer close(segCh)
			var off int64
			for off < cycleBytes {
				want := cfg.Chunk
				if rem := cycleBytes - off; int64(want) > rem {
					want = int(rem)
				}
				g, gerr := ctrl.WaitGrant(want)
				if gerr != nil {
					return
				}
				buf := getSegmentBuf(g)
				for j := 0; j < g; j++ {
					buf[j] = patternByte(off + int64(j))
				}
				segCh <- &segment{off: off, data: buf}
				off += int64(g)
			}
		}()

		// 等待发送方真实停在零窗口：控制器零等待计数 >0 且环已满。
		parked := waitUntilTimeout(parkTimeout, 100*time.Microsecond, func() bool {
			s := ctrl.Snapshot()
			return s.ZeroWindowWaits > 0 && ring.Free() == 0
		})
		fillMS := float64(time.Since(tStart).Microseconds()) / 1000.0
		if parked {
			zeroReached++
		}

		// 放开 drain，测量恢复到整轮完成的时延。
		tResume := time.Now()
		gate.resume()
		cycleDone := waitWGTimeout(&wg, cycleTimeout)
		recoveryMS := float64(time.Since(tResume).Microseconds()) / 1000.0
		if !cycleDone {
			recoveryMS = -1
			allCyclesOK = false
		}

		snap := ctrl.Snapshot()
		cyc := SoakCycle{
			Index: i, FillMS: fillMS, RecoveryMS: recoveryMS,
			ReachedZero: parked, Bytes: cycleBytes,
		}
		cycles = append(cycles, cyc)
		rep.CompletedCycles++

		d := atomic.LoadInt64(&delivered)
		totalDelivered += d
		totalMismatch += atomic.LoadInt64(&mismatches)
		totalOverflow += atomic.LoadInt64(&overflowEvents)
		totalViolations += snap.Violations
		if d != cycleBytes || atomic.LoadInt64(&mismatches) != 0 ||
			atomic.LoadInt64(&overflowEvents) != 0 || snap.Violations != 0 ||
			snap.InFlight != 0 || !parked {
			allCyclesOK = false
		}

		// 每轮强制 GC 后采样存活堆，消除轮次间垃圾堆积对漂移比的干扰。
		runtime.GC()
		var ms runtime.MemStats
		runtime.ReadMemStats(&ms)
		heapSamples = append(heapSamples, float64(ms.HeapAlloc)/(1<<20))
	}

	rep.DurationMS = float64(time.Since(startAll).Microseconds()) / 1000.0
	runtime.GC()
	var ms1 runtime.MemStats
	runtime.ReadMemStats(&ms1)
	g1 := runtime.NumGoroutine()

	recs := make([]float64, 0, len(cycles))
	maxRec := 0.0
	for _, c := range cycles {
		if c.RecoveryMS > maxRec {
			maxRec = c.RecoveryMS
		}
		if c.RecoveryMS >= 0 {
			recs = append(recs, c.RecoveryMS)
		}
	}
	third := len(recs) / 3
	if third < 1 {
		third = 1
	}
	firstMed := medianFloat(recs[:third])
	lastMed := medianFloat(recs[len(recs)-third:])
	ratio := 0.0
	if firstMed > 0 {
		ratio = lastMed / firstMed
	}
	hThird := len(heapSamples) / 3
	if hThird < 1 {
		hThird = 1
	}
	hFirstMed := medianFloat(heapSamples[:hThird])
	hLastMed := medianFloat(heapSamples[len(heapSamples)-hThird:])
	hDrift := 0.0
	if hFirstMed > 0 {
		hDrift = hLastMed / hFirstMed
	}

	rep.Cycles = cycles
	rep.TotalBytes = int64(cfg.Cycles) * int64(cfg.RingBytes) * 4
	rep.DeliveredBytes = totalDelivered
	rep.Mismatches = totalMismatch
	rep.OverflowEvents = totalOverflow
	rep.WindowViolations = totalViolations
	rep.ZeroReachedCycles = zeroReached
	rep.FirstThirdMedianMS = firstMed
	rep.LastThirdMedianMS = lastMed
	rep.DegradationRatio = ratio
	rep.MaxRecoveryMS = maxRec
	rep.GoroutinesBefore = g0
	rep.GoroutinesAfter = g1
	rep.GoroutineGrowth = g1 - g0
	rep.HeapBeforeMiB = float64(ms0.HeapAlloc) / (1 << 20)
	rep.HeapAfterMiB = float64(ms1.HeapAlloc) / (1 << 20)
	rep.HeapDriftRatio = hDrift

	rep.Gates["every_cycle_reaches_zero_window"] = zeroReached == cfg.Cycles
	rep.Gates["all_bytes_delivered_exact"] = totalDelivered == rep.TotalBytes && totalMismatch == 0
	rep.Gates["zero_overflow_and_violation"] = totalOverflow == 0 && totalViolations == 0
	rep.Gates["recovery_no_degradation"] = ratio > 0 && ratio <= 2.0 && lastMed <= 50
	rep.Gates["memory_no_drift"] = hDrift <= 1.5 && rep.HeapAfterMiB <= float64(MemoryBudget32MiB)/(1<<20)
	rep.Gates["goroutine_no_leak"] = rep.GoroutineGrowth <= 8
	rep.Gates["all_cycles_completed"] = allCyclesOK && rep.CompletedCycles == cfg.Cycles
	rep.Pass = true
	for _, ok := range rep.Gates {
		if !ok {
			rep.Pass = false
		}
	}
	return rep
}
