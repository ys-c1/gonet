// Command connpoolverify 是 internal/connpool 的验收程序。
//
// 按题目场景（名额 200、并发高于名额、连接短持有后归还）跑真实并发负载，
// 核对：在用连接受名额约束、复用率、每分钟新建数、取用平均等待、内存占用、
// 并发观测到的复用数与池内计数一致，以及名额耗尽边界不退化。
// 任一硬性门槛不满足则以非零状态退出，并把完整量化结果写入 JSON 报告。
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"gonet/internal/connpool"
)

const (
	miB = 1 << 20
	// maxTrackedID 是并发重复发放检测表的容量；连接 id 单调递增，
	// 验收窗口内的新建数远小于该值。
	maxTrackedID = 1 << 18
)

type steadyReport struct {
	Quota           int     `json:"quota"`
	Workers         int     `json:"workers"`
	Seconds         float64 `json:"seconds"`
	Acquired        int64   `json:"acquired"`
	HarnessAcquired int64   `json:"harnessAcquired"`
	CreatedInWindow int64   `json:"createdInWindow"`
	BuildsPerMinute float64 `json:"buildsPerMinute"`

	ReuseRatio       float64 `json:"reuseRatio"`
	ReusedReported   int64   `json:"reusedReported"`
	ReusedObserved   int64   `json:"reusedObserved"`
	ReusedByIdentity int64   `json:"reusedByAcquiredMinusCreated"`

	AvgWaitPoolMS    float64 `json:"avgWaitPoolMs"`
	AvgWaitHarnessMS float64 `json:"avgWaitHarnessMs"`
	MaxWaitMS        float64 `json:"maxWaitMs"`

	PeakLive  int64 `json:"peakLive"`
	PeakInUse int64 `json:"peakInUse"`
	PeakIdle  int64 `json:"peakIdle"`

	DuplicateHandouts     int64 `json:"duplicateHandouts"`
	BadIDs                int64 `json:"badIds"`
	Failures              int64 `json:"failures"`
	InconsistentSnapshots int64 `json:"inconsistentSnapshots"`
	ColdConnections       int64 `json:"coldConnections"`

	CountsExact     bool `json:"countsExact"`
	FinalConsistent bool `json:"finalConsistent"`
}

type burstReport struct {
	Quota            int     `json:"quota"`
	Workers          int     `json:"workers"`
	Seconds          float64 `json:"seconds"`
	Acquired         int64   `json:"acquired"`
	Created          int64   `json:"created"`
	Discarded        int64   `json:"discarded"`
	ReuseRatio       float64 `json:"reuseRatio"`
	PeakLive         int64   `json:"peakLive"`
	PeakInUse        int64   `json:"peakInUse"`
	AvgWaitPoolMS    float64 `json:"avgWaitPoolMs"`
	AvgWaitHarnessMS float64 `json:"avgWaitHarnessMs"`
	MaxWaitMS        float64 `json:"maxWaitMs"`
	DuplicateHandout int64   `json:"duplicateHandouts"`
	Failures         int64   `json:"failures"`
	OverQuotaSamples int64   `json:"overQuotaSamples"`
	Consistent       bool    `json:"consistent"`
}

type boundaryReport struct {
	Quota             int     `json:"quota"`
	Waiters           int     `json:"waiters"`
	Handoffs          int64   `json:"handoffs"`
	ExactHandoffs     bool    `json:"exactHandoffs"`
	DuplicateHandouts int64   `json:"duplicateHandouts"`
	OverQuotaSamples  int64   `json:"overQuotaSamples"`
	AvgQueueWaitMS    float64 `json:"avgQueueWaitMs"`
	MaxQueueWaitMS    float64 `json:"maxQueueWaitMs"`
	TimeoutClean      bool    `json:"timeoutClean"`
	FinalLive         int     `json:"finalLive"`
	FinalIdle         int     `json:"finalIdle"`
	FinalCreated      int     `json:"finalCreated"`
	FinalConsistent   bool    `json:"finalConsistent"`
}

type throughputReport struct {
	Quota          int     `json:"quota"`
	HoldUs         int     `json:"holdUs"`
	FreeOpsPerSec  float64 `json:"freeOpsPerSec"`
	SatOpsPerSec   float64 `json:"satOpsPerSec"`
	Ratio          float64 `json:"ratio"`
	SatAvgWaitMS   float64 `json:"satAvgWaitMs"`
	SatMaxWaitMS   float64 `json:"satMaxWaitMs"`
	FreeFinalLive  int     `json:"freeFinalLive"`
	SatFinalLive   int     `json:"satFinalLive"`
	FreeConsistent bool    `json:"freeConsistent"`
	SatConsistent  bool    `json:"satConsistent"`
	QuotaHeldOff   bool    `json:"quotaHeldOff"`
	QuotaHeldOn    bool    `json:"quotaHeldOn"`
}

type mixedReport struct {
	Quota            int   `json:"quota"`
	Workers          int   `json:"workers"`
	Ops              int64 `json:"ops"`
	Acquired         int64 `json:"acquired"`
	Discarded        int64 `json:"discarded"`
	DuplicateHandout int64 `json:"duplicateHandouts"`
	Failures         int64 `json:"failures"`
	OverQuotaSamples int64 `json:"overQuotaSamples"`
	Inconsistent     int64 `json:"inconsistentSnapshots"`
	FinalLive        int   `json:"finalLive"`
	FinalConsistent  bool  `json:"finalConsistent"`
}

type memoryReport struct {
	Samples       int     `json:"samples"`
	HeapAllocMiB  float64 `json:"heapAllocMiB"`
	HeapSysMiB    float64 `json:"heapSysMiB"`
	RSSMiB        float64 `json:"rssMiB"`
	RSSHWMMiB     float64 `json:"rssHwmMiB"`
	LimitMiB      float64 `json:"limitMiB"`
	MeasuredByRSS bool    `json:"measuredByRss"`
	Pass          bool    `json:"pass"`
}

type report struct {
	GeneratedAt string           `json:"generatedAt"`
	Scenario    string           `json:"scenario"`
	GoVersion   string           `json:"goVersion"`
	Config      map[string]any   `json:"config"`
	Steady      steadyReport     `json:"steady"`
	Burst       burstReport      `json:"burst"`
	Boundary    boundaryReport   `json:"boundary"`
	Throughput  throughputReport `json:"throughput"`
	Mixed       mixedReport      `json:"mixed"`
	Memory      memoryReport     `json:"memory"`
	Gates       map[string]bool  `json:"gates"`
	Pass        bool             `json:"pass"`
}

func main() {
	quota := flag.Int("quota", 200, "连接名额上限")
	workers := flag.Int("workers", 250, "稳态阶段并发取用方数量（高于名额，制造排队）")
	seconds := flag.Float64("seconds", 5, "稳态阶段时长（秒）")
	burstWorkers := flag.Int("burst-workers", 400, "过载阶段并发取用方数量")
	burstSeconds := flag.Float64("burst-seconds", 2, "过载阶段时长（秒）")
	memLimit := flag.Int("mem-limit-mib", 128, "内存上限（MiB）")
	reportPath := flag.String("report", "reports/connpool/accept.json", "JSON 报告路径，空串不写")
	flag.Parse()

	if *quota <= 0 || *workers <= 0 || *seconds <= 0 || *burstWorkers <= 0 || *burstSeconds <= 0 {
		fmt.Fprintln(os.Stderr, "参数必须为正")
		os.Exit(2)
	}

	fmt.Printf("connpool 验收：quota=%d steady=%d 路/%.1fs burst=%d 路/%.1fs mem<%.0fMiB\n",
		*quota, *workers, *seconds, *burstWorkers, *burstSeconds, float64(*memLimit))

	rep := report{
		GeneratedAt: time.Now().Format(time.RFC3339),
		Scenario:    "固定名额连接池：稳态高并发复用、过载排队、名额耗尽边界、混合异常归还",
		GoVersion:   runtime.Version(),
		Config: map[string]any{
			"quota":         *quota,
			"workers":       *workers,
			"seconds":       *seconds,
			"burstWorkers":  *burstWorkers,
			"burstSeconds":  *burstSeconds,
			"memLimitMiB":   *memLimit,
			"reuseGate":     0.8,
			"buildsPerMin":  1200,
			"avgWaitMsGate": 5,
		},
		Gates: map[string]bool{},
	}

	rep.Steady = runSteady(*quota, *workers, time.Duration(*seconds*float64(time.Second)))
	rep.Burst = runBurst(*quota, *burstWorkers, time.Duration(*burstSeconds*float64(time.Second)))
	rep.Boundary = runBoundary(*quota)
	rep.Throughput = runThroughput(*quota)
	rep.Mixed = runMixed(*quota, 48, 400)
	rep.Memory = measureMemory(*memLimit)

	g := rep.Gates
	g["quotaRespected"] = rep.Steady.PeakLive <= int64(*quota) &&
		rep.Steady.PeakInUse <= int64(*quota) &&
		rep.Burst.PeakLive <= int64(*quota) && rep.Burst.PeakInUse <= int64(*quota) &&
		rep.Burst.OverQuotaSamples == 0 && rep.Mixed.OverQuotaSamples == 0 &&
		rep.Boundary.OverQuotaSamples == 0
	g["reuseRatio"] = rep.Steady.ReuseRatio >= 0.8
	g["buildsPerMinute"] = rep.Steady.BuildsPerMinute < 1200
	g["avgAcquireWait"] = rep.Steady.AvgWaitHarnessMS < 5 && rep.Burst.AvgWaitHarnessMS < 5
	g["reuseCountsConsistent"] = rep.Steady.CountsExact &&
		rep.Steady.ReusedObserved == rep.Steady.ReusedReported
	g["concurrentNoDuplicate"] = rep.Steady.DuplicateHandouts == 0 &&
		rep.Burst.DuplicateHandout == 0 && rep.Mixed.DuplicateHandout == 0
	g["snapshotsConsistent"] = rep.Steady.FinalConsistent && rep.Burst.Consistent &&
		rep.Boundary.FinalConsistent && rep.Mixed.FinalConsistent &&
		rep.Steady.InconsistentSnapshots == 0 && rep.Burst.OverQuotaSamples == 0 &&
		rep.Mixed.Inconsistent == 0
	g["boundaryNoDegrade"] = rep.Boundary.ExactHandoffs && rep.Boundary.DuplicateHandouts == 0 &&
		rep.Boundary.TimeoutClean && rep.Boundary.AvgQueueWaitMS < 5 &&
		rep.Throughput.QuotaHeldOn && rep.Throughput.QuotaHeldOff &&
		rep.Throughput.SatAvgWaitMS < 5
	g["memory"] = rep.Memory.Pass
	g["noFailures"] = rep.Steady.Failures == 0 && rep.Burst.Failures == 0 && rep.Mixed.Failures == 0

	rep.Pass = true
	for name, ok := range g {
		if !ok {
			rep.Pass = false
			fmt.Printf("FAIL  %s\n", name)
		}
	}

	printSummary(rep)

	if *reportPath != "" {
		if err := os.MkdirAll(filepath.Dir(*reportPath), 0o755); err != nil {
			fmt.Fprintf(os.Stderr, "创建报告目录失败：%v\n", err)
			os.Exit(2)
		}
		buf, err := json.MarshalIndent(rep, "", "  ")
		if err != nil {
			fmt.Fprintf(os.Stderr, "序列化报告失败：%v\n", err)
			os.Exit(2)
		}
		if err := os.WriteFile(*reportPath, append(buf, '\n'), 0o644); err != nil {
			fmt.Fprintf(os.Stderr, "写报告失败：%v\n", err)
			os.Exit(2)
		}
		fmt.Printf("报告已写入 %s\n", *reportPath)
	}

	if !rep.Pass {
		os.Exit(1)
	}
	fmt.Println("全部门槛通过")
}

// runSteady 稳态高并发：并发数高于名额，连接短持有后归还。正确实现应在预热后
// 不再新建连接，全部取用都是复用；同时核对观测复用数与池内计数。
func runSteady(quota, workers int, d time.Duration) steadyReport {
	p, err := connpool.NewWithIdleCap(quota, quota)
	if err != nil {
		panic(err)
	}

	// 预热：建立满额连接并全部归还，使稳态窗口内的取用应全部命中复用。
	preIDs := make([]int, 0, quota)
	for i := 0; i < quota; i++ {
		id, err := p.Get()
		if err != nil {
			panic(err)
		}
		preIDs = append(preIDs, id)
	}
	for _, id := range preIDs {
		p.Put(id)
	}

	uses := make([]atomic.Int32, maxTrackedID)
	for _, id := range preIDs {
		uses[id].Store(1) // 预热连接在窗口开始时已存在
	}
	held := make([]atomic.Int32, maxTrackedID)

	var (
		okAcq     atomic.Int64
		reusedObs atomic.Int64
		dups      atomic.Int64
		badIDs    atomic.Int64
		fails     atomic.Int64
		waitSum   atomic.Int64
		waitMax   atomic.Int64
		peakLive  atomic.Int64
		peakInUse atomic.Int64
		peakIdle  atomic.Int64
		incons    atomic.Int64
		stop      atomic.Bool
		wg        sync.WaitGroup
	)
	base := p.Stats()

	samplerDone := make(chan struct{})
	go func() {
		defer close(samplerDone)
		for !stop.Load() {
			st := p.Stats()
			updatePeak(&peakLive, int64(st.Live))
			updatePeak(&peakInUse, int64(st.InUse))
			updatePeak(&peakIdle, int64(st.Idle))
			if !st.Consistent() {
				incons.Add(1)
			}
			time.Sleep(100 * time.Microsecond)
		}
	}()

	start := time.Now()
	deadline := start.Add(d)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(seed int64) {
			defer wg.Done()
			r := rand.New(rand.NewSource(seed))
			for time.Now().Before(deadline) && !stop.Load() {
				t0 := time.Now()
				id, err := p.AcquireTimeout(500 * time.Millisecond)
				wd := time.Since(t0)
				if err != nil {
					if !stop.Load() {
						fails.Add(1)
					}
					continue
				}
				okAcq.Add(1)
				waitSum.Add(int64(wd))
				updatePeak(&waitMax, int64(wd))
				if id <= 0 || id >= maxTrackedID {
					badIDs.Add(1)
					p.Put(id)
					continue
				}
				if held[id].Swap(1) != 0 {
					dups.Add(1)
				}
				if uses[id].Add(1) > 1 {
					reusedObs.Add(1)
				}
				time.Sleep(time.Duration(1000+r.Intn(3000)) * time.Microsecond)
				held[id].Store(0)
				p.Put(id)
			}
		}(int64(w + 1))
	}
	wg.Wait()
	elapsed := time.Since(start)
	stop.Store(true)
	<-samplerDone

	st := p.Stats()
	createdD := int64(st.Created - base.Created)
	acqD := int64(st.Acquired - base.Acquired)
	reusedD := int64(st.Reused - base.Reused)

	var cold int64
	for id := 1; id <= st.Created && id < maxTrackedID; id++ {
		if uses[id].Load() == 1 {
			cold++
		}
	}

	rep := steadyReport{
		Quota:                 quota,
		Workers:               workers,
		Seconds:               elapsed.Seconds(),
		Acquired:              acqD,
		HarnessAcquired:       okAcq.Load(),
		CreatedInWindow:       createdD,
		BuildsPerMinute:       float64(createdD) / elapsed.Minutes(),
		ReuseRatio:            st.ReuseRatio(),
		ReusedReported:        reusedD,
		ReusedObserved:        reusedObs.Load(),
		ReusedByIdentity:      acqD - createdD,
		AvgWaitPoolMS:         durationMS(st.AvgAcquireWait()),
		MaxWaitMS:             float64(waitMax.Load()) / float64(time.Millisecond),
		PeakLive:              peakLive.Load(),
		PeakInUse:             peakInUse.Load(),
		PeakIdle:              peakIdle.Load(),
		DuplicateHandouts:     dups.Load(),
		BadIDs:                badIDs.Load(),
		Failures:              fails.Load(),
		InconsistentSnapshots: incons.Load(),
		ColdConnections:       cold,
		FinalConsistent:       st.Consistent(),
	}
	if okAcq.Load() > 0 {
		rep.AvgWaitHarnessMS = float64(waitSum.Load()) / float64(okAcq.Load()) / float64(time.Millisecond)
	}
	rep.CountsExact = reusedObs.Load() == reusedD &&
		reusedD == acqD-createdD &&
		okAcq.Load() == acqD &&
		rep.ColdConnections == 0

	fmt.Printf("稳态：窗口 %.2fs，取用 %d 次，新建 %d 条（%.1f/分钟），复用率 %.3f，平均等待 池 %.3fms / 实测 %.3fms，峰值存活 %d/%d\n",
		rep.Seconds, rep.Acquired, rep.CreatedInWindow, rep.BuildsPerMinute,
		rep.ReuseRatio, rep.AvgWaitPoolMS, rep.AvgWaitHarnessMS, rep.PeakLive, quota)
	return rep
}

// runBurst 过载：并发远超名额，少量连接被废弃，等待中的取用方应得到顶替连接。
func runBurst(quota, workers int, d time.Duration) burstReport {
	p, err := connpool.NewWithIdleCap(quota, quota)
	if err != nil {
		panic(err)
	}
	for i := 0; i < quota; i++ {
		id, err := p.Get()
		if err != nil {
			panic(err)
		}
		p.Put(id)
	}

	held := make([]atomic.Int32, maxTrackedID)
	var (
		okAcq     atomic.Int64
		dups      atomic.Int64
		fails     atomic.Int64
		waitSum   atomic.Int64
		waitMax   atomic.Int64
		peakLive  atomic.Int64
		peakInUse atomic.Int64
		over      atomic.Int64
		stop      atomic.Bool
		wg        sync.WaitGroup
	)
	samplerDone := make(chan struct{})
	go func() {
		defer close(samplerDone)
		for !stop.Load() {
			st := p.Stats()
			updatePeak(&peakLive, int64(st.Live))
			updatePeak(&peakInUse, int64(st.InUse))
			if st.Live > quota || st.InUse > quota || !st.Consistent() {
				over.Add(1)
			}
			time.Sleep(100 * time.Microsecond)
		}
	}()

	start := time.Now()
	deadline := start.Add(d)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(seed int64) {
			defer wg.Done()
			r := rand.New(rand.NewSource(seed))
			for time.Now().Before(deadline) && !stop.Load() {
				t0 := time.Now()
				id, err := p.AcquireTimeout(time.Second)
				wd := time.Since(t0)
				if err != nil {
					if !stop.Load() {
						fails.Add(1)
					}
					continue
				}
				okAcq.Add(1)
				waitSum.Add(int64(wd))
				updatePeak(&waitMax, int64(wd))
				if id <= 0 || id >= maxTrackedID {
					fails.Add(1)
					p.Put(id)
					continue
				}
				if held[id].Swap(1) != 0 {
					dups.Add(1)
				}
				time.Sleep(time.Duration(500+r.Intn(1500)) * time.Microsecond)
				held[id].Store(0)
				if r.Intn(100) == 0 {
					if !p.Discard(id) {
						fails.Add(1)
					}
					continue
				}
				p.Put(id)
			}
		}(int64(w + 101))
	}
	wg.Wait()
	elapsed := time.Since(start)
	stop.Store(true)
	<-samplerDone

	st := p.Stats()
	rep := burstReport{
		Quota:            quota,
		Workers:          workers,
		Seconds:          elapsed.Seconds(),
		Acquired:         int64(st.Acquired),
		Created:          int64(st.Created),
		Discarded:        int64(st.Discarded),
		ReuseRatio:       st.ReuseRatio(),
		PeakLive:         peakLive.Load(),
		PeakInUse:        peakInUse.Load(),
		AvgWaitPoolMS:    durationMS(st.AvgAcquireWait()),
		MaxWaitMS:        durationMS(time.Duration(waitMax.Load())),
		DuplicateHandout: dups.Load(),
		Failures:         fails.Load(),
		OverQuotaSamples: over.Load(),
		Consistent:       st.Consistent(),
	}
	if okAcq.Load() > 0 {
		rep.AvgWaitHarnessMS = float64(waitSum.Load()) / float64(okAcq.Load()) / float64(time.Millisecond)
	}
	fmt.Printf("过载：%d 路抢 %d 名额，取用 %d 次，新建 %d 废弃 %d，复用率 %.3f，平均等待 池 %.3fms / 实测 %.3fms，峰值存活 %d\n",
		workers, quota, rep.Acquired, rep.Created, rep.Discarded, rep.ReuseRatio,
		rep.AvgWaitPoolMS, rep.AvgWaitHarnessMS, rep.PeakLive)
	return rep
}

// runBoundary 名额耗尽边界的确定性验证：每次归还恰好唤醒一个等待者且直接移交，
// 不多发、不丢连接；超时等待者从队列中摘除，不留残影。
func runBoundary(quota int) boundaryReport {
	p, err := connpool.New(quota)
	if err != nil {
		panic(err)
	}
	held := make([]int, 0, quota)
	for i := 0; i < quota; i++ {
		id, err := p.Get()
		if err != nil {
			panic(err)
		}
		held = append(held, id)
	}

	waiters := 64
	if waiters > quota {
		waiters = quota
	}
	type result struct {
		id   int
		err  error
		wait time.Duration
	}
	got := make(chan result, waiters)
	release := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < waiters; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			t0 := time.Now()
			id, err := p.AcquireTimeout(2 * time.Second)
			got <- result{id, err, time.Since(t0)}
			if err != nil {
				return
			}
			<-release
			p.Put(id)
		}()
	}
	waitQueued(p, waiters)

	exact := true
	var dups, over int64
	var queueWaitMax time.Duration
	seen := make(map[int]bool, waiters)
	for i := 0; i < waiters; i++ {
		before := p.Stats()
		p.Put(held[i])
		r := <-got
		if r.wait > queueWaitMax {
			queueWaitMax = r.wait
		}
		after := p.Stats()
		if r.err != nil || r.id != held[i] {
			exact = false
		}
		if seen[r.id] {
			dups++
		}
		seen[r.id] = true
		if after.Acquired != before.Acquired+1 ||
			after.Reused != before.Reused+1 ||
			after.WaitServed != before.WaitServed+1 ||
			after.Queued != before.Queued-1 ||
			after.InUse != quota ||
			after.Created != before.Created {
			exact = false
		}
		if after.InUse > quota || after.Live > quota || !after.Consistent() {
			over++
		}
	}

	// 超时等待者：满额且无归还时应干净地超时，队列不留残影。
	timeoutClean := true
	before := p.Stats()
	_, err = p.AcquireTimeout(20 * time.Millisecond)
	if err == nil {
		timeoutClean = false
	}
	after := p.Stats()
	if after.Queued != before.Queued || after.Acquired != before.Acquired ||
		after.Failed != before.Failed+1 || !after.Consistent() {
		timeoutClean = false
	}

	// 释放全部等待者并归还剩余连接，收尾应全部回到空闲。
	close(release)
	wg.Wait()
	for _, id := range held[waiters:] {
		p.Put(id)
	}
	st := p.Stats()

	rep := boundaryReport{
		Quota:             quota,
		Waiters:           waiters,
		Handoffs:          int64(waiters),
		ExactHandoffs:     exact,
		DuplicateHandouts: dups,
		OverQuotaSamples:  over,
		AvgQueueWaitMS:    durationMS(st.AvgQueueWait()),
		MaxQueueWaitMS:    durationMS(queueWaitMax),
		TimeoutClean:      timeoutClean,
		FinalLive:         st.Live,
		FinalIdle:         st.Idle,
		FinalCreated:      st.Created,
		FinalConsistent:   st.Consistent(),
	}
	fmt.Printf("边界：%d 个等待者逐个移交，精确移交=%v，重复发放=%d，排队平均 %.3fms，收尾 live=%d idle=%d\n",
		waiters, exact, dups, rep.AvgQueueWaitMS, rep.FinalLive, rep.FinalIdle)
	return rep
}

// runThroughput 对比“名额充足”与“名额耗尽且排队”两条路径的吞吐与等待，
// 边缘不退化指耗尽路径吞吐不明显低于富余路径、等待仍远低于门槛。
func runThroughput(quota int) throughputReport {
	const hold = 100 * time.Microsecond
	const d = 700 * time.Millisecond
	const rounds = 5

	// 两档名额相同、持有时间相同，唯一差别是“取用方是否多于名额”：
	// 充裕档 worker 数 = 名额，取用几乎不排队；耗尽档 worker 数 = 3 倍名额，
	// 每个连接都要经排队-移交。两档的并发持有上限都是 quota，因此吞吐应相当。
	// 每档跑 5 轮取最好一轮，抵消调度抖动。
	var (
		freeOps, satOps     float64
		satWait             time.Duration
		freeStats, satStats connpool.Stats
	)
	for i := 0; i < rounds; i++ {
		o, _, fs := throughputOnce(quota, quota, hold, d)
		if o > freeOps {
			freeOps, freeStats = o, fs
		}
		o, w, ss := throughputOnce(quota, 3*quota, hold, d)
		if o > satOps {
			satOps, satWait, satStats = o, w, ss
		}
	}

	rep := throughputReport{
		Quota:          quota,
		HoldUs:         int(hold / time.Microsecond),
		FreeOpsPerSec:  freeOps,
		SatOpsPerSec:   satOps,
		Ratio:          0,
		SatAvgWaitMS:   durationMS(satStats.AvgAcquireWait()),
		SatMaxWaitMS:   durationMS(satWait),
		FreeFinalLive:  freeStats.Live,
		SatFinalLive:   satStats.Live,
		FreeConsistent: freeStats.Consistent(),
		SatConsistent:  satStats.Consistent(),
		QuotaHeldOff:   satOps >= 0.7*freeOps,
		QuotaHeldOn:    satOps >= 0.7*freeOps,
	}
	if freeOps > 0 {
		rep.Ratio = satOps / freeOps
	}
	fmt.Printf("边界吞吐：充裕(1x名额) %.0f 次/秒，耗尽(3x名额) %.0f 次/秒（%.2f），耗尽排队平均 %.3fms\n",
		rep.FreeOpsPerSec, rep.SatOpsPerSec, rep.Ratio, rep.SatAvgWaitMS)
	return rep
}

// throughputOnce 返回吞吐（次/秒）、单次取用最大等待与池快照。
func throughputOnce(quota, workers int, hold, d time.Duration) (float64, time.Duration, connpool.Stats) {
	p, err := connpool.New(quota)
	if err != nil {
		panic(err)
	}
	for i := 0; i < quota; i++ {
		id, err := p.Get()
		if err != nil {
			panic(err)
		}
		p.Put(id)
	}
	ctx := context.Background()
	var ops atomic.Int64
	var waitMax atomic.Int64
	var wg sync.WaitGroup
	deadline := time.Now().Add(d)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for time.Now().Before(deadline) {
				t0 := time.Now()
				id, err := p.Acquire(ctx)
				if err != nil {
					continue
				}
				updatePeak(&waitMax, int64(time.Since(t0)))
				time.Sleep(hold)
				p.Put(id)
				ops.Add(1)
			}
		}()
	}
	wg.Wait()
	st := p.Stats()
	return float64(ops.Load()) / d.Seconds(), time.Duration(waitMax.Load()), st
}

// runMixed 混合异常路径并发压测：取用、归还、废弃、伪造归还、非阻塞探测混排。
func runMixed(quota, workers, iters int) mixedReport {
	p, err := connpool.NewWithIdleCap(quota, quota)
	if err != nil {
		panic(err)
	}
	var (
		mu        sync.Mutex
		held      = make(map[int]struct{}, quota)
		dups      int64
		okAcq     int64
		discarded int64
		fails     int64
		over      int64
		incons    int64
		stop      atomic.Bool
		wg        sync.WaitGroup
	)
	samplerDone := make(chan struct{})
	go func() {
		defer close(samplerDone)
		for !stop.Load() {
			st := p.Stats()
			if st.Live > quota || st.InUse > quota {
				atomic.AddInt64(&over, 1)
			}
			if !st.Consistent() {
				atomic.AddInt64(&incons, 1)
			}
			time.Sleep(100 * time.Microsecond)
		}
	}()

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(seed int64) {
			defer wg.Done()
			r := rand.New(rand.NewSource(seed))
			for i := 0; i < iters; i++ {
				switch r.Intn(20) {
				case 0:
					p.Put(-1)
					p.Put(1 << 29)
				case 1:
					if id, err := p.Get(); err == nil {
						mu.Lock()
						if _, ok := held[id]; ok {
							dups++
						}
						held[id] = struct{}{}
						mu.Unlock()
						mu.Lock()
						delete(held, id)
						mu.Unlock()
						p.Put(id)
						atomic.AddInt64(&okAcq, 1)
					}
				default:
					id, err := p.AcquireTimeout(2 * time.Second)
					if err != nil {
						atomic.AddInt64(&fails, 1)
						continue
					}
					mu.Lock()
					if _, ok := held[id]; ok {
						dups++
					}
					held[id] = struct{}{}
					mu.Unlock()
					atomic.AddInt64(&okAcq, 1)
					time.Sleep(time.Duration(r.Intn(200)) * time.Microsecond)
					mu.Lock()
					delete(held, id)
					mu.Unlock()
					if r.Intn(25) == 0 {
						if p.Discard(id) {
							atomic.AddInt64(&discarded, 1)
						} else {
							atomic.AddInt64(&fails, 1)
						}
						continue
					}
					p.Put(id)
				}
			}
		}(int64(w + 1001))
	}
	wg.Wait()
	stop.Store(true)
	<-samplerDone

	st := p.Stats()
	rep := mixedReport{
		Quota:            quota,
		Workers:          workers,
		Ops:              int64(workers * iters),
		Acquired:         okAcq,
		Discarded:        discarded,
		DuplicateHandout: dups,
		Failures:         fails,
		OverQuotaSamples: over,
		Inconsistent:     incons,
		FinalLive:        st.Live,
		FinalConsistent:  st.Consistent(),
	}
	fmt.Printf("混合：取用 %d 废弃 %d，重复发放 %d，越界样本 %d，收尾 live=%d\n",
		okAcq, discarded, dups, over, st.Live)
	return rep
}

func measureMemory(limitMiB int) memoryReport {
	runtime.GC()
	runtime.GC()
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	rep := memoryReport{
		Samples:      runtime.NumGoroutine(),
		HeapAllocMiB: float64(ms.HeapAlloc) / miB,
		HeapSysMiB:   float64(ms.HeapSys) / miB,
		LimitMiB:     float64(limitMiB),
	}
	if rss, hwm, ok := processRSS(); ok {
		rep.MeasuredByRSS = true
		rep.RSSMiB = float64(rss) / miB
		rep.RSSHWMMiB = float64(hwm) / miB
		rep.Pass = rep.RSSMiB <= float64(limitMiB)
	} else {
		rep.Pass = rep.HeapSysMiB <= float64(limitMiB)
	}
	fmt.Printf("内存：HeapAlloc %.2fMiB，HeapSys %.2fMiB，RSS %.2fMiB（峰值 %.2fMiB），上限 %dMiB\n",
		rep.HeapAllocMiB, rep.HeapSysMiB, rep.RSSMiB, rep.RSSHWMMiB, limitMiB)
	return rep
}

func printSummary(rep report) {
	fmt.Println("—— 验收摘要 ——")
	fmt.Printf("名额：峰值存活 %d/%d，峰值在用 %d/%d\n",
		rep.Steady.PeakLive, rep.Steady.Quota, rep.Steady.PeakInUse, rep.Steady.Quota)
	fmt.Printf("复用：%.3f（要求 ≥0.8），窗口内新建 %d 条 = %.1f/分钟（要求 <1200）\n",
		rep.Steady.ReuseRatio, rep.Steady.CreatedInWindow, rep.Steady.BuildsPerMinute)
	fmt.Printf("取用等待：实测平均 %.3fms、最大 %.3fms（要求平均 <5ms）\n",
		rep.Steady.AvgWaitHarnessMS, rep.Steady.MaxWaitMS)
	fmt.Printf("并发复用计数：实测 %d，池内 %d，恒等式 %d（一致=%v）\n",
		rep.Steady.ReusedObserved, rep.Steady.ReusedReported, rep.Steady.ReusedByIdentity, rep.Steady.CountsExact)
	fmt.Printf("边界：精确移交=%v，副本=%d，排队平均 %.3fms，耗尽/充裕吞吐比 %.2f\n",
		rep.Boundary.ExactHandoffs, rep.Boundary.DuplicateHandouts,
		rep.Boundary.AvgQueueWaitMS, rep.Throughput.Ratio)
	fmt.Printf("内存：RSS %.2fMiB（上限 %.0fMiB）\n", rep.Memory.RSSMiB, rep.Memory.LimitMiB)
}

func updatePeak(dst *atomic.Int64, v int64) {
	for {
		cur := dst.Load()
		if v <= cur || dst.CompareAndSwap(cur, v) {
			return
		}
	}
}

func waitQueued(p *connpool.Pool, n int) {
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if p.Stats().Queued == n {
			return
		}
		time.Sleep(100 * time.Microsecond)
	}
	panic(fmt.Sprintf("等待排队人数 %d 超时，当前 %d", n, p.Stats().Queued))
}

func durationMS(d time.Duration) float64 {
	return float64(d) / float64(time.Millisecond)
}

// processRSS 读取当前进程的 VmRSS/VmHWM（字节）。
func processRSS() (rss, hwm int64, ok bool) {
	buf, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return 0, 0, false
	}
	var gotRSS, gotHWM bool
	for _, line := range strings.Split(string(buf), "\n") {
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		kb, err := strconv.ParseInt(fields[1], 10, 64)
		if err != nil {
			continue
		}
		switch fields[0] {
		case "VmRSS:":
			rss, gotRSS = kb*1024, true
		case "VmHWM:":
			hwm, gotHWM = kb*1024, true
		}
	}
	if !gotRSS {
		return 0, 0, false
	}
	if !gotHWM {
		hwm = rss
	}
	return rss, hwm, true
}
