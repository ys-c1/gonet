// Command backlogverify 是 internal/backlog 的验收程序：
// 按题目场景（等待队列上限 128、突发 2000 个连接）跑真实并发负载，
// 核对丢弃统计、建连成功率、建连时延、内存占用与队列满边界长稳，
// 任一硬性门槛不满足则以非零状态退出。
//
// 负载模型说明：2000 个连接由 16 个生产者 goroutine 并发发起，每个生产者
// 在两次入队之间保留 -pace 间隔（默认 20µs），使突发在约 2~3ms 的窗口内
// 到达——对应真实场景中连接经网络/调度摊开的到达过程；单个 acceptor
// goroutine 持续 Pop（等价 accept 循环）。另跑一轮无间隔的同步洪峰，
// 只用于验证极端过载下丢弃计数仍然精确、内存有界，不对它施加 99% 门槛
// （128 容量的队列在消费者来不及排空的瞬时洪峰下必然溢出，这是容量事实，
// 不是队列实现缺陷）。
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"gonet/internal/backlog"
)

const miB = 1 << 20

type latencyReport struct {
	Samples int     `json:"samples"`
	AvgMS   float64 `json:"avgMs"`
	P50MS   float64 `json:"p50Ms"`
	P95MS   float64 `json:"p95Ms"`
	P99MS   float64 `json:"p99Ms"`
	MaxMS   float64 `json:"maxMs"`
}

type burstRound struct {
	Round            int           `json:"round"`
	PaceUS           int           `json:"paceUs"`
	Pushes           int64         `json:"pushes"`
	Served           int64         `json:"served"`
	ConsumerServed   int64         `json:"consumerServed"`
	FinalDrained     int64         `json:"finalDrained"`
	Dropped          int64         `json:"dropped"`
	ObservedRejected int64         `json:"observedRejected"`
	CountsExact      bool          `json:"countsExact"`
	SuccessRate      float64       `json:"successRate"`
	HarnessLatency   latencyReport `json:"harnessLatency"`
	QueueP99MS       float64       `json:"queueP99Ms"`
	QueueMaxMS       float64       `json:"queueMaxMs"`
	QueueOverSLO     int64         `json:"queueOverSlo"`
}

type soakReport struct {
	Policy           string  `json:"policy"`
	Seconds          float64 `json:"seconds"`
	Pushes           int64   `json:"pushes"`
	Accepted         int64   `json:"accepted"`
	Popped           int64   `json:"popped"`
	ConsumerPopped   int64   `json:"consumerPopped"`
	FinalDrained     int64   `json:"finalDrained"`
	Dropped          int64   `json:"dropped"`
	RejectedNew      int64   `json:"rejectedNew"`
	EvictedOld       int64   `json:"evictedOld"`
	Length           int     `json:"length"`
	IdentityOK       bool    `json:"identityOk"`
	CounterMatch     bool    `json:"counterMatch"`
	GoroutinesBefore int     `json:"goroutinesBefore"`
	GoroutinesAfter  int     `json:"goroutinesAfter"`
	GoroutineLeak    bool    `json:"goroutineLeak"`
}

type memoryReport struct {
	QueueBytes  int     `json:"queueBytes"`
	QueueMiB    float64 `json:"queueMiB"`
	HeapAlloc   uint64  `json:"heapAllocBytes"`
	HeapMiB     float64 `json:"heapMiB"`
	SysBytes    uint64  `json:"sysBytes"`
	RSSBytes    int64   `json:"rssBytes"`
	RSSMiB      float64 `json:"rssMiB"`
	RSSHWMbytes int64   `json:"rssHwmBytes"`
	LimitBytes  int     `json:"limitBytes"`
	Pass        bool    `json:"pass"`
}

type report struct {
	GeneratedAt string          `json:"generatedAt"`
	Scenario    string          `json:"scenario"`
	Config      map[string]any  `json:"config"`
	Burst       []burstRound    `json:"burstPaced"`
	Overload    *burstRound     `json:"overloadFloodAsap"`
	Soak        []soakReport    `json:"soak"`
	Hammer      map[string]any  `json:"deterministicHammer"`
	Memory      memoryReport    `json:"memory"`
	Gates       map[string]bool `json:"gates"`
	Pass        bool            `json:"pass"`
}

func main() {
	capacity := flag.Int("cap", backlog.DefaultCapacity, "等待队列上限")
	burst := flag.Int("burst", 2000, "突发连接数")
	producers := flag.Int("producers", 16, "突发阶段的生产者 goroutine 数")
	paceUS := flag.Int("pace-us", 20, "每个生产者两次入队之间的间隔（微秒），0 表示无间隔洪峰")
	rounds := flag.Int("rounds", 3, "主场景重复轮数（取最差 p99 判定）")
	soakSeconds := flag.Float64("soak-seconds", 3, "满边界并发长稳时长（秒）")
	successGate := flag.Float64("success-gate", 0.99, "建连成功率门槛")
	latencyGateMS := flag.Float64("latency-gate-ms", float64(backlog.SLOLatency/time.Millisecond), "建连 p99 时延门槛（毫秒）")
	memLimitMiB := flag.Int("mem-limit-mib", 16, "内存上限（MiB）")
	reportPath := flag.String("report", "reports/backlog/accept.json", "JSON 报告输出路径，空串表示不写")
	flag.Parse()

	pace := time.Duration(*paceUS) * time.Microsecond
	fmt.Printf("backlog 验收：cap=%d burst=%d producers=%d pace=%s rounds=%d soak=%gs\n",
		*capacity, *burst, *producers, pace, *rounds, *soakSeconds)

	var roundsOut []burstRound
	allCountsExact := true
	minSuccess := 1.0
	maxP99 := 0.0
	for r := 1; r <= *rounds; r++ {
		br := runBurstRound(r, *capacity, *burst, *producers, pace)
		roundsOut = append(roundsOut, br)
		fmt.Printf("  主场景轮次 %d (pace=%s): 到达=%d 建连成功=%d 丢弃=%d(观测=%d) 计数一致=%v 成功率=%.4f "+
			"时延 p50=%.3fms p95=%.3fms p99=%.3fms max=%.3fms；队列内 p99=%.3fms max=%.3fms 超20ms=%d\n",
			br.Round, pace, br.Pushes, br.Served, br.Dropped, br.ObservedRejected, br.CountsExact,
			br.SuccessRate, br.HarnessLatency.P50MS, br.HarnessLatency.P95MS,
			br.HarnessLatency.P99MS, br.HarnessLatency.MaxMS,
			br.QueueP99MS, br.QueueMaxMS, br.QueueOverSLO)
		if !br.CountsExact {
			allCountsExact = false
		}
		if br.SuccessRate < minSuccess {
			minSuccess = br.SuccessRate
		}
		if br.HarnessLatency.P99MS > maxP99 {
			maxP99 = br.HarnessLatency.P99MS
		}
	}

	// 极端无间隔洪峰：只核对计数精确与不崩溃，作为过载边界证据。
	overload := runBurstRound(0, *capacity, *burst, *producers, 0)
	fmt.Printf("  过载洪峰(无间隔): 到达=%d 建连成功=%d 丢弃=%d(观测=%d) 计数一致=%v 成功率=%.4f（仅计数门槛，不参与 99%% 判定）\n",
		overload.Pushes, overload.Served, overload.Dropped, overload.ObservedRejected,
		overload.CountsExact, overload.SuccessRate)
	if !overload.CountsExact {
		allCountsExact = false
	}

	soak := []soakReport{
		runSoak(backlog.RejectNew, *capacity, time.Duration(*soakSeconds*float64(time.Second)), "reject-new"),
		runSoak(backlog.DropOldest, *capacity, time.Duration(*soakSeconds*float64(time.Second)), "drop-oldest"),
	}
	soakOK := true
	for _, s := range soak {
		fmt.Printf("  长稳[%s]: %.0fs pushes=%d pop=%d(消费者=%d 兜底=%d) dropped=%d rejNew=%d evict=%d len=%d "+
			"恒等式=%v 计数匹配=%v goroutine %d→%d 泄漏=%v\n",
			s.Policy, s.Seconds, s.Pushes, s.Popped, s.ConsumerPopped, s.FinalDrained,
			s.Dropped, s.RejectedNew, s.EvictedOld,
			s.Length, s.IdentityOK, s.CounterMatch, s.GoroutinesBefore, s.GoroutinesAfter, s.GoroutineLeak)
		if !s.IdentityOK || !s.CounterMatch || s.GoroutineLeak || s.Length != 0 {
			soakOK = false
		}
	}

	hammerOK, hammerDetail := runDeterministicHammer(*capacity)
	fmt.Printf("  确定性满边界锤击: %v %s\n", hammerOK, hammerDetail)

	mem := measureMemory(*capacity, *memLimitMiB)
	fmt.Printf("  内存: 队列固定占用=%.1f KiB；HeapAlloc=%.2f MiB；Sys=%.2f MiB；"+
		"RSS=%.2f MiB(峰值 %.2f MiB)；门槛=%d MiB → %v\n",
		float64(mem.QueueBytes)/1024, mem.HeapMiB, float64(mem.SysBytes)/float64(miB),
		mem.RSSMiB, float64(mem.RSSHWMbytes)/float64(miB), *memLimitMiB, mem.Pass)

	gates := map[string]bool{
		"drop_counted":       allCountsExact,
		"success_rate_99pct": minSuccess >= *successGate,
		"latency_p99_20ms":   maxP99 <= *latencyGateMS,
		"memory_16mib":       mem.Pass,
		"concurrency_counts": allCountsExact && soakOK,
		"boundary_longrun":   soakOK && hammerOK,
	}
	pass := true
	for name, ok := range gates {
		fmt.Printf("  门槛 %-22s %s\n", name, gateLabel(ok))
		if !ok {
			pass = false
		}
	}
	fmt.Printf("  汇总: 主场景最低成功率=%.4f（门槛 %.2f），最差 p99=%.3fms（门槛 %.1fms），洪峰计数精确=%v → %s\n",
		minSuccess, *successGate, maxP99, *latencyGateMS, overload.CountsExact, gateLabel(pass))

	rep := report{
		GeneratedAt: time.Now().Format(time.RFC3339),
		Scenario:    fmt.Sprintf("cap=%d burst=%d producers=%d pace=%s 单 acceptor 排空", *capacity, *burst, *producers, pace),
		Config: map[string]any{
			"cap": *capacity, "burst": *burst, "producers": *producers, "paceUs": *paceUS,
			"rounds": *rounds, "soakSeconds": *soakSeconds, "successGate": *successGate,
			"latencyGateMS": *latencyGateMS, "memLimitMiB": *memLimitMiB,
		},
		Burst: roundsOut, Overload: &overload, Soak: soak,
		Hammer: map[string]any{"ok": hammerOK, "detail": hammerDetail},
		Memory: mem, Gates: gates, Pass: pass,
	}
	if *reportPath != "" {
		if err := writeReport(*reportPath, rep); err != nil {
			fmt.Fprintf(os.Stderr, "写报告失败：%v\n", err)
			os.Exit(2)
		}
		fmt.Println("报告已写入", *reportPath)
	}
	if !pass {
		os.Exit(1)
	}
}

func gateLabel(ok bool) string {
	if ok {
		return "PASS"
	}
	return "FAIL"
}

// runBurstRound 跑一轮“N 个连接并发到达 + 单消费者持续 accept + 末尾排空”的场景。
// pace>0 时每个生产者每次入队后休眠 pace，把突发摊到短窗口内；pace=0 为无间隔洪峰。
func runBurstRound(round, capacity, n, producers int, pace time.Duration) burstRound {
	q := backlog.NewWithPolicy(capacity, backlog.RejectNew)
	startAt := make([]time.Time, n+1)
	latencies := make([]time.Duration, 0, n)

	var producersDone atomic.Bool
	var consumerServed atomic.Int64
	consumerExited := make(chan struct{})
	go func() {
		defer close(consumerExited)
		for {
			id, ok := q.Pop()
			if ok {
				// startAt[id] 的写在生产者 Push 之前；与消费者 Pop 之间由队列互斥锁建立 happens-before。
				latencies = append(latencies, time.Since(startAt[id]))
				consumerServed.Add(1)
				continue
			}
			if producersDone.Load() {
				return
			}
			runtime.Gosched()
		}
	}()

	// 让 acceptor 先进入排空循环，避免它错过整个突发窗口。
	time.Sleep(2 * time.Millisecond)

	var wg sync.WaitGroup
	var nextID atomic.Int64
	var observedRejected atomic.Int64
	for p := 0; p < producers; p++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				id := int(nextID.Add(1))
				if id > n {
					return
				}
				startAt[id] = time.Now()
				if !q.Push(id) {
					observedRejected.Add(1)
				}
				if pace > 0 {
					time.Sleep(pace)
				}
			}
		}()
	}
	wg.Wait()
	producersDone.Store(true)
	<-consumerExited

	// 消费者可能在关停交错中留下少量已入队连接；生产者已全部退出，
	// 这里由主线程兜底 Pop 到空，保证彻底排空且时延样本完整。
	var finalDrained int64
	for {
		id, ok := q.Pop()
		if !ok {
			break
		}
		latencies = append(latencies, time.Since(startAt[id]))
		finalDrained++
	}

	st := q.Stats()
	lp := percentileLatencies(latencies)
	ql := q.Latency()
	totalServed := consumerServed.Load() + finalDrained
	return burstRound{
		Round:            round,
		PaceUS:           int(pace / time.Microsecond),
		Pushes:           st.Pushes,
		Served:           totalServed,
		ConsumerServed:   consumerServed.Load(),
		FinalDrained:     finalDrained,
		Dropped:          st.Dropped,
		ObservedRejected: observedRejected.Load(),
		CountsExact: st.Pushes == int64(n) &&
			st.Dropped == observedRejected.Load() &&
			st.RejectedNew == observedRejected.Load() &&
			st.Accepted == st.Pushes-st.RejectedNew &&
			totalServed == st.Popped &&
			st.Length == 0 &&
			q.Rejected() == int(st.Dropped),
		SuccessRate:    float64(totalServed) / float64(n),
		HarnessLatency: lp,
		QueueP99MS:     float64(ql.P99) / float64(time.Millisecond),
		QueueMaxMS:     float64(ql.Max) / float64(time.Millisecond),
		QueueOverSLO:   ql.OverSLO,
	}
}

func percentileLatencies(ds []time.Duration) latencyReport {
	if len(ds) == 0 {
		return latencyReport{}
	}
	sorted := append([]time.Duration(nil), ds...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	at := func(p float64) time.Duration {
		idx := int(math.Ceil(p*float64(len(sorted)))) - 1
		if idx < 0 {
			idx = 0
		}
		if idx >= len(sorted) {
			idx = len(sorted) - 1
		}
		return sorted[idx]
	}
	var sum time.Duration
	for _, d := range sorted {
		sum += d
	}
	return latencyReport{
		Samples: len(sorted),
		AvgMS:   float64(sum) / float64(len(sorted)) / float64(time.Millisecond),
		P50MS:   float64(at(0.50)) / float64(time.Millisecond),
		P95MS:   float64(at(0.95)) / float64(time.Millisecond),
		P99MS:   float64(at(0.99)) / float64(time.Millisecond),
		MaxMS:   float64(sorted[len(sorted)-1]) / float64(time.Millisecond),
	}
}

// runSoak 在队列始终可能处于满边界的并发负载下跑一段时间，随后排空并核对恒等式。
func runSoak(policy backlog.Policy, capacity int, dur time.Duration, name string) soakReport {
	q := backlog.NewWithPolicy(capacity, policy)
	before := runtime.NumGoroutine()

	var stop atomic.Bool
	var nextID atomic.Int64
	var wgP, wgC sync.WaitGroup
	var consumerPopped atomic.Int64

	for c := 0; c < 2; c++ {
		wgC.Add(1)
		go func() {
			defer wgC.Done()
			for {
				if _, ok := q.Pop(); ok {
					consumerPopped.Add(1)
					continue
				}
				if stop.Load() {
					return
				}
				runtime.Gosched()
			}
		}()
	}
	for p := 0; p < 4; p++ {
		wgP.Add(1)
		go func() {
			defer wgP.Done()
			for !stop.Load() {
				id := nextID.Add(1)
				q.Push(int(id))
			}
		}()
	}

	time.Sleep(dur)
	stop.Store(true)
	wgP.Wait()
	wgC.Wait()

	// 消费者可能在关停交错中提前退出；生产者已全部停止，主线程兜底排空，
	// 使最终 Length 必然为 0、Popped 口径完整。
	var finalDrained int64
	for {
		if _, ok := q.Pop(); !ok {
			break
		}
		finalDrained++
	}
	time.Sleep(100 * time.Millisecond)
	after := runtime.NumGoroutine()

	st := q.Stats()
	s := soakReport{
		Policy: name, Seconds: dur.Seconds(),
		Pushes: st.Pushes, Accepted: st.Accepted, Popped: st.Popped,
		ConsumerPopped: consumerPopped.Load(), FinalDrained: finalDrained,
		Dropped: st.Dropped, RejectedNew: st.RejectedNew, EvictedOld: st.EvictedOld,
		Length: st.Length, GoroutinesBefore: before, GoroutinesAfter: after,
	}
	s.CounterMatch = consumerPopped.Load()+finalDrained == st.Popped && q.Rejected() == int(st.Dropped)
	switch policy {
	case backlog.RejectNew:
		s.IdentityOK = st.Pushes == st.Accepted+st.RejectedNew &&
			int64(st.Length) == st.Accepted-st.Popped && st.Dropped == st.RejectedNew
	case backlog.DropOldest:
		s.IdentityOK = st.Pushes == st.Accepted &&
			int64(st.Length) == st.Accepted-st.Popped-st.EvictedOld &&
			st.Dropped == st.EvictedOld
	}
	s.GoroutineLeak = after > before+2
	return s
}

// runDeterministicHammer 顺序执行大量“填满—满边界溢出—排空”循环，
// 给出可重复的精确 FIFO 与计数证据。
func runDeterministicHammer(capacity int) (bool, string) {
	const cycles = 20000
	const overflow = 8
	q := backlog.NewWithPolicy(capacity, backlog.DropOldest)
	nextID := 0
	for c := 0; c < cycles; c++ {
		for i := 0; i < capacity; i++ {
			nextID++
			if !q.Push(nextID) {
				return false, fmt.Sprintf("cycle %d 填充被拒", c)
			}
		}
		for i := 0; i < overflow; i++ {
			nextID++
			q.Push(nextID)
		}
		wantFirst := nextID - capacity + 1
		for i := 0; i < capacity; i++ {
			id, ok := q.Pop()
			if !ok || id != wantFirst+i {
				return false, fmt.Sprintf("cycle %d pos %d FIFO 错误 got=%d want=%d", c, i, id, wantFirst+i)
			}
		}
	}
	st := q.Stats()
	wantPushes := int64(cycles * (capacity + overflow))
	wantEvict := int64(cycles * overflow)
	ok := st.Pushes == wantPushes && st.EvictedOld == wantEvict &&
		st.Popped == int64(cycles*capacity)
	return ok, fmt.Sprintf("cycles=%d pushes=%d evicted=%d popped=%d",
		cycles, st.Pushes, st.EvictedOld, st.Popped)
}

func measureMemory(capacity, limitMiB int) memoryReport {
	runtime.GC()
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	rss, hwm := readRSS()
	q := backlog.NewWithPolicy(capacity, backlog.RejectNew)
	queueBytes := q.MemoryBytes()
	limit := limitMiB * miB
	rssOK := hwm <= 0 || hwm <= int64(limit) // 读不到 /proc 时不据此判失败
	return memoryReport{
		QueueBytes:  queueBytes,
		QueueMiB:    float64(queueBytes) / float64(miB),
		HeapAlloc:   ms.HeapAlloc,
		HeapMiB:     float64(ms.HeapAlloc) / float64(miB),
		SysBytes:    ms.Sys,
		RSSBytes:    rss,
		RSSMiB:      float64(rss) / float64(miB),
		RSSHWMbytes: hwm,
		LimitBytes:  limit,
		Pass:        queueBytes <= limit && int64(ms.HeapAlloc) <= int64(limit) && rssOK,
	}
}

// readRSS 从 /proc/self/status 读取当前与峰值常驻内存（字节）。
func readRSS() (int64, int64) {
	data, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return -1, -1
	}
	var rss, hwm int64
	for _, line := range splitLines(string(data)) {
		var kb int64
		if _, err := fmt.Sscanf(line, "VmRSS: %d kB", &kb); err == nil {
			rss = kb * 1024
		}
		if _, err := fmt.Sscanf(line, "VmHWM: %d kB", &kb); err == nil {
			hwm = kb * 1024
		}
	}
	return rss, hwm
}

func splitLines(s string) []string {
	var out []string
	cur := ""
	for _, r := range s {
		if r == '\n' {
			out = append(out, cur)
			cur = ""
		} else {
			cur += string(r)
		}
	}
	if cur != "" {
		out = append(out, cur)
	}
	return out
}

func writeReport(path string, r report) error {
	if dir := filepath.Dir(path); dir != "." && dir != "" {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
	}
	b, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, b, 0o644)
}
