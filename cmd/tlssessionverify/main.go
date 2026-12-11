// Command tlssessionverify 是 tlssession 模块的量化验收程序。
//
// 它把题面给出的故障现象与验收口径变成可重复的场景和硬门槛，结果写入
// -report 指定的 JSON（默认 reports/tlssession/accept.json），任一门槛
// 不满足则退出码非零：
//
//   - 票据上限 2：256 路并发各打 256 次，同一张票恰好放行 2 次，
//     worker 观测、Store 总账、票据 Uses 三路计数一致；
//   - 过期拒握手：120 张过期票 + 120 次同票突发 + 真实墙钟 TTL，成功数为 0；
//   - 握手时延：并发恢复（含票据 MAC 校验模拟）p99 <= 60ms；
//   - 内存：十万级签发/淘汰与 TTL 清扫 churn 后，进程 RSS/VmHWM <= 32MiB；
//   - 上限边界：到顶后并发突发零放行、Uses 停在 Max，拒绝路径吞吐相对
//     成功路径不低于 0.5（边界不退化）。
//
// 另外运行一份与基线 tlssession.go 同构的无锁对照实现（见 naive_baseline.go），
// 仅用于在报告里复现“上限 2 实际放行 6 次以上”的缺陷类别，不参与门槛判定。
package main

import (
	"crypto/sha256"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"gonet/internal/tlssession"
)

const (
	gateLatencyMS = 60.0
	gateMemMiB    = 32.0
)

type config struct {
	ReuseCap       int     `json:"reuseCap"`
	ExpiredTickets int     `json:"expiredTickets"`
	ExpiredBurst   int     `json:"expiredBurst"`
	LatencyGateMS  float64 `json:"latencyGateMs"`
	MemLimitMiB    float64 `json:"memLimitMiB"`
	CapWorkers     int     `json:"capWorkers"`
	CapAttempts    int     `json:"capAttempts"`
}

type latencyStats struct {
	Samples int     `json:"samples"`
	AvgMS   float64 `json:"avgMs"`
	P50MS   float64 `json:"p50Ms"`
	P95MS   float64 `json:"p95Ms"`
	P99MS   float64 `json:"p99Ms"`
	MaxMS   float64 `json:"maxMs"`
}

func summarizeNS(samples []int64) latencyStats {
	if len(samples) == 0 {
		return latencyStats{}
	}
	sorted := append([]int64(nil), samples...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	var sum int64
	for _, v := range sorted {
		sum += v
	}
	pick := func(p float64) float64 {
		idx := int(float64(len(sorted)-1) * p)
		return float64(sorted[idx]) / 1e6
	}
	return latencyStats{
		Samples: len(sorted),
		AvgMS:   float64(sum) / float64(len(sorted)) / 1e6,
		P50MS:   pick(0.50),
		P95MS:   pick(0.95),
		P99MS:   pick(0.99),
		MaxMS:   float64(sorted[len(sorted)-1]) / 1e6,
	}
}

// handshake 模拟一次恢复握手在票据模块之外的固定成本：对票 ID/计数/时钟
// 做两轮 SHA-256，量级对应票据 MAC 校验与解密；票据复用判定另由调用方计时。
func handshakeMAC(id string, uses, now int) {
	h := sha256.New()
	h.Write([]byte(id))
	h.Write([]byte{byte(uses), byte(now), byte(now >> 8), byte(now >> 16)})
	mac := h.Sum(nil)
	h2 := sha256.New()
	h2.Write(mac)
	h2.Write([]byte(id))
	_ = h2.Sum(nil)
}

// runConcurrentResume 让 workers 个 goroutine 在屏障后各自对 id 调用 attempts 次
// Resume，返回每 worker 成功数与每次调用的纳秒样本（按 worker 分片，无共享写）。
func runConcurrentResume(s *tlssession.Store, id string, now, workers, attempts int) ([]int64, [][]int64) {
	start := make(chan struct{})
	var wg sync.WaitGroup
	counts := make([]int64, workers)
	samples := make([][]int64, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			<-start
			durs := make([]int64, 0, attempts)
			var n int64
			for i := 0; i < attempts; i++ {
				t0 := time.Now()
				ok := s.Resume(id, now)
				durs = append(durs, time.Since(t0).Nanoseconds())
				if ok {
					n++
				}
			}
			counts[w] = n
			samples[w] = durs
		}(w)
	}
	close(start)
	wg.Wait()
	return counts, samples
}

func mergeSamples(shards [][]int64) []int64 {
	total := 0
	for _, sh := range shards {
		total += len(sh)
	}
	out := make([]int64, 0, total)
	for _, sh := range shards {
		out = append(out, sh...)
	}
	return out
}

func sumCounts(counts []int64) int64 {
	var total int64
	for _, n := range counts {
		total += n
	}
	return total
}

type capReport struct {
	Cap               int          `json:"cap"`
	Workers           int          `json:"workers"`
	AttemptsPerWorker int          `json:"attemptsPerWorker"`
	TotalCalls        int64        `json:"totalCalls"`
	ObservedReuses    int64        `json:"observedReuses"`
	StoreReused       int64        `json:"storeReused"`
	TicketUses        int          `json:"ticketUses"`
	CountsConsistent  bool         `json:"countsConsistent"`
	StormWallMS       float64      `json:"stormWallMs"`
	OpsPerSec         float64      `json:"opsPerSec"`
	Resume            latencyStats `json:"resumeLatency"`
	GateCapExact      bool         `json:"gateCapExact"`
	GateLatency       bool         `json:"gateLatencyP99Under60ms"`
}

func scenarioCap(cfg config) capReport {
	s := tlssession.New()
	const id = "cap-ticket"
	if err := s.Put(tlssession.Ticket{ID: id, Max: cfg.ReuseCap, Expire: 1 << 30}); err != nil {
		panic(err)
	}
	begin := time.Now()
	counts, shards := runConcurrentResume(s, id, 0, cfg.CapWorkers, cfg.CapAttempts)
	wall := time.Since(begin)

	st := s.Stats()
	uses, _ := s.UsesOf(id)
	observed := sumCounts(counts)
	lat := summarizeNS(mergeSamples(shards))

	r := capReport{
		Cap: cfg.ReuseCap, Workers: cfg.CapWorkers, AttemptsPerWorker: cfg.CapAttempts,
		TotalCalls:     int64(cfg.CapWorkers * cfg.CapAttempts),
		ObservedReuses: observed, StoreReused: st.Reused, TicketUses: uses,
		CountsConsistent: observed == st.Reused && int64(uses) == st.Reused && observed == int64(cfg.ReuseCap),
		StormWallMS:      float64(wall.Microseconds()) / 1000.0,
		OpsPerSec:        float64(cfg.CapWorkers*cfg.CapAttempts) / wall.Seconds(),
		Resume:           lat,
	}
	r.GateCapExact = r.ObservedReuses == int64(cfg.ReuseCap) &&
		r.StoreReused == int64(cfg.ReuseCap) && r.TicketUses == cfg.ReuseCap && r.CountsConsistent
	r.GateLatency = lat.P99MS <= gateLatencyMS
	return r
}

type multiTicketReport struct {
	Tickets           int   `json:"tickets"`
	MaxPerTicket      int   `json:"maxPerTicket"`
	Workers           int   `json:"workers"`
	AttemptsPerWorker int   `json:"attemptsPerWorker"`
	ObservedReuses    int64 `json:"observedReuses"`
	StoreReused       int64 `json:"storeReused"`
	AllTicketsExact   bool  `json:"allTicketsExact"`
	Consistent        bool  `json:"consistent"`
}

func scenarioMultiTicket() multiTicketReport {
	const tickets, maxPer, workers, attempts = 32, 2, 128, 200
	s := tlssession.New()
	for i := 0; i < tickets; i++ {
		if err := s.Put(tlssession.Ticket{ID: fmt.Sprintf("mt-%02d", i), Max: maxPer, Expire: 1 << 30}); err != nil {
			panic(err)
		}
	}
	start := make(chan struct{})
	var wg sync.WaitGroup
	counts := make([]int64, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			id := fmt.Sprintf("mt-%02d", w%tickets)
			<-start
			var n int64
			for i := 0; i < attempts; i++ {
				if s.Resume(id, 0) {
					n++
				}
			}
			counts[w] = n
		}(w)
	}
	close(start)
	wg.Wait()

	allExact := true
	for i := 0; i < tickets; i++ {
		uses, ok := s.UsesOf(fmt.Sprintf("mt-%02d", i))
		if !ok || uses != maxPer {
			allExact = false
		}
	}
	st := s.Stats()
	observed := sumCounts(counts)
	want := int64(tickets * maxPer)
	return multiTicketReport{
		Tickets: tickets, MaxPerTicket: maxPer, Workers: workers, AttemptsPerWorker: attempts,
		ObservedReuses: observed, StoreReused: st.Reused,
		AllTicketsExact: allExact,
		Consistent:      observed == want && st.Reused == want && allExact,
	}
}

type expiredReport struct {
	ExpiredTickets     int   `json:"expiredTickets"`
	TicketAttempts     int64 `json:"ticketAttempts"`
	TicketSuccesses    int64 `json:"ticketSuccesses"`
	BurstAttempts      int   `json:"burstAttempts"`
	BurstSuccesses     int64 `json:"burstSuccesses"`
	RejectExpiredTotal int64 `json:"rejectExpiredTotal"`
	GateAllRejected    bool  `json:"gateAllRejected"`
}

func scenarioExpired(cfg config) expiredReport {
	s := tlssession.New()
	for i := 0; i < cfg.ExpiredTickets; i++ {
		if err := s.Put(tlssession.Ticket{ID: fmt.Sprintf("ex-%03d", i), Max: 5, Expire: 10}); err != nil {
			panic(err)
		}
	}
	if err := s.Put(tlssession.Ticket{ID: "ex-burst", Max: 1000, Expire: 10}); err != nil {
		panic(err)
	}

	start := make(chan struct{})
	var wg sync.WaitGroup
	var ticketOK, burstOK int64
	// 120 张过期票各一次并发握手。
	for i := 0; i < cfg.ExpiredTickets; i++ {
		wg.Add(1)
		go func(id string) {
			defer wg.Done()
			<-start
			if s.Resume(id, 11) {
				atomic.AddInt64(&ticketOK, 1)
			}
		}(fmt.Sprintf("ex-%03d", i))
	}
	// 同一张过期票并发 120 次。
	for i := 0; i < cfg.ExpiredBurst; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			if s.Resume("ex-burst", 11) {
				atomic.AddInt64(&burstOK, 1)
			}
		}()
	}
	close(start)
	wg.Wait()

	st := s.Stats()
	r := expiredReport{
		ExpiredTickets:     cfg.ExpiredTickets,
		TicketAttempts:     int64(cfg.ExpiredTickets),
		TicketSuccesses:    ticketOK,
		BurstAttempts:      cfg.ExpiredBurst,
		BurstSuccesses:     burstOK,
		RejectExpiredTotal: st.RejectExpired,
	}
	r.GateAllRejected = ticketOK == 0 && burstOK == 0 &&
		st.RejectExpired == int64(cfg.ExpiredTickets+cfg.ExpiredBurst)
	return r
}

type wallClockReport struct {
	TTLMS            int   `json:"ttlMs"`
	SleepMS          int   `json:"sleepMs"`
	EarlySuccess     bool  `json:"earlySuccess"`
	ConcurrentCalls  int   `json:"concurrentCalls"`
	ExpiredSuccesses int64 `json:"expiredSuccesses"`
	GateRejected     bool  `json:"gateRejected"`
}

func scenarioWallClock() wallClockReport {
	s := tlssession.New()
	nowMS := time.Now().UnixMilli()
	const ttlMS, sleepMS, calls = 80, 120, 64
	if err := s.Put(tlssession.Ticket{ID: "wall", Max: 5, Expire: int(nowMS + ttlMS)}); err != nil {
		panic(err)
	}
	early := s.Resume("wall", int(time.Now().UnixMilli()))
	time.Sleep(sleepMS * time.Millisecond)
	deadlineNow := int(time.Now().UnixMilli())

	var wg sync.WaitGroup
	var ok int64
	for i := 0; i < calls; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if s.Resume("wall", deadlineNow) {
				atomic.AddInt64(&ok, 1)
			}
		}()
	}
	wg.Wait()
	uses, _ := s.UsesOf("wall")
	return wallClockReport{
		TTLMS: ttlMS, SleepMS: sleepMS, EarlySuccess: early, ConcurrentCalls: calls,
		ExpiredSuccesses: ok,
		GateRejected:     early && ok == 0 && uses == 1,
	}
}

type boundaryReport struct {
	Cap               int     `json:"cap"`
	ThirdCallRejected bool    `json:"thirdCallRejected"`
	BurstWorkers      int     `json:"burstWorkers"`
	BurstAttempts     int     `json:"burstAttempts"`
	BurstSuccesses    int64   `json:"burstSuccesses"`
	FinalUses         int     `json:"finalUses"`
	RejectMaxUses     int64   `json:"rejectMaxUses"`
	SerialOps         int     `json:"serialOps"`
	SuccessOpsPerSec  float64 `json:"successPathOpsPerSec"`
	RejectOpsPerSec   float64 `json:"rejectPathOpsPerSec"`
	ThroughputRatio   float64 `json:"throughputRatio"`
	GateZeroBurst     bool    `json:"gateZeroBurst"`
	GateThroughput    bool    `json:"gateThroughputRatioGe0.5"`
}

func scenarioBoundary() boundaryReport {
	const cap = 2
	s := tlssession.New()
	if err := s.Put(tlssession.Ticket{ID: "bound", Max: cap, Expire: 1 << 30}); err != nil {
		panic(err)
	}
	first := s.Resume("bound", 0)
	second := s.Resume("bound", 0)
	third := s.Resume("bound", 0)
	if !first || !second || third {
		panic("边界前置条件不成立：前两次应成功、第三次应拒绝")
	}

	const workers, attempts = 64, 64
	start := make(chan struct{})
	var wg sync.WaitGroup
	var burstOK int64
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for i := 0; i < attempts; i++ {
				if s.Resume("bound", 0) {
					atomic.AddInt64(&burstOK, 1)
				}
			}
		}()
	}
	close(start)
	wg.Wait()

	uses, _ := s.UsesOf("bound")
	st := s.Stats()

	// 吞吐对比：充裕票的成功路径 vs 到顶票的拒绝路径，各跑 20 万次串行。
	const serial = 200_000
	okStore := tlssession.New()
	if err := okStore.Put(tlssession.Ticket{ID: "ok", Max: 1 << 30, Expire: 1 << 30}); err != nil {
		panic(err)
	}
	t0 := time.Now()
	for i := 0; i < serial; i++ {
		_ = okStore.Resume("ok", 0)
	}
	successRate := float64(serial) / time.Since(t0).Seconds()

	t1 := time.Now()
	for i := 0; i < serial; i++ {
		_ = s.Resume("bound", 0)
	}
	rejectRate := float64(serial) / time.Since(t1).Seconds()
	ratio := rejectRate / successRate

	r := boundaryReport{
		Cap: cap, ThirdCallRejected: !third,
		BurstWorkers: workers, BurstAttempts: attempts, BurstSuccesses: burstOK,
		FinalUses: uses, RejectMaxUses: st.RejectMaxUses,
		SerialOps: serial, SuccessOpsPerSec: successRate, RejectOpsPerSec: rejectRate,
		ThroughputRatio: ratio,
		GateZeroBurst:   burstOK == 0 && uses == cap && st.Reused == cap,
		GateThroughput:  ratio >= 0.5,
	}
	return r
}

type handshakeLatencyReport struct {
	Workers        int          `json:"workers"`
	PerWorker      int          `json:"perWorker"`
	Handshake      latencyStats `json:"handshakeLatency"`
	ResumeOnly     latencyStats `json:"resumeOnlyLatency"`
	GateP99Under60 bool         `json:"gateHandshakeP99Under60ms"`
}

func scenarioHandshakeLatency() handshakeLatencyReport {
	const workers, perWorker = 16, 1000
	s := tlssession.New()
	if err := s.Put(tlssession.Ticket{ID: "hs", Max: 1 << 30, Expire: 1 << 30}); err != nil {
		panic(err)
	}
	var wg sync.WaitGroup
	hsSamples := make([][]int64, workers)
	rsSamples := make([][]int64, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			hs := make([]int64, 0, perWorker)
			rs := make([]int64, 0, perWorker)
			for i := 0; i < perWorker; i++ {
				tResume0 := time.Now()
				ok := s.Resume("hs", 0)
				resumeD := time.Since(tResume0)
				rs = append(rs, resumeD.Nanoseconds())

				tMAC0 := time.Now()
				if ok {
					handshakeMAC("hs", i, 0)
				}
				macD := time.Since(tMAC0)
				hs = append(hs, (resumeD + macD).Nanoseconds())
			}
			hsSamples[w] = hs
			rsSamples[w] = rs
		}(w)
	}
	wg.Wait()
	hsLat := summarizeNS(mergeSamples(hsSamples))
	rsLat := summarizeNS(mergeSamples(rsSamples))
	return handshakeLatencyReport{
		Workers: workers, PerWorker: perWorker,
		Handshake: hsLat, ResumeOnly: rsLat,
		GateP99Under60: hsLat.P99MS <= gateLatencyMS && rsLat.P99MS <= gateLatencyMS,
	}
}

type memoryReport struct {
	LRUCap           int     `json:"lruCap"`
	LRUPuts          int     `json:"lruPuts"`
	LRUFinalTickets  int     `json:"lruFinalTickets"`
	LRUEvicted       int64   `json:"lruEvicted"`
	TTLRounds        int     `json:"ttlRounds"`
	TTLPerRound      int     `json:"ttlPerRound"`
	TTLPurged        int64   `json:"ttlPurged"`
	TTLFinalTickets  int     `json:"ttlFinalTickets"`
	HeapAllocMiB     float64 `json:"heapAllocMiB"`
	HeapSysMiB       float64 `json:"heapSysMiB"`
	RSSMiB           float64 `json:"rssMiB"`
	RSSHWMiB         float64 `json:"rssHwmMiB"`
	LimitMiB         float64 `json:"limitMiB"`
	MeasuredByProcFS bool    `json:"measuredByProcfs"`
	GateMemory       bool    `json:"gateRssAndHwmUnder32MiB"`
}

func procMemKB() (rss, hwm int64, ok bool) {
	b, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return 0, 0, false
	}
	for _, line := range strings.Split(string(b), "\n") {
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
			rss = kb
		case "VmHWM:":
			hwm = kb
		}
	}
	return rss, hwm, true
}

func scenarioMemory() memoryReport {
	// 阶段一：带 LRU 上限的十万级唯一签发，表条数恒等于 cap。
	const lruCap, lruPuts = 10_000, 100_000
	lru := tlssession.New(tlssession.WithCap(lruCap))
	for i := 0; i < lruPuts; i++ {
		if err := lru.Put(tlssession.Ticket{ID: fmt.Sprintf("mem-lru-%d", i), Max: 1, Expire: 1 << 30}); err != nil {
			panic(err)
		}
	}
	lruSt := lru.Stats()

	// 阶段二：三轮短 TTL 票据 churn，每轮 2 万张，过期后 Purge 清空。
	const rounds, perRoundTTL = 3, 20_000
	ttlStore := tlssession.New()
	var purged int64
	for r := 0; r < rounds; r++ {
		nowMS := time.Now().UnixMilli()
		for i := 0; i < perRoundTTL; i++ {
			id := fmt.Sprintf("mem-ttl-%d-%d", r, i)
			if err := ttlStore.Put(tlssession.Ticket{ID: id, Max: 1, Expire: int(nowMS + 50)}); err != nil {
				panic(err)
			}
		}
		time.Sleep(150 * time.Millisecond)
		purged += int64(ttlStore.Purge(int(time.Now().UnixMilli())))
	}
	ttlSt := ttlStore.Stats()

	runtime.GC()
	debug.FreeOSMemory()
	time.Sleep(20 * time.Millisecond)

	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	rssKB, hwmKB, procOK := procMemKB()
	r := memoryReport{
		LRUCap: lruCap, LRUPuts: lruPuts,
		LRUFinalTickets: lruSt.Tickets, LRUEvicted: lruSt.Evicted,
		TTLRounds: rounds, TTLPerRound: perRoundTTL,
		TTLPurged: purged, TTLFinalTickets: ttlSt.Tickets,
		HeapAllocMiB:     float64(ms.HeapAlloc) / (1 << 20),
		HeapSysMiB:       float64(ms.HeapSys) / (1 << 20),
		RSSMiB:           float64(rssKB) / 1024,
		RSSHWMiB:         float64(hwmKB) / 1024,
		LimitMiB:         gateMemMiB,
		MeasuredByProcFS: procOK,
	}
	r.GateMemory = procOK && r.RSSMiB <= gateMemMiB && r.RSSHWMiB <= gateMemMiB &&
		lruSt.Tickets == lruCap && lruSt.Evicted == int64(lruPuts-lruCap) &&
		purged == int64(rounds*perRoundTTL) && ttlSt.Tickets == 0
	return r
}

type report struct {
	GeneratedAt string                 `json:"generatedAt"`
	Scenario    string                 `json:"scenario"`
	GoVersion   string                 `json:"goVersion"`
	Config      config                 `json:"config"`
	Baseline    NaiveIncidentReport    `json:"baselineRepro"`
	Cap         capReport              `json:"cap"`
	MultiTicket multiTicketReport      `json:"multiTicket"`
	Expired     expiredReport          `json:"expired"`
	WallClock   wallClockReport        `json:"wallClock"`
	Boundary    boundaryReport         `json:"boundary"`
	Handshake   handshakeLatencyReport `json:"handshakeLatency"`
	Memory      memoryReport           `json:"memory"`
	Gates       map[string]bool        `json:"gates"`
	Pass        bool                   `json:"pass"`
}

func main() {
	reportPath := flag.String("report", "reports/tlssession/accept.json", "验收 JSON 报告输出路径")
	flag.Parse()

	cfg := config{
		ReuseCap: 2, ExpiredTickets: 120, ExpiredBurst: 120,
		LatencyGateMS: gateLatencyMS, MemLimitMiB: gateMemMiB,
		CapWorkers: 256, CapAttempts: 256,
	}

	fmt.Println("tlssession 验收：票据上限=2，过期票=120，握手 p99<60ms，内存<32MiB")

	baseline := RunNaiveIncident()
	fmt.Printf("基线事故回放（无锁 check-then-act 交错）：cap=%d，%d 个并发调用的读-判断先于写回，放行 %d 次（题面为 6），最终存储 Uses=%d，丢更新 %d，保真=%v\n",
		baseline.Cap, baseline.ConcurrentCalls, baseline.NaiveReuses,
		baseline.FinalStoredUses, baseline.LostUpdates, baseline.IncidentFidelity)

	capR := scenarioCap(cfg)
	fmt.Printf("上限并发：%d 路×%d 次，观测复用=%d，Store=%d，票据 Uses=%d，计数一致=%v，Resume p99=%.4fms max=%.4fms，吞吐 %.0f ops/s\n",
		capR.Workers, capR.AttemptsPerWorker, capR.ObservedReuses, capR.StoreReused, capR.TicketUses,
		capR.CountsConsistent, capR.Resume.P99MS, capR.Resume.MaxMS, capR.OpsPerSec)

	multi := scenarioMultiTicket()
	fmt.Printf("多票一致：%d 张票各限 %d，观测=%d Store=%d，逐票精确=%v 总一致=%v\n",
		multi.Tickets, multi.MaxPerTicket, multi.ObservedReuses, multi.StoreReused,
		multi.AllTicketsExact, multi.Consistent)

	exp := scenarioExpired(cfg)
	fmt.Printf("过期拒绝：%d 张过期票成功=%d；%d 次同票突发成功=%d；过期拒绝计数=%d，全拒=%v\n",
		exp.ExpiredTickets, exp.TicketSuccesses, exp.BurstAttempts, exp.BurstSuccesses,
		exp.RejectExpiredTotal, exp.GateAllRejected)

	wall := scenarioWallClock()
	fmt.Printf("墙钟 TTL：%dms TTL 内早复用=%v，sleep %dms 后 %d 路并发过期成功=%d，拒绝=%v\n",
		wall.TTLMS, wall.EarlySuccess, wall.SleepMS, wall.ConcurrentCalls, wall.ExpiredSuccesses, wall.GateRejected)

	bound := scenarioBoundary()
	fmt.Printf("边界：第三次拒绝=%v；到顶后 %d×%d 突发放行=%d，收尾 Uses=%d；拒绝/成功吞吐比=%.3f（成功 %.0f / 拒绝 %.0f ops/s），零突发=%v 吞吐门槛=%v\n",
		bound.ThirdCallRejected, bound.BurstWorkers, bound.BurstAttempts, bound.BurstSuccesses, bound.FinalUses,
		bound.ThroughputRatio, bound.SuccessOpsPerSec, bound.RejectOpsPerSec,
		bound.GateZeroBurst, bound.GateThroughput)

	hs := scenarioHandshakeLatency()
	fmt.Printf("握手时延：%d 路×%d 次，端到端 p50=%.4fms p99=%.4fms max=%.4fms；Resume 仅 p99=%.4fms；门槛=%v\n",
		hs.Workers, hs.PerWorker, hs.Handshake.P50MS, hs.Handshake.P99MS, hs.Handshake.MaxMS,
		hs.ResumeOnly.P99MS, hs.GateP99Under60)

	mem := scenarioMemory()
	fmt.Printf("内存：LRU cap=%d 签 %d 条后表内=%d 淘汰=%d；TTL %d 轮×%d 清理=%d 剩余=%d；HeapAlloc=%.2fMiB HeapSys=%.2fMiB RSS=%.2fMiB HWM=%.2fMiB（上限 %.0f），门槛=%v\n",
		mem.LRUCap, mem.LRUPuts, mem.LRUFinalTickets, mem.LRUEvicted,
		mem.TTLRounds, mem.TTLPerRound, mem.TTLPurged, mem.TTLFinalTickets,
		mem.HeapAllocMiB, mem.HeapSysMiB, mem.RSSMiB, mem.RSSHWMiB, mem.LimitMiB, mem.GateMemory)

	gates := map[string]bool{
		"reuseCapExact":              capR.GateCapExact,
		"concurrentCountsConsistent": capR.CountsConsistent && multi.Consistent,
		"expiredRejected":            exp.GateAllRejected && wall.GateRejected,
		"handshakeLatencyUnder60ms":  hs.GateP99Under60 && capR.GateLatency,
		"memoryUnder32MiB":           mem.GateMemory,
		"boundaryNoDegrade":          bound.GateZeroBurst && bound.GateThroughput,
	}
	pass := true
	for name, ok := range gates {
		if !ok {
			pass = false
		}
		fmt.Printf("门槛 %-28s %s\n", name, map[bool]string{true: "PASS", false: "FAIL"}[ok])
	}

	rep := report{
		GeneratedAt: time.Now().Format(time.RFC3339),
		Scenario:    "会话票据：上限并发复用、过期拒绝、60ms 握手时延、32MiB 内存、上限边界不退化",
		GoVersion:   runtime.Version(),
		Config:      cfg,
		Baseline:    baseline,
		Cap:         capR,
		MultiTicket: multi,
		Expired:     exp,
		WallClock:   wall,
		Boundary:    bound,
		Handshake:   hs,
		Memory:      mem,
		Gates:       gates,
		Pass:        pass,
	}

	if err := writeReport(*reportPath, rep); err != nil {
		fmt.Fprintf(os.Stderr, "写报告失败：%v\n", err)
		os.Exit(2)
	}
	fmt.Printf("报告已写入 %s\n", *reportPath)
	if pass {
		fmt.Println("全部门槛通过")
		return
	}
	fmt.Println("存在未通过门槛")
	os.Exit(1)
}

func writeReport(path string, rep report) error {
	if dir := filepath.Dir(path); dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
	}
	b, err := json.MarshalIndent(rep, "", "  ")
	if err != nil {
		return err
	}
	b = append(b, '\n')
	return os.WriteFile(path, b, 0o644)
}
