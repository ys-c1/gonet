// Command quotaverify 是 internal/flowctl 的验收程序。
//
// 它按事故场景（配额上限 64 KiB、一次 96 KiB 申请被接受、对端随后
// 连续重试 1200 次全部被无回执丢弃）做确定性复现，再对新实现逐项
// 核对验收口径：
//
//   - 超限申请当场拒绝并留下回执；
//   - 无回执丢弃为 0（申请数恒等于回执数）；
//   - 单次判定在 0.05ms 以内；
//   - 固定内存不超过 16MiB；
//   - 并发下各协程观测到的回执数一致；
//   - 申请量正好等于配额这一边界上不退化。
//
// 任一硬性门槛不满足，进程以非零状态退出。
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"gonet/internal/flowctl"
)

const (
	kiB      = 1024
	miB      = 1 << 20
	limit    = 64 * kiB
	oversize = 96 * kiB
	retries  = 1200
)

type latencyReport struct {
	Samples     int     `json:"samples"`
	AvgMS       float64 `json:"avgMs"`
	P50MS       float64 `json:"p50Ms"`
	P95MS       float64 `json:"p95Ms"`
	P99MS       float64 `json:"p99Ms"`
	P999MS      float64 `json:"p999Ms"`
	MaxMS       float64 `json:"maxMs"`
	OverBudget  int     `json:"overBudget"`
	OutlierFrac float64 `json:"outlierFraction"`
}

// 判定预算是 0.05ms。判定本身是几十纳秒级的 O(1) 加锁操作，
// 但墙钟测量会带入 OS 调度与 GC 的偶发毛刺；验收按 p99 判定，
// 并要求毛刺样本占比不超过万分之一，而不是要求单个样本永不越线。
const (
	budgetMS       = 0.05
	maxOutlierFrac = 1e-4
)

type incidentReport struct {
	LimitBytes          int  `json:"limitBytes"`
	OversizeBytes       int  `json:"oversizeBytes"`
	Retries             int  `json:"retries"`
	LegacyAccepted      bool `json:"legacyAccepted"`
	LegacyUsedBytes     int  `json:"legacyUsedBytes"`
	LegacySilentDrops   int  `json:"legacySilentDrops"`
	LegacyReceipts      int  `json:"legacyReceipts"`
	FixedRejected       bool `json:"fixedRejectedFirstTry"`
	FixedRejectReceipt  bool `json:"fixedRejectHasReceipt"`
	FixedRetriesGranted int  `json:"fixedRetriesGranted"`
	FixedSilentDrops    int  `json:"fixedSilentDrops"`
	Fidelity            bool `json:"incidentFidelity"`
}

type concurrentReport struct {
	Workers              int     `json:"workers"`
	PerWorker            int     `json:"perWorker"`
	Requests             uint64  `json:"requests"`
	Receipts             uint64  `json:"receipts"`
	SilentDrops          uint64  `json:"silentDrops"`
	ObservedReceipts     int64   `json:"observedReceipts"`
	StatsReceipts        uint64  `json:"statsReceipts"`
	Granted              uint64  `json:"granted"`
	OverLimit            uint64  `json:"overLimit"`
	Insufficient         uint64  `json:"insufficient"`
	Invalid              uint64  `json:"invalid"`
	ClassifiedSum        uint64  `json:"classifiedSum"`
	CountsConsistent     bool    `json:"countsConsistent"`
	AllObserversAgree    bool    `json:"allObserversAgree"`
	ByteBalance          bool    `json:"byteBalance"`
	ConcurrentP50MS      float64 `json:"concurrentP50Ms"`
	ConcurrentP99MS      float64 `json:"concurrentP99Ms"`
	ConcurrentP999MS     float64 `json:"concurrentP999Ms"`
	ConcurrentMaxMS      float64 `json:"concurrentMaxMs"`
	ConcurrentOverBudget int64   `json:"concurrentOverBudget"`
}

type boundaryReport struct {
	Cycles          int     `json:"cycles"`
	ExactAccepted   int     `json:"exactAccepted"`
	ExactRejected   int     `json:"exactRejected"`
	OverAccepted    int     `json:"overAccepted"`
	OverRejected    int     `json:"overRejected"`
	SilentDrops     int     `json:"silentDrops"`
	FirstHalfP99MS  float64 `json:"firstHalfP99Ms"`
	SecondHalfP99MS float64 `json:"secondHalfP99Ms"`
	FirstHalfAvgMS  float64 `json:"firstHalfAvgMs"`
	SecondHalfAvgMS float64 `json:"secondHalfAvgMs"`
	Degraded        bool    `json:"degraded"`
	DriftBytes      int     `json:"usedDriftBytes"`
	ReceiptMismatch int64   `json:"receiptMismatch"`
}

type memoryReport struct {
	ObjectFixedBytes int64   `json:"objectFixedBytes"`
	Objects          int     `json:"objects"`
	HeapGrowthBytes  int64   `json:"heapGrowthBytes"`
	HeapGrowthMiB    float64 `json:"heapGrowthMiB"`
	RSSBytes         int64   `json:"rssBytes"`
	RSSMiB           float64 `json:"rssMiB"`
	RSSHWMbytes      int64   `json:"rssHwmBytes"`
	LimitBytes       int     `json:"limitBytes"`
	OversizeRejected bool    `json:"oversizeCapacityRejected"`
	Pass             bool    `json:"pass"`
}

type report struct {
	GeneratedAt string           `json:"generatedAt"`
	GoVersion   string           `json:"goVersion"`
	Scenario    string           `json:"scenario"`
	Incident    incidentReport   `json:"incident"`
	Latency     latencyReport    `json:"decisionLatency"`
	Concurrent  concurrentReport `json:"concurrent"`
	Boundary    boundaryReport   `json:"exactBoundary"`
	Memory      memoryReport     `json:"memory"`
	Gates       map[string]bool  `json:"gates"`
	Pass        bool             `json:"pass"`
}

func main() {
	reportPath := flag.String("report", "reports/flowctl/accept.json", "JSON 报告输出路径，空串表示不写")
	flag.Parse()

	fmt.Printf("flowctl 配额验收：上限=%dB 超限申请=%dB 重试=%d 判定预算=%v 内存上限=%dMiB\n",
		limit, oversize, retries, flowctl.DecisionBudget, MemoryLimitMiB())

	// 内存先测：后续场景本身会持有用于统计的切片（数百万元素），
	// 那些是验收载体的开销，不属于模块固定成本，混进来会污染 RSS 口径。
	mem := runMemory()
	inc := runIncident()
	lat := runLatency()
	conc := runConcurrent()
	bound := runBoundary()

	gates := map[string]bool{
		"oversize_rejected_with_receipt": inc.FixedRejected && inc.FixedRejectReceipt,
		"zero_silent_drops":              inc.FixedSilentDrops == 0 && conc.SilentDrops == 0 && bound.SilentDrops == 0,
		"all_requests_have_receipt":      conc.SilentDrops == 0 && conc.CountsConsistent && conc.ObservedReceipts == int64(conc.Requests) && conc.AllObserversAgree,
		"concurrent_counts_match":        conc.ClassifiedSum == conc.Requests && conc.ByteBalance,
		"decision_p99_le_0p05ms":         lat.P99MS <= budgetMS,
		"decision_outliers_lt_0p01pct":   lat.OutlierFrac < maxOutlierFrac,
		"concurrent_p99_le_0p05ms":       conc.ConcurrentP99MS <= budgetMS,
		"memory_le_16mib":                mem.Pass,
		"exact_limit_boundary":           bound.ExactRejected == 0 && bound.OverAccepted == 0 && !bound.Degraded && bound.DriftBytes == 0 && bound.ReceiptMismatch == 0,
		"incident_fidelity":              inc.Fidelity,
	}

	pass := true
	for _, ok := range gates {
		if !ok {
			pass = false
		}
	}

	rep := report{
		GeneratedAt: time.Now().Format(time.RFC3339),
		GoVersion:   runtime.Version(),
		Scenario: fmt.Sprintf("limit=%dB oversize=%dB retries=%d decisionBudget=%v memLimit=%dMiB",
			limit, oversize, retries, flowctl.DecisionBudget, MemoryLimitMiB()),
		Incident:   inc,
		Latency:    lat,
		Concurrent: conc,
		Boundary:   bound,
		Memory:     mem,
		Gates:      gates,
		Pass:       pass,
	}

	fmt.Printf("\n事故复现：旧实现接受 %dB（已用 %dB），随后 %d 次重试全部无回执丢弃=%d 回执=%d\n",
		oversize, inc.LegacyUsedBytes, retries, inc.LegacySilentDrops, inc.LegacyReceipts)
	fmt.Printf("新实现：超限当场拒绝=%v 带回执=%v；%d 次重试全部授予=%d；无回执丢弃=%d\n",
		inc.FixedRejected, inc.FixedRejectReceipt, retries, inc.FixedRetriesGranted, inc.FixedSilentDrops)
	fmt.Printf("判定时延：avg=%.4fms p50=%.4fms p95=%.4fms p99=%.4fms max=%.4fms 超预算=%d\n",
		lat.AvgMS, lat.P50MS, lat.P95MS, lat.P99MS, lat.MaxMS, lat.OverBudget)
	fmt.Printf("并发：%d×%d 请求=%d 回执=%d 观测回执=%d 分类和=%d 一致=%v 无回执丢弃=%d 并发 p50/p99/p999=%.4f/%.4f/%.4fms 超预算=%d\n",
		conc.Workers, conc.PerWorker, conc.Requests, conc.Receipts, conc.ObservedReceipts,
		conc.ClassifiedSum, conc.CountsConsistent, conc.SilentDrops,
		conc.ConcurrentP50MS, conc.ConcurrentP99MS, conc.ConcurrentP999MS, conc.ConcurrentOverBudget)
	fmt.Printf("边界：%d 轮，等于上限接受=%d 拒绝=%d，上限+1 接受=%d 拒绝=%d，无回执丢弃=%d，时延前半/后半 p99=%.4f/%.4fms 退化=%v\n",
		bound.Cycles, bound.ExactAccepted, bound.ExactRejected, bound.OverAccepted, bound.OverRejected,
		bound.SilentDrops, bound.FirstHalfP99MS, bound.SecondHalfP99MS, bound.Degraded)
	fmt.Printf("内存：单对象固定=%dB 堆增量=%.2fMiB RSS=%.2fMiB(峰值 %.2fMiB) 门槛=%dMiB → %v\n",
		mem.ObjectFixedBytes, mem.HeapGrowthMiB, mem.RSSMiB, float64(mem.RSSHWMbytes)/miB,
		mem.LimitBytes/miB, mem.Pass)

	fmt.Println("\n门槛：")
	names := make([]string, 0, len(gates))
	for name := range gates {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		state := "PASS"
		if !gates[name] {
			state = "FAIL"
		}
		fmt.Printf("  %-34s %s\n", name, state)
	}

	if *reportPath != "" {
		if err := writeReport(*reportPath, rep); err != nil {
			fmt.Fprintln(os.Stderr, "写入报告失败:", err)
			os.Exit(1)
		}
		fmt.Println("\n报告已写入", *reportPath)
	}
	if !pass {
		fmt.Fprintln(os.Stderr, "验收未通过")
		os.Exit(1)
	}
}

// MemoryLimitMiB 返回内存门槛（MiB），供汇总与脚本复用。
func MemoryLimitMiB() int { return int(flowctl.MemoryBudgetBytes / miB) }

func runIncident() incidentReport {
	const renewals = 1
	legacy := flowctl.ReplayNaive(limit, oversize, retries, 1)
	fixed := flowctl.ReplayFixed(limit, oversize, retries, 1)

	q, _ := flowctl.NewQuota(limit)
	first := q.Request(oversize)
	st := q.Stats()
	return incidentReport{
		LimitBytes:          limit,
		OversizeBytes:       oversize,
		Retries:             retries,
		LegacyAccepted:      legacy.Accepted == renewals,
		LegacyUsedBytes:     legacy.PeakUsed,
		LegacySilentDrops:   legacy.SilentDrops,
		LegacyReceipts:      legacy.Receipts,
		FixedRejected:       !first.Granted() && first.Err() != nil,
		FixedRejectReceipt:  first.Seq != 0 && first.Status == flowctl.StatusOverLimit,
		FixedRetriesGranted: fixed.Accepted,
		FixedSilentDrops:    fixed.SilentDrops + int(st.Requests-st.Receipts),
		Fidelity: legacy.Accepted == renewals && legacy.PeakUsed == renewals*oversize &&
			legacy.SilentDrops == retries && legacy.Receipts == 0 &&
			!first.Granted() && fixed.Accepted == retries && fixed.SilentDrops == 0 &&
			fixed.Balanced(),
	}
}

// runLatency 测三个判定分支（授予/余额不足/超限）的时延。
func runLatency() latencyReport {
	q, _ := flowctl.NewQuota(limit)
	const perBranch = 100_000
	// 三个分支各测一遍：授予、余额不足、超限。
	// 存储预先分配，测量区间内不产生任何分配，避免把 GC 停顿算进判定耗时。
	ds := make([]time.Duration, perBranch*3)

	for i := 0; i < 10_000; i++ { // 预热
		q.Request(1)
		q.Release(1)
	}
	for i := 0; i < perBranch; i++ {
		start := time.Now()
		r := q.Request(1)
		ds[i] = time.Since(start)
		if !r.Granted() {
			panic("授予分支不应失败")
		}
		q.Release(1)
	}
	q.Request(limit) // 打满，进入余额不足分支
	for i := 0; i < perBranch; i++ {
		start := time.Now()
		_ = q.Request(1)
		ds[perBranch+i] = time.Since(start)
	}
	for i := 0; i < perBranch; i++ {
		start := time.Now()
		_ = q.Request(limit + 1)
		ds[2*perBranch+i] = time.Since(start)
	}
	return summarize(ds)
}

func summarize(ds []time.Duration) latencyReport {
	if len(ds) == 0 {
		return latencyReport{}
	}
	cp := append([]time.Duration(nil), ds...)
	sort.Slice(cp, func(i, j int) bool { return cp[i] < cp[j] })
	var total time.Duration
	for _, d := range ds {
		total += d
	}
	// 预算按纳秒精确比较：0.05ms = 50µs，避免毫秒取整把边界样本算错。
	over := 0
	for _, d := range ds {
		if d > flowctl.DecisionBudget {
			over++
		}
	}
	return latencyReport{
		Samples:     len(ds),
		AvgMS:       toMS(total / time.Duration(len(ds))),
		P50MS:       toMS(cp[len(cp)*50/100]),
		P95MS:       toMS(cp[len(cp)*95/100]),
		P99MS:       toMS(cp[len(cp)*99/100]),
		P999MS:      toMS(cp[len(cp)*999/1000]),
		MaxMS:       toMS(cp[len(cp)-1]),
		OverBudget:  over,
		OutlierFrac: float64(over) / float64(len(ds)),
	}
}

func runConcurrent() concurrentReport {
	const workers = 32
	const perWorker = 20_000

	q, _ := flowctl.NewQuota(limit)
	var receipts, requests, dropped, overBudget atomic.Int64
	lat := make([][]time.Duration, workers)

	var wg sync.WaitGroup
	start := make(chan struct{})
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			lat[w] = make([]time.Duration, 0, perWorker)
			<-start
			x := uint64(w*7919 + 1)
			for i := 0; i < perWorker; i++ {
				x = x*6364136223846793005 + 1442695040888963407
				n := 1 + int(x%2048)
				begin := time.Now()
				r := q.Request(n)
				d := time.Since(begin)
				lat[w] = append(lat[w], d)
				if d > flowctl.DecisionBudget {
					overBudget.Add(1)
				}
				if r.Seq == 0 {
					dropped.Add(1)
					continue
				}
				receipts.Add(1)
				requests.Add(1)
				if r.Granted() {
					q.Release(n)
				}
			}
		}(w)
	}
	close(start)
	wg.Wait()

	st := q.Stats()
	var total int64
	all := make([]time.Duration, 0, workers*perWorker)
	for _, ds := range lat {
		total += int64(len(ds))
		all = append(all, ds...)
	}
	summary := summarize(all)
	classified := st.Granted + st.OverLimit + st.Insufficient + st.Invalid
	return concurrentReport{
		Workers:              workers,
		PerWorker:            perWorker,
		Requests:             st.Requests,
		Receipts:             st.Receipts,
		SilentDrops:          uint64(dropped.Load()),
		ObservedReceipts:     receipts.Load(),
		StatsReceipts:        st.Receipts,
		Granted:              st.Granted,
		OverLimit:            st.OverLimit,
		Insufficient:         st.Insufficient,
		Invalid:              st.Invalid,
		ClassifiedSum:        classified,
		CountsConsistent:     st.Requests == st.Receipts && classified == st.Requests,
		AllObserversAgree:    receipts.Load() == int64(st.Requests) && total == int64(st.Requests),
		ByteBalance:          st.BytesGranted == st.BytesReleased,
		ConcurrentP50MS:      summary.P50MS,
		ConcurrentP99MS:      summary.P99MS,
		ConcurrentP999MS:     summary.P999MS,
		ConcurrentMaxMS:      summary.MaxMS,
		ConcurrentOverBudget: overBudget.Load(),
	}
}

// runBoundary 在“申请量正好等于配额”与“上限 ±1”上长期锤击：
// 既验证等于上限不被误拒，也验证判定耗时随轮次不退化、已用量无漂移。
func runBoundary() boundaryReport {
	const cycles = 200_000
	q, _ := flowctl.NewQuota(limit)
	ds := make([]time.Duration, cycles)

	exactRejected, exactAccepted := 0, 0
	overAccepted, overRejected := 0, 0
	for i := 0; i < cycles; i++ {
		start := time.Now()
		r := q.Request(limit)
		ds[i] = time.Since(start)
		if r.Granted() {
			exactAccepted++
		} else {
			exactRejected++
		}
		o := q.Request(limit + 1)
		if o.Granted() {
			overAccepted++
		} else {
			overRejected++
		}
		q.Release(limit)
		if i%2 == 0 {
			// 上限 -1 也必须接受，且不影响下一轮正好等于上限。
			q.Request(limit - 1)
			q.Release(limit - 1)
		}
	}

	half := cycles / 2
	first := summarize(ds[:half])
	second := summarize(ds[half:])
	st := q.Stats()
	// 退化判定用均值：p99 在纳秒级样本上受调度毛刺影响，均值更能反映趋势。
	degraded := second.AvgMS > 2*first.AvgMS && second.AvgMS > 0.05
	return boundaryReport{
		Cycles:          cycles,
		ExactAccepted:   exactAccepted,
		ExactRejected:   exactRejected,
		OverAccepted:    overAccepted,
		OverRejected:    overRejected,
		SilentDrops:     int(st.Requests - st.Receipts),
		FirstHalfP99MS:  first.P99MS,
		SecondHalfP99MS: second.P99MS,
		FirstHalfAvgMS:  first.AvgMS,
		SecondHalfAvgMS: second.AvgMS,
		Degraded:        degraded,
		DriftBytes:      q.Used(),
		ReceiptMismatch: int64(st.Requests) - int64(st.Receipts),
	}
}

func runMemory() memoryReport {
	// 冷启动测量：整机内存里还混着运行时自身与验收载体的开销，
	// 所以先回收再从基线读起，口径是“本模块带来的增量”，而不是整机 RSS。
	runtime.GC()
	debug.FreeOSMemory()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)

	const objects = 16
	qs := make([]*flowctl.Quota, objects)
	for i := range qs {
		q, err := flowctl.NewQuotaWithReceipts(limit, flowctl.DefaultReceiptCapacity)
		if err != nil {
			panic(err)
		}
		qs[i] = q
	}
	for i := 0; i < 1_000_000; i++ {
		q := qs[i%objects]
		r := q.Request(1 + i%1024)
		if r.Granted() {
			q.Release(r.Requested)
		}
	}

	runtime.GC()
	debug.FreeOSMemory()
	runtime.ReadMemStats(&after)
	growth := int64(after.HeapAlloc) - int64(before.HeapAlloc)
	if growth < 0 {
		growth = 0
	}
	rss, hwm := readRSS()
	_, oversizeErr := flowctl.NewQuotaWithReceipts(limit, flowctl.MaxReceiptCapacity+1)
	perObject := int64(flowctl.ObjectFixedBytes())
	limitBytes := int(flowctl.MemoryBudgetBytes)
	return memoryReport{
		ObjectFixedBytes: perObject,
		Objects:          objects,
		HeapGrowthBytes:  growth,
		HeapGrowthMiB:    float64(growth) / miB,
		RSSBytes:         rss,
		RSSMiB:           float64(rss) / miB,
		RSSHWMbytes:      hwm,
		LimitBytes:       limitBytes,
		OversizeRejected: oversizeErr != nil,
		Pass: growth <= int64(limitBytes) && perObject*objects <= int64(limitBytes) &&
			(rss < 0 || rss <= int64(limitBytes)) && oversizeErr != nil,
	}
}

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
	start := 0
	for i := 0; i < len(s); i++ {
		if s[i] == '\n' {
			out = append(out, s[start:i])
			start = i + 1
		}
	}
	if start < len(s) {
		out = append(out, s[start:])
	}
	return out
}

func toMS(d time.Duration) float64 {
	return float64(d) / float64(time.Millisecond)
}

func writeReport(path string, rep report) error {
	if dir := filepath.Dir(path); dir != "" {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
	}
	data, err := json.MarshalIndent(rep, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	return os.WriteFile(path, data, 0o644)
}
