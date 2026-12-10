// Command ordverify 是 internal/ordering 的验收程序。
//
// 它先构造一个与题面事故同规模的到达流（单分区 1200 次乱序），
// 用检测器统计乱序次数；再把同一到达流喂给 Sequencer，验证修复后：
//
//   - 分区内交付严格递增、乱序 0 次、错序处理 0 条；
//   - 分区内交付延迟 p99 ≤ 10ms；
//   - 自有缓冲内存 ≤ 64MiB；
//   - 跨分区并发时计数守恒；
//   - 序号跨 int32 边界并推进到 int64 上界，长期运行不退化。
//
// 任一门槛不满足则以非零状态退出；结果写入 reports/ordering/accept.json。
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
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"gonet/internal/model"
	"gonet/internal/ordering"
)

const miB = 1 << 20

type latencyReport struct {
	Samples int     `json:"samples"`
	AvgMS   float64 `json:"avgMs"`
	P50MS   float64 `json:"p50Ms"`
	P99MS   float64 `json:"p99Ms"`
	MaxMS   float64 `json:"maxMs"`
}

func summarize(ds []time.Duration) latencyReport {
	if len(ds) == 0 {
		return latencyReport{}
	}
	cp := append([]time.Duration(nil), ds...)
	sort.Slice(cp, func(i, j int) bool { return cp[i] < cp[j] })
	var sum time.Duration
	for _, d := range cp {
		sum += d
	}
	return latencyReport{
		Samples: len(cp),
		AvgMS:   float64(sum) / float64(len(cp)) / float64(time.Millisecond),
		P50MS:   float64(cp[len(cp)*50/100]) / float64(time.Millisecond),
		P99MS:   float64(cp[len(cp)*99/100]) / float64(time.Millisecond),
		MaxMS:   float64(cp[len(cp)-1]) / float64(time.Millisecond),
	}
}

// scenarioStream 构造一个恰好在模块自身口径下含 1200 次乱序的到达流。
//
// 前 1500 条排成 300 组、每组 5 条按降序到达（[5g+5..5g+1]），每组贡献
// 4 次相邻降序，合计 1200 次；组与组之间 5g+1 -> 5g+6 是升序，不引入额外
// 乱序。尾部 [1501..2000] 严格递增，与前一组末条 1496 相接也是升序。
//
// 题面另报告“300 条被下游按错误顺序处理”。到达轨迹未公开，无法在合成流
// 上精确复现该运营指标；本程序只如实统计此合成流上按到达顺序朴素处理时
// 的错序条数（见 naiveMisordered），不把它当作题面 300 的替代。
func scenarioStream() []ordering.Event {
	const (
		groups   = 300
		groupLen = 5
		groupsTo = groups * groupLen // 1500
		total    = 2000
	)
	evs := make([]ordering.Event, 0, total)
	for g := 0; g < groups; g++ {
		for k := groupLen - 1; k >= 0; k-- {
			evs = append(evs, ordering.Event{Seq: g*groupLen + k + 1})
		}
	}
	for seq := groupsTo + 1; seq <= total; seq++ {
		evs = append(evs, ordering.Event{Seq: seq})
	}
	return evs
}

// naiveMisordered 统计按到达顺序直接处理时，有多少条事件在它更小的
// 序号仍未处理前就被消费：即存在到达位置更靠后的 seq' < seq。
func naiveMisordered(evs []ordering.Event) int {
	pos := make([]int, len(evs)+1)
	for i, e := range evs {
		pos[e.Seq] = i
	}
	// prefixMinPos[s] 是 seq <= s 的事件中最早到达的位置。
	prefixMinPos := make([]int, len(pos))
	cur := math.MaxInt
	for s := 1; s < len(pos); s++ {
		if pos[s] < cur {
			cur = pos[s]
		}
		prefixMinPos[s] = cur
	}
	n := 0
	for i, e := range evs {
		if e.Seq > 1 && prefixMinPos[e.Seq-1] > i {
			n++
		}
	}
	return n
}

type incidentReport struct {
	Events              int           `json:"events"`
	ReordersDetected    int           `json:"reordersDetected"`
	NaiveMisordered     int           `json:"naiveMisordered"`
	Delivered           int           `json:"delivered"`
	DeliveredOutOfOrder int           `json:"deliveredOutOfOrder"`
	DeliveredMisordered int           `json:"deliveredMisordered"`
	Buffered            int64         `json:"buffered"`
	Rejected            int64         `json:"rejected"`
	Stale               int64         `json:"stale"`
	CountsExact         bool          `json:"countsExact"`
	Latency             latencyReport `json:"latency"`
}

func runIncident() (incidentReport, bool) {
	arrivals := scenarioStream()
	reorders := ordering.OutOfOrder(arrivals)

	sq, err := ordering.NewSequencer(ordering.Config{})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return incidentReport{}, false
	}

	produced := make([]time.Time, len(arrivals)+1)
	var delivered []ordering.Event
	var lat []time.Duration

	for _, e := range arrivals {
		produced[e.Seq] = time.Now()
		_, err := sq.PushAndDeliver(e, func(ev ordering.Event) {
			delivered = append(delivered, ev)
			lat = append(lat, time.Since(produced[ev.Seq]))
		})
		if err != nil && err != ordering.ErrStale {
			fmt.Fprintf(os.Stderr, "incident push seq=%d: %v\n", e.Seq, err)
			return incidentReport{}, false
		}
	}

	outOfOrder := ordering.OutOfOrder(delivered)
	misordered := 0
	for i, e := range delivered {
		if e.Seq != i+1 {
			misordered++
		}
	}
	st := sq.Stats()
	exact := st.Pushes == st.Delivered+st.Buffered+st.Stale+st.Rejected

	return incidentReport{
		Events:              len(arrivals),
		ReordersDetected:    reorders,
		NaiveMisordered:     naiveMisordered(arrivals),
		Delivered:           int(st.Delivered),
		DeliveredOutOfOrder: outOfOrder,
		DeliveredMisordered: misordered,
		Buffered:            st.Buffered,
		Rejected:            st.Rejected,
		Stale:               st.Stale,
		CountsExact:         exact,
		Latency:             summarize(lat),
	}, outOfOrder == 0 && misordered == 0 && exact && st.Delivered == int64(len(arrivals))
}

type concurrentReport struct {
	Partitions         int           `json:"partitions"`
	ProducersPerPart   int           `json:"producersPerPart"`
	EventsPerPartition int           `json:"eventsPerPartition"`
	Pushes             int64         `json:"pushes"`
	Delivered          int64         `json:"delivered"`
	Buffered           int64         `json:"buffered"`
	Stale              int64         `json:"stale"`
	Rejected           int64         `json:"rejected"`
	InvariantOK        bool          `json:"invariantOk"`
	OutOfOrder         int           `json:"outOfOrder"`
	Misordered         int           `json:"misordered"`
	Latency            latencyReport `json:"latency"`
}

// permuteWindow 在 [from,to) 内做窗口内随机交换，保持乱序程度有界。
func permuteWindow(seqs []int, from, to int, seed *uint64) {
	for j := to - 1; j > from; j-- {
		*seed = *seed*6364136223846793005 + 1442695040888963407
		idx := from + int(*seed>>33)%(j-from+1)
		seqs[j], seqs[idx] = seqs[idx], seqs[j]
	}
}

// runConcurrent 让每个分区各自有一个生产者，在窗口内打乱到达顺序；
// 所有分区并发投递，检验跨分区并发时计数守恒、每分区交付严格有序。
// 延迟按“事件到达生产者”到“按序交付”计，因此只包含本分区的乱序
// 缓冲等待，不掺入其他分区的调度抖动。
func runConcurrent(partitions, perPart, window int) (concurrentReport, bool) {
	sq, err := ordering.NewSequencer(ordering.Config{
		MaxPendingPerPartition: 2 * perPart,
		MaxPartitions:          partitions + 8,
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return concurrentReport{}, false
	}

	var wg sync.WaitGroup
	var pushErr atomic.Value
	var latMu sync.Mutex
	lat := make([]time.Duration, 0, partitions*perPart)
	deliveredSeqs := make([][]int, partitions)
	produced := make([][]time.Time, partitions)
	for p := range produced {
		produced[p] = make([]time.Time, perPart+1)
	}

	for p := 0; p < partitions; p++ {
		wg.Add(1)
		go func(p int) {
			defer wg.Done()
			seqs := make([]int, perPart)
			for i := range seqs {
				seqs[i] = i + 1
			}
			seed := uint64(p) + 1
			for i := 0; i < len(seqs); i += window {
				end := i + window
				if end > len(seqs) {
					end = len(seqs)
				}
				permuteWindow(seqs, i, end, &seed)
			}
			for _, seq := range seqs {
				produced[p][seq] = time.Now()
				_, err := sq.PushAndDeliver(ordering.Event{Seq: seq, Partition: p}, func(e ordering.Event) {
					deliveredSeqs[p] = append(deliveredSeqs[p], e.Seq)
					d := time.Since(produced[p][e.Seq])
					latMu.Lock()
					lat = append(lat, d)
					latMu.Unlock()
				})
				if err != nil && err != ordering.ErrStale {
					pushErr.Store(fmt.Errorf("partition %d seq %d: %w", p, seq, err))
					return
				}
			}
		}(p)
	}
	wg.Wait()

	outOfOrder, misordered := 0, 0
	for p := 0; p < partitions; p++ {
		seqs := deliveredSeqs[p]
		for i, seq := range seqs {
			if seq != i+1 {
				misordered++
			}
			if i > 0 && seq < seqs[i-1] {
				outOfOrder++
			}
		}
	}

	st := sq.Stats()
	rep := concurrentReport{
		Partitions:         partitions,
		ProducersPerPart:   1,
		EventsPerPartition: perPart,
		Pushes:             st.Pushes,
		Delivered:          st.Delivered,
		Buffered:           st.Buffered,
		Stale:              st.Stale,
		Rejected:           st.Rejected,
		InvariantOK:        st.Pushes == st.Delivered+st.Buffered+st.Stale+st.Rejected,
		OutOfOrder:         outOfOrder,
		Misordered:         misordered,
		Latency:            summarize(lat),
	}
	if err, _ := pushErr.Load().(error); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return rep, false
	}
	ok := st.Delivered == int64(partitions*perPart) &&
		st.Buffered == 0 && st.Rejected == 0 &&
		rep.InvariantOK && outOfOrder == 0 && misordered == 0
	return rep, ok
}

type boundaryReport struct {
	Partitions      int     `json:"partitions"`
	EventsPerPart   int     `json:"eventsPerPart"`
	StartSeq        int64   `json:"startSeq"`
	EndSeq          int64   `json:"endSeq"`
	CrossedInt32    bool    `json:"crossedInt32"`
	Delivered       int64   `json:"delivered"`
	OutOfOrder      int     `json:"outOfOrder"`
	ElapsedSec      float64 `json:"elapsedSec"`
	MaxSeqExhausted bool    `json:"maxSeqExhausted"`
}

func runBoundary(partitions, perPart int) (boundaryReport, bool) {
	start := int64(1)<<31 - int64(1)<<19 // 从 int32 符号位之前约 50 万条开始
	sq, err := ordering.NewSequencer(ordering.Config{
		MaxPendingPerPartition: 1 << 16,
		MaxPartitions:          partitions + 4,
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return boundaryReport{}, false
	}

	var ooo atomic.Int64
	var delivered atomic.Int64
	var wg sync.WaitGroup
	var last [64]atomic.Int64
	for p := 0; p < partitions; p++ {
		if err := sq.StartAt(p, int(start)); err != nil {
			fmt.Fprintln(os.Stderr, err)
			return boundaryReport{}, false
		}
		last[p].Store(start - 1)
		wg.Add(1)
		go func(p int) {
			defer wg.Done()
			for i := 0; i < perPart; i++ {
				seq := int64(i) + start
				if _, err := sq.PushAndDeliver(ordering.Event{Seq: int(seq), Partition: p}, func(e ordering.Event) {
					// 回调在分区锁内串行，同一分区不会并发进入此闭包。
					if int64(e.Seq) != last[p].Load()+1 {
						ooo.Add(1)
					}
					last[p].Store(int64(e.Seq))
					delivered.Add(1)
				}); err != nil && err != ordering.ErrStale {
					fmt.Fprintf(os.Stderr, "boundary p=%d seq=%d: %v\n", p, seq, err)
				}
			}
		}(p)
	}
	t0 := time.Now()
	wg.Wait()
	elapsed := time.Since(t0).Seconds()

	st := sq.Stats()
	if st.Delivered != int64(partitions*perPart) || st.Buffered != 0 || st.Rejected != 0 {
		fmt.Fprintf(os.Stderr, "boundary stats: %+v\n", st)
		return boundaryReport{}, false
	}

	// int64 上界：交付到尾号后耗尽，之后输入被拒绝而非回绕。
	sq2, _ := ordering.NewSequencer(ordering.Config{})
	const tail = 8
	if err := sq2.StartAt(0, int(math.MaxInt64-int64(tail)+1)); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return boundaryReport{}, false
	}
	exhaustedOK := true
	for seq := int64(math.MaxInt64 - int64(tail) + 1); ; seq++ {
		if _, err := sq2.Push(ordering.Event{Seq: int(seq)}); err != nil {
			exhaustedOK = false
			break
		}
		if seq == math.MaxInt64 {
			break
		}
	}
	if _, err := sq2.Push(ordering.Event{Seq: math.MaxInt64}); err != ordering.ErrStale {
		exhaustedOK = false
	}
	if _, ok := sq2.Next(0); ok {
		exhaustedOK = false
	}

	rep := boundaryReport{
		Partitions:      partitions,
		EventsPerPart:   perPart,
		StartSeq:        start,
		EndSeq:          start + int64(perPart) - 1,
		CrossedInt32:    start < 1<<31 && start+int64(perPart) > 1<<31,
		Delivered:       st.Delivered,
		OutOfOrder:      int(ooo.Load()),
		ElapsedSec:      elapsed,
		MaxSeqExhausted: exhaustedOK,
	}
	return rep, rep.OutOfOrder == 0 && rep.CrossedInt32 && rep.MaxSeqExhausted
}

type memoryReport struct {
	LimitBytes     int64   `json:"limitBytes"`
	LimitMiB       float64 `json:"limitMiB"`
	BufferedEvents int64   `json:"bufferedEvents"`
	AccountedBytes int64   `json:"accountedBytes"`
	AccountedMiB   float64 `json:"accountedMiB"`
	HeapGrowthMiB  float64 `json:"heapGrowthMiB"`
	RSSMiB         float64 `json:"rssMiB"`
	Pass           bool    `json:"pass"`
}

func rssMiB() float64 {
	data, err := os.ReadFile("/proc/self/statm")
	if err != nil {
		return 0
	}
	fields := strings.Fields(string(data))
	if len(fields) < 2 {
		return 0
	}
	pages, err := strconv.ParseInt(fields[1], 10, 64)
	if err != nil {
		return 0
	}
	return float64(pages*int64(os.Getpagesize())) / miB
}

func runMemory(partitions int) (memoryReport, bool) {
	sq, err := ordering.NewSequencer(ordering.Config{
		MaxPendingPerPartition: 1 << 26,
		MaxPartitions:          partitions,
		MaxBufferBytes:         ordering.MaxBufferBytes,
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		return memoryReport{}, false
	}

	var m0, m1 runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&m0)

	// 每个分区都留出 seq=1 的缺口，后续序号全部滞留，直到预算耗尽。
	var buffered int64
fill:
	for seq := 2; ; seq++ {
		for p := 0; p < partitions; p++ {
			_, err := sq.Push(ordering.Event{Seq: seq, Partition: p})
			if err == model.ErrFull {
				break fill
			}
			if err != nil {
				fmt.Fprintln(os.Stderr, err)
				return memoryReport{}, false
			}
			buffered++
		}
	}

	runtime.GC()
	runtime.ReadMemStats(&m1)

	growth := float64(int64(m1.HeapAlloc)-int64(m0.HeapAlloc)) / miB
	if growth < 0 {
		growth = 0
	}
	accounted := sq.BufferedBytes()
	rep := memoryReport{
		LimitBytes:     ordering.MaxBufferBytes,
		LimitMiB:       float64(ordering.MaxBufferBytes) / miB,
		BufferedEvents: buffered,
		AccountedBytes: accounted,
		AccountedMiB:   float64(accounted) / miB,
		HeapGrowthMiB:  growth,
		RSSMiB:         rssMiB(),
	}
	limit := float64(ordering.MaxBufferBytes) / miB
	// 门槛按模块自有记账内存与堆增量判定；RSS 含 Go 运行时开销，仅作参考上报。
	rep.Pass = accounted <= ordering.MaxBufferBytes && growth <= limit
	return rep, rep.Pass
}

type report struct {
	GeneratedAt string           `json:"generatedAt"`
	GoVersion   string           `json:"goVersion"`
	Scenario    map[string]any   `json:"scenario"`
	Config      map[string]any   `json:"config"`
	Incident    incidentReport   `json:"incident"`
	Concurrent  concurrentReport `json:"concurrent"`
	Boundary    boundaryReport   `json:"boundary"`
	Memory      memoryReport     `json:"memory"`
	Gates       map[string]bool  `json:"gates"`
	Pass        bool             `json:"pass"`
}

func main() {
	out := flag.String("report", "reports/ordering/accept.json", "输出 JSON 路径")
	flag.Parse()

	const (
		partitions = 16
		perPart    = 8192
		window     = 32
	)

	inc, incOK := runIncident()
	con, conOK := runConcurrent(partitions, perPart, window)
	bound, boundOK := runBoundary(8, 1<<20) // 每个分区推进 100 万条，越过 int32 边界
	mem, memOK := runMemory(partitions)

	gates := map[string]bool{
		"incident_1200_reorders_detected": inc.ReordersDetected == 1200,
		"partition_zero_out_of_order":     incOK && con.OutOfOrder == 0,
		"delivery_zero_misordered":        inc.DeliveredMisordered == 0 && con.Misordered == 0,
		"latency_p99_10ms":                inc.Latency.P99MS <= 10 && con.Latency.P99MS <= 10,
		"memory_64mib":                    memOK,
		"concurrency_counts":              conOK && con.InvariantOK && inc.CountsExact,
		"boundary_longrun":                boundOK,
	}
	pass := true
	for _, v := range gates {
		if !v {
			pass = false
		}
	}

	rep := report{
		GeneratedAt: time.Now().Format(time.RFC3339),
		GoVersion:   runtime.Version(),
		Scenario: map[string]any{
			"reportedReorders":      1200,
			"reportedMisordered":    300,
			"reportedLatencyFromMs": 3,
			"reportedLatencyToMs":   120,
			"latencyTargetMs":       10,
			"memoryTargetMiB":       64,
			"note":                  "题面事故数字作为对照背景；下表为修复后实测。",
		},
		Config: map[string]any{
			"partitions":            partitions,
			"eventsPerPartition":    perPart,
			"reorderWindow":         window,
			"latencyGateMS":         10,
			"memLimitMiB":           64,
			"boundaryPartitions":    8,
			"boundaryEventsPerPart": 1 << 20,
		},
		Incident:   inc,
		Concurrent: con,
		Boundary:   bound,
		Memory:     mem,
		Gates:      gates,
		Pass:       pass,
	}

	data, err := json.MarshalIndent(rep, "", "  ")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	if err := os.MkdirAll(filepath.Dir(*out), 0o755); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	if err := os.WriteFile(*out, append(data, '\n'), 0o644); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	fmt.Println(string(data))
	if !pass {
		os.Exit(1)
	}
}
