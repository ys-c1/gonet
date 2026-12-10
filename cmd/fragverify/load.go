package main

import (
	"bytes"
	"fmt"
	"math/rand"
	"os"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"gonet/internal/fragment"
)

const miB = 1 << 20

// concurrencyReport 是多 worker 并发重组同一 Reassembler 的计数证据。
type concurrencyReport struct {
	Workers        int   `json:"workers"`
	PerWorker      int   `json:"perWorker"`
	Messages       int64 `json:"messages"`
	CallerOK       int64 `json:"callerOk"`
	CallerBad      int64 `json:"callerBad"`
	StatsCompleted int64 `json:"statsCompleted"`
	StatsFailed    int64 `json:"statsFailed"`
	ActiveSessions int   `json:"activeSessions"`
	BytesHeld      int64 `json:"bytesHeld"`
	FragIn         int64 `json:"fragmentsIn"`
	FragMerged     int64 `json:"fragmentsMerged"`
	FragDup        int64 `json:"fragmentsDuplicate"`
	FragRejected   int64 `json:"fragmentsRejected"`
	IdentityOK     bool  `json:"identityOk"`
	CountsExact    bool  `json:"countsExact"`
}

func runConcurrency(workers, perWorker int) *concurrencyReport {
	r := fragment.New()
	total := int64(workers * perWorker)
	var wg sync.WaitGroup
	var callerOK, callerBad atomic.Int64
	var stopReader atomic.Bool
	readerDone := make(chan struct{})
	go func() {
		defer close(readerDone)
		for !stopReader.Load() {
			_ = r.Stats()
		}
	}()

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			rng := newRand(int64(777 + w))
			for j := 0; j < perWorker; j++ {
				id := uint64(w*100000 + j + 1)
				size := 1 + rng.Intn(12000)
				payload := vPatternPayload(int64(id), size)
				dfs, err := fragment.SplitPayload(payload, fragment.MTU)
				if err != nil {
					callerBad.Add(1)
					continue
				}
				ps := fragment.PacketsFromDataFrags(id, size, dfs)
				vShuffle(ps, rng.Int63())
				var msg *fragment.Message
				for _, p := range ps {
					m, err := r.Accept(p)
					if err != nil {
						callerBad.Add(1)
						break
					}
					if m != nil {
						msg = m
					}
				}
				if msg == nil || !bytes.Equal(msg.Data, payload) {
					callerBad.Add(1)
					continue
				}
				callerOK.Add(1)
			}
		}(w)
	}
	wg.Wait()
	stopReader.Store(true)
	<-readerDone

	st := r.Stats()
	rep := &concurrencyReport{
		Workers: workers, PerWorker: perWorker, Messages: total,
		CallerOK: callerOK.Load(), CallerBad: callerBad.Load(),
		StatsCompleted: st.Completed, StatsFailed: st.Failed,
		ActiveSessions: st.ActiveSessions, BytesHeld: st.BytesHeld,
		FragIn: st.FragmentsIn, FragMerged: st.FragmentsMerged,
		FragDup: st.FragmentsDuplicate, FragRejected: st.FragmentsRejected,
		IdentityOK: st.FragmentsIn == st.FragmentsMerged+st.FragmentsDuplicate+st.FragmentsRejected,
	}
	rep.CountsExact = rep.CallerOK == total && rep.CallerBad == 0 &&
		rep.StatsCompleted == total && rep.StatsFailed == 0 &&
		rep.ActiveSessions == 0 && rep.BytesHeld == 0 && rep.IdentityOK
	return rep
}

// soakReport 是“分片数=最大边界”顺序长稳循环的退化/计数证据。
type soakReport struct {
	Mode             string  `json:"mode"`
	Cycles           int64   `json:"cycles"`
	MaxFragments     int     `json:"maxFragments"`
	MaxMessageBytes  int     `json:"maxMessageBytes"`
	Completed        int64   `json:"completed"`
	Failed           int64   `json:"failed"`
	ContentWrong     int64   `json:"contentWrong"`
	ActiveSessions   int     `json:"activeSessions"`
	BytesHeld        int64   `json:"bytesHeld"`
	PeakBytes        int64   `json:"peakBytes"`
	FirstMedianMS    float64 `json:"firstWindowMedianMs"`
	LastMedianMS     float64 `json:"lastWindowMedianMs"`
	LastP95MS        float64 `json:"lastWindowP95Ms"`
	DegradationRatio float64 `json:"degradationRatio"`
	NoDegradation    bool    `json:"noDegradation"`
}

func runBoundarySequential(cycles, maxFrags int) *soakReport {
	cfg := fragment.DefaultConfig()
	cfg.MaxFragments = maxFrags
	cfg.MaxMessageSize = maxFrags * fragment.MTU
	r := fragment.NewWithConfig(cfg)

	firstWin := make([]time.Duration, 0, 100)
	lastWin := make([]time.Duration, 0, 100)
	var contentWrong int64
	for c := 0; c < cycles; c++ {
		payload := vPatternPayload(int64(c+1), maxFrags*fragment.MTU)
		dfs, err := fragment.SplitPayload(payload, fragment.MTU)
		if err != nil {
			panic(err)
		}
		ps := fragment.PacketsFromDataFrags(uint64(c+1), len(payload), dfs)
		vShuffle(ps, int64(c+1))

		start := time.Now()
		var msg *fragment.Message
		for _, p := range ps {
			m, err := r.Accept(p)
			if err != nil {
				panic(fmt.Sprintf("boundary cycle %d: %v", c, err))
			}
			if m != nil {
				msg = m
			}
		}
		d := time.Since(start)
		if c < 100 {
			firstWin = append(firstWin, d)
		}
		if c >= cycles-100 {
			lastWin = append(lastWin, d)
		}
		if msg == nil || !bytes.Equal(msg.Data, payload) {
			contentWrong++
		}
	}
	st := r.Stats()
	firstMed := medianDur(firstWin)
	lastDurs := append([]time.Duration(nil), lastWin...)
	sort.Slice(lastDurs, func(i, j int) bool { return lastDurs[i] < lastDurs[j] })
	lastMed := medianDur(lastWin)
	lastP95 := lastDurs[int(float64(len(lastDurs))*0.95+0.999999)-1]
	if lastP95 < 0 {
		lastP95 = lastDurs[0]
	}
	ratio := 0.0
	if firstMed > 0 {
		ratio = float64(lastMed) / float64(firstMed)
	}
	rep := &soakReport{
		Mode: "sequential-max-fragments", Cycles: int64(cycles), MaxFragments: maxFrags,
		MaxMessageBytes: maxFrags * fragment.MTU,
		Completed:       st.Completed, Failed: st.Failed, ContentWrong: contentWrong,
		ActiveSessions: st.ActiveSessions, BytesHeld: st.BytesHeld, PeakBytes: st.PeakBytes,
		FirstMedianMS: ms(firstMed), LastMedianMS: ms(lastMed), LastP95MS: ms(lastP95),
		DegradationRatio: ratio,
	}
	rep.NoDegradation = st.Completed == int64(cycles) && st.Failed == 0 && contentWrong == 0 &&
		st.ActiveSessions == 0 && st.BytesHeld == 0 && st.PeakBytes == int64(maxFrags*fragment.MTU) &&
		ratio <= 2.0 && rep.LastP95MS <= 5.0
	return rep
}

// concBoundaryReport 是多 worker 同时打满最大分片边界的长稳证据。
type concBoundaryReport struct {
	Workers        int   `json:"workers"`
	PerWorker      int   `json:"perWorker"`
	Messages       int64 `json:"messages"`
	MaxFragments   int   `json:"maxFragments"`
	Completed      int64 `json:"completed"`
	Failed         int64 `json:"failed"`
	ContentWrong   int64 `json:"contentWrong"`
	ActiveSessions int   `json:"activeSessions"`
	BytesHeld      int64 `json:"bytesHeld"`
	CountsExact    bool  `json:"countsExact"`
}

func runBoundaryConcurrent(workers, perWorker, maxFrags int) *concBoundaryReport {
	cfg := fragment.DefaultConfig()
	cfg.MaxFragments = maxFrags
	cfg.MaxMessageSize = maxFrags * fragment.MTU
	r := fragment.NewWithConfig(cfg)
	total := int64(workers * perWorker)
	var wg sync.WaitGroup
	var completed, wrong atomic.Int64
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			rng := newRand(int64(4242 + w))
			for c := 0; c < perWorker; c++ {
				id := uint64(w*100000 + c + 1)
				payload := vPatternPayload(int64(id), maxFrags*fragment.MTU)
				dfs, err := fragment.SplitPayload(payload, fragment.MTU)
				if err != nil {
					panic(err)
				}
				ps := fragment.PacketsFromDataFrags(id, len(payload), dfs)
				vShuffle(ps, rng.Int63())
				var msg *fragment.Message
				for _, p := range ps {
					m, err := r.Accept(p)
					if err != nil {
						panic(fmt.Sprintf("concurrent boundary w=%d c=%d: %v", w, c, err))
					}
					if m != nil {
						msg = m
					}
				}
				if msg == nil || !bytes.Equal(msg.Data, payload) {
					wrong.Add(1)
					continue
				}
				completed.Add(1)
			}
		}(w)
	}
	wg.Wait()
	st := r.Stats()
	rep := &concBoundaryReport{
		Workers: workers, PerWorker: perWorker, Messages: total, MaxFragments: maxFrags,
		Completed: st.Completed, Failed: st.Failed, ContentWrong: wrong.Load(),
		ActiveSessions: st.ActiveSessions, BytesHeld: st.BytesHeld,
	}
	rep.CountsExact = completed.Load() == total && st.Completed == total && st.Failed == 0 &&
		wrong.Load() == 0 && st.ActiveSessions == 0 && st.BytesHeld == 0
	return rep
}

// evictionReport 是最大分片边界上不完整会话 TTL 清扫的千轮证据。
type evictionReport struct {
	Cycles          int64   `json:"cycles"`
	MaxFragments    int     `json:"maxFragments"`
	TimeoutFailures int64   `json:"timeoutFailures"`
	Failed          int64   `json:"failed"`
	ActiveSessions  int     `json:"activeSessions"`
	BytesHeld       int64   `json:"bytesHeld"`
	HeapBeforeMiB   float64 `json:"heapBeforeMiB"`
	HeapAfterMiB    float64 `json:"heapAfterMiB"`
	HeapGrowthMiB   float64 `json:"heapGrowthMiB"`
	Clean           bool    `json:"clean"`
}

func runEvictionSoak(cycles, maxFrags int) *evictionReport {
	cfg := fragment.DefaultConfig()
	cfg.TTL = time.Second
	r := fragment.NewWithConfig(cfg)

	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)

	for c := 0; c < cycles; c++ {
		payload := vPatternPayload(int64(c+999), maxFrags*fragment.MTU)
		dfs, _ := fragment.SplitPayload(payload, fragment.MTU)
		ps := fragment.PacketsFromDataFrags(uint64(c+1), len(payload), dfs)
		ps = ps[:len(ps)-1] // 缺最后一片：最大边界上的不完整会话
		for _, p := range ps {
			if _, err := r.Accept(p); err != nil {
				panic(err)
			}
		}
		ex := r.Expire(time.Now().Add(2 * time.Second))
		if len(ex) != 1 || fragment.AsReasmError(ex[0].Err).Kind != fragment.KindTimeout {
			panic(fmt.Sprintf("eviction cycle %d 异常: %v", c, ex))
		}
	}

	runtime.GC()
	var after runtime.MemStats
	runtime.ReadMemStats(&after)
	st := r.Stats()
	rep := &evictionReport{
		Cycles: int64(cycles), MaxFragments: maxFrags,
		TimeoutFailures: st.FailTimeout, Failed: st.Failed,
		ActiveSessions: st.ActiveSessions, BytesHeld: st.BytesHeld,
		HeapBeforeMiB: float64(before.HeapAlloc) / miB,
		HeapAfterMiB:  float64(after.HeapAlloc) / miB,
		HeapGrowthMiB: float64(int64(after.HeapAlloc)-int64(before.HeapAlloc)) / miB,
	}
	rep.Clean = st.FailTimeout == int64(cycles) && st.Failed == int64(cycles) &&
		st.ActiveSessions == 0 && st.BytesHeld == 0 && rep.HeapGrowthMiB <= 8
	return rep
}

// memoryReport 同时给出题目 100 报文负载下的进程内存口径，
// 以及 32MiB 硬预算的强制上限实验。
type memoryReport struct {
	LimitMiB             int     `json:"limitMiB"`
	WorkloadHeapAllocMiB float64 `json:"workloadHeapAllocMiB"`
	RSSMiB               float64 `json:"rssMiB"`
	RSSHWM               float64 `json:"rssHwmMiB"`
	PressureSessions     int     `json:"pressureSessions"`
	PressurePeakBytes    int64   `json:"pressurePeakBytes"`
	PressureHeldBytes    int64   `json:"pressureHeldBytes"`
	LimitEnforced        bool    `json:"limitEnforced"`
	Pass                 bool    `json:"pass"`
}

func measureMemory(limitMiB int) *memoryReport {
	runtime.GC()
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	rss, hwm := readRSS()

	// 硬预算实验：在 limitMiB 预算内放满 1MiB 预分配会话，第 limitMiB+1 个必须被拒。
	limitBytes := int64(limitMiB) * miB
	cfg := fragment.DefaultConfig()
	cfg.MaxMemoryBytes = limitBytes
	cfg.MaxMessageSize = 1 << 20
	r := fragment.NewWithConfig(cfg)
	sessions := limitMiB // 每个会话声明并预占 1MiB
	for i := 0; i < sessions; i++ {
		p := fragment.Packet{
			MsgID: uint64(i + 1), TotalLen: miB, Off: 0,
			Data: make([]byte, 1500), Sum: 0x12345678,
		}
		if _, err := r.Accept(p); err != nil {
			panic(fmt.Sprintf("memory pressure session %d: %v", i, err))
		}
	}
	st := r.Stats()
	_, err := r.Accept(fragment.Packet{
		MsgID: uint64(sessions + 1), TotalLen: miB, Off: 0,
		Data: make([]byte, 1500), Sum: 1,
	})
	limitEnforced := false
	if re := fragment.AsReasmError(err); re != nil && re.Kind == fragment.KindMemoryLimit {
		limitEnforced = true
	}
	r.Flush()

	rep := &memoryReport{
		LimitMiB:             limitMiB,
		WorkloadHeapAllocMiB: float64(ms.HeapAlloc) / miB,
		RSSMiB:               float64(rss) / miB,
		RSSHWM:               float64(hwm) / miB,
		PressureSessions:     sessions,
		PressurePeakBytes:    st.PeakBytes,
		PressureHeldBytes:    st.BytesHeld,
		LimitEnforced:        limitEnforced,
	}
	rep.Pass = rep.PressurePeakBytes <= limitBytes && limitEnforced &&
		int64(ms.HeapAlloc) <= limitBytes
	return rep
}

// readRSS 从 /proc/self/status 读取 VmRSS 与 VmHWM（字节）。
func readRSS() (rss, hwm int64) {
	data, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return -1, -1
	}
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

func medianDur(ds []time.Duration) time.Duration {
	if len(ds) == 0 {
		return 0
	}
	cp := append([]time.Duration(nil), ds...)
	sort.Slice(cp, func(i, j int) bool { return cp[i] < cp[j] })
	return cp[len(cp)/2]
}

// newRand 包一层，避免每个调用点都写 rand.New。
func newRand(seed int64) *rand.Rand { return rand.New(rand.NewSource(seed)) }
