// Command cgmem 是 internal/cgroup 内存限额强制的端到端验收与压测工具。
//
// 它按事故数字（512MiB 限额、约 1.2GB 尝试量、3 次 OOM、8s 生效滞后）
// 重演失控场景，并逐项核对验收口径：
//
//	限额生效偏差 ≤ 5%、OOM = 0、生效延迟 ≤ 1s、
//	统计快照自洽、并发计数精确、限额边界长期运行不退化。
//
// 全部达标退出码为 0，任一不达标退出码为 1。
//
// 用法：
//
//	go run ./cmd/cgmem                 # 默认事故参数（纯计数准入，不真实占内存）
//	go run ./cmd/cgmem -real-mb 32     # 额外做 32MiB 真实分配演练
//	go run ./cmd/cgmem -soak 200000    # 调整边界浸泡轮数
package main

import (
	"errors"
	"flag"
	"fmt"
	"os"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"gonet/internal/cgroup"
)

type check struct {
	name   string
	ok     bool
	detail string
}

func main() {
	limitMB := flag.Int("limit-mb", cgroup.DefaultLimitMB, "名义内存限额（MiB）")
	attemptMB := flag.Int("attempt-mb", int(cgroup.IncidentAttemptMB), "事故重演总尝试量（MiB）")
	workers := flag.Int("workers", 8, "事故重演并发 worker 数")
	soakRounds := flag.Int("soak", 100000, "边界浸泡轮数")
	concRounds := flag.Int("conc-rounds", 2000, "并发计数 drill 每 worker 轮数")
	realMB := flag.Int("real-mb", 0, ">0 时额外执行真实分配演练的限额（MiB）；0 跳过")
	flag.Parse()

	fmt.Printf("cgmem 内存限额验收  go=%s  cpus=%d  时间=%s\n",
		runtime.Version(), runtime.NumCPU(), time.Now().Format("2006-01-02 15:04:05"))
	if rss, err := cgroup.RSSBytes(); err == nil {
		fmt.Printf("进程基线 RSS=%dMiB\n", rss/cgroup.BytesPerMB)
	}
	fmt.Println("----------------------------------------------------------------------")

	var checks []check
	add := func(name string, ok bool, format string, args ...any) {
		checks = append(checks, check{name: name, ok: ok, detail: fmt.Sprintf(format, args...)})
	}

	// ---------- 场景 1：事故重演（并发申请 1.2GB，限额 512MB） ----------
	{
		q := cgroup.NewDefaultQuota() // 固定使用题目 512MB 口径
		if *limitMB != cgroup.DefaultLimitMB {
			if q2, err := cgroup.NewMemoryQuota(*limitMB); err == nil {
				q = q2
			}
		}
		const chunkMB = 10
		totalChunks := *attemptMB / chunkMB
		if totalChunks <= 0 {
			totalChunks = 1
		}
		wantAttemptBytes := int64(totalChunks) * chunkMB * cgroup.BytesPerMB

		var badSnapshot atomic.Int32
		var checkerWg sync.WaitGroup
		stop := make(chan struct{})
		checkerWg.Add(1)
		go func() {
			defer checkerWg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				s := q.Stats()
				if s.UsedBytes+s.AvailableBytes != s.HardLimitBytes ||
					s.AcquiredBytes-s.ReleasedBytes != s.UsedBytes ||
					s.PeakBytes > s.HardLimitBytes {
					badSnapshot.Store(1)
					return
				}
				time.Sleep(50 * time.Microsecond)
			}
		}()

		var (
			attempted atomic.Int64
			granted   atomic.Int64
			rejected  atomic.Int64
			maxLatNS  atomic.Int64
		)
		var wg sync.WaitGroup
		for w := 0; w < *workers; w++ {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				for i := id; i < totalChunks; i += *workers { // 轮询分配块给 worker
					n := int64(chunkMB) * cgroup.BytesPerMB
					attempted.Add(n)
					start := time.Now()
					err := q.Acquire(n)
					if d := time.Since(start).Nanoseconds(); d > maxLatNS.Load() {
						maxLatNS.Store(d)
					}
					switch {
					case err == nil:
						granted.Add(n)
					case errors.Is(err, cgroup.ErrQuotaExceeded):
						rejected.Add(1)
					default:
						fmt.Fprintf(os.Stderr, "意外错误：%v\n", err)
						os.Exit(2)
					}
				}
			}(w)
		}
		wg.Wait()
		close(stop)
		checkerWg.Wait()

		s := q.Stats()
		dev := mathAbs(s.Deviation())
		maxLat := time.Duration(maxLatNS.Load())
		ok := badSnapshot.Load() == 0 &&
			s.PeakBytes <= s.LimitBytes &&
			dev <= cgroup.MaxDeviation &&
			s.OOMEvents == 0 &&
			maxLat <= cgroup.EnforcementLatencyBudget &&
			s.AcquiredBytes == granted.Load() &&
			attempted.Load() == wantAttemptBytes
		add("事故重演/偏差≤5%", ok,
			"尝试 %.0fMiB，准入峰值 %dMiB（限额 %dMiB，偏差 %.3f%%），拒绝 %d 块",
			float64(attempted.Load())/float64(cgroup.BytesPerMB),
			s.PeakBytes/cgroup.BytesPerMB, s.LimitBytes/cgroup.BytesPerMB,
			s.Deviation()*100, rejected.Load())
		add("OOM=0/生效延迟≤1s/统计一致",
			s.OOMEvents == 0 && maxLat <= cgroup.EnforcementLatencyBudget && badSnapshot.Load() == 0,
			"OOM=%d，最大单次生效延迟=%v（预算 %v），快照校验=%s，计数差=%d",
			s.OOMEvents, maxLat, cgroup.EnforcementLatencyBudget,
			ternary(badSnapshot.Load() == 0, "通过", "破坏"),
			s.AcquiredBytes-granted.Load())
	}

	// ---------- 场景 2：高并发申请计数正确性 ----------
	{
		const limitMB = 16
		q, err := cgroup.NewMemoryQuota(limitMB)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(2)
		}
		const workers = 16
		chunks := []int64{cgroup.BytesPerMB, 2 * cgroup.BytesPerMB, 3 * cgroup.BytesPerMB, 4 * cgroup.BytesPerMB}
		var successBytes, successCount, rejectCount atomic.Int64
		var wg sync.WaitGroup
		start := time.Now()
		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				for i := 0; i < *concRounds; i++ {
					n := chunks[(id*3+i)%len(chunks)]
					if err := q.Acquire(n); err == nil {
						successCount.Add(1)
						successBytes.Add(n)
						if err := q.Release(n); err != nil {
							fmt.Fprintf(os.Stderr, "配对归还失败：%v\n", err)
							os.Exit(2)
						}
					} else if errors.Is(err, cgroup.ErrQuotaExceeded) {
						rejectCount.Add(1)
					} else {
						fmt.Fprintf(os.Stderr, "意外错误：%v\n", err)
						os.Exit(2)
					}
				}
			}(w)
		}
		wg.Wait()
		elapsed := time.Since(start)
		s := q.Stats()
		ok := s.UsedBytes == 0 &&
			s.AcquiredBytes == successBytes.Load() &&
			s.ReleasedBytes == successBytes.Load() &&
			s.AcquireCalls == successCount.Load() &&
			s.ReleaseCalls == successCount.Load() &&
			s.RejectCalls == rejectCount.Load()
		add("并发申请计数正确", ok,
			"%d worker × %d 轮，成功 %d 次/%dMiB，拒绝 %d 次，耗时 %s；结束 used=%d",
			workers, *concRounds, successCount.Load(), successBytes.Load()/cgroup.BytesPerMB,
			rejectCount.Load(), elapsed, s.UsedBytes)
	}

	// ---------- 场景 3：限额边界长期浸泡不退化 ----------
	{
		const limitMB = 64
		q, err := cgroup.NewMemoryQuota(limitMB)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(2)
		}
		chunk := cgroup.BytesPerMB
		for i := 0; i < limitMB; i++ {
			if err := q.Acquire(chunk); err != nil {
				fmt.Fprintln(os.Stderr, err)
				os.Exit(2)
			}
		}
		const window = 1000
		early := make([]time.Duration, 0, window)
		late := make([]time.Duration, 0, window)
		var maxReject time.Duration
		runtime.GC()
		var memBefore runtime.MemStats
		runtime.ReadMemStats(&memBefore)
		gBefore := runtime.NumGoroutine()
		start := time.Now()
		for i := 0; i < *soakRounds; i++ {
			t0 := time.Now()
			if err := q.Acquire(1); !errors.Is(err, cgroup.ErrQuotaExceeded) {
				fmt.Fprintf(os.Stderr, "浸泡轮 %d 边界拒绝异常：%v\n", i, err)
				os.Exit(2)
			}
			d := time.Since(t0)
			if d > maxReject {
				maxReject = d
			}
			if i < window {
				early = append(early, d)
			}
			if i >= *soakRounds-window {
				late = append(late, d)
			}
			if err := q.Release(chunk); err != nil {
				fmt.Fprintln(os.Stderr, err)
				os.Exit(2)
			}
			if err := q.Acquire(chunk); err != nil {
				fmt.Fprintln(os.Stderr, err)
				os.Exit(2)
			}
		}
		elapsed := time.Since(start)
		sortDurations(early)
		sortDurations(late)
		earlyMed, lateMed := early[window/2], late[window/2]
		s := q.Stats()
		// 排空
		for i := 0; i < limitMB; i++ {
			_ = q.Release(chunk)
		}
		runtime.GC()
		var memAfter runtime.MemStats
		runtime.ReadMemStats(&memAfter)
		gAfter := runtime.NumGoroutine()
		heapGrowth := int64(memAfter.HeapAlloc) - int64(memBefore.HeapAlloc)
		if heapGrowth < 0 {
			heapGrowth = 0
		}
		countOK := s.AcquireCalls == int64(limitMB+*soakRounds) &&
			s.ReleaseCalls == int64(*soakRounds) &&
			s.RejectCalls == int64(*soakRounds) &&
			s.UsedBytes == mib(limitMB)
		ok := countOK && maxReject <= cgroup.EnforcementLatencyBudget &&
			lateMed < 10*time.Millisecond &&
			lateMed <= earlyMed*20+100*time.Microsecond &&
			heapGrowth < 4<<20 && gAfter <= gBefore+2
		add("边界长期运行不退化", ok,
			"%d 轮耗时 %s；拒绝中位 首=%v 末=%v max=%v；计数精确=%v；堆增长=%dKiB；goroutine %d→%d",
			*soakRounds, elapsed, earlyMed, lateMed, maxReject, countOK,
			heapGrowth/1024, gBefore, gAfter)
	}

	// ---------- 场景 4（可选）：真实分配演练 ----------
	if *realMB > 0 {
		q, err := cgroup.NewMemoryQuota(*realMB)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(2)
		}
		a := cgroup.NewAllocator(q)
		chunkMB := 4
		nChunks := (*realMB * 3 / 4) / chunkMB // 占用 75% 左右
		blocks := make([][]byte, 0, nChunks)
		for i := 0; i < nChunks; i++ {
			b, err := a.Alloc(chunkMB << 20)
			if err != nil {
				fmt.Fprintf(os.Stderr, "真实分配失败：%v\n", err)
				os.Exit(2)
			}
			for p := 0; p < len(b); p += 4096 {
				b[p] = 1
			}
			blocks = append(blocks, b)
		}
		usedAfterAlloc := q.Stats().UsedBytes
		_, overErr := a.Alloc(*realMB << 20) // 再申请整整一个限额，必然越界
		rss, rssErr := cgroup.RSSBytes()
		for _, b := range blocks {
			if err := a.Free(b); err != nil {
				fmt.Fprintln(os.Stderr, err)
				os.Exit(2)
			}
		}
		s := q.Stats()
		ok := errors.Is(overErr, cgroup.ErrQuotaExceeded) &&
			s.OOMEvents == 0 && s.UsedBytes == 0
		rssDetail := "RSS 不可读"
		if rssErr == nil {
			rssDetail = fmt.Sprintf("RSS=%dMiB", rss/cgroup.BytesPerMB)
		}
		add("真实分配/OOM 防护", ok,
			"限额 %dMiB，真实持有 %dMiB；越界分配被拒=%v；%s；释放后 used=%d",
			*realMB, usedAfterAlloc/cgroup.BytesPerMB,
			errors.Is(overErr, cgroup.ErrQuotaExceeded), rssDetail, s.UsedBytes)
	}

	// ---------- 汇总 ----------
	fmt.Println("----------------------------------------------------------------------")
	failed := 0
	for _, c := range checks {
		mark := "PASS"
		if !c.ok {
			mark = "FAIL"
			failed++
		}
		fmt.Printf("[%s] %-26s %s\n", mark, c.name, c.detail)
	}
	fmt.Println("----------------------------------------------------------------------")
	if failed == 0 {
		fmt.Printf("结论：全部 %d 项验收通过（偏差≤5%%、OOM=0、延迟≤1s、统计一致、并发正确、边界不退化）\n", len(checks))
		return
	}
	fmt.Printf("结论：%d/%d 项未达标\n", failed, len(checks))
	os.Exit(1)
}

func mib(n int) int64 { return int64(n) * cgroup.BytesPerMB }

func mathAbs(f float64) float64 {
	if f < 0 {
		return -f
	}
	return f
}

func ternary(cond bool, a, b string) string {
	if cond {
		return a
	}
	return b
}

func sortDurations(ds []time.Duration) {
	sort.Slice(ds, func(i, j int) bool { return ds[i] < ds[j] })
}
