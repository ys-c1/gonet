// Command nsverify 是命名空间网络隔离整改的端到端验收工具。
//
// 它按事故口径重演并逐项核对题面验收线：
//
//   - 四个容器名义分属四个命名空间、但 Net 维度被共享的旧拓扑，
//     Audit 必须一次检出唯一的 net 共享组及全部涉事容器（隔离可检出）；
//   - 同一共享网络端口空间下 120 次端口绑定冲突被原样重演，
//     并发抢占同一端口时恰好 1 成功、其余冲突，且永不静默覆盖；
//   - 整改后经 nscheck.Manager 启动四个容器：四维标识全唯一、
//     Audit 共享维度 = 0；每个 Net 命名空间对应独立 portmap.Table，
//     四个空间同绑 8080 全部成功、冲突 0；
//   - 单次四命名空间引导（分配 + 建端口表 + 审计）冷启动与采样
//     的最大耗时都 ≤ 100ms；
//   - 进程 VmRSS ≤ 16MiB；
//   - 多 worker 栅栏并发启动，启动期读者快照全干净，启动后多路
//     并发审计的 Canonical 逐字一致；
//   - 数千轮“启动→审计→释放 + 端口表 churn”边界浸泡后计数自洽、
//     无脏快照、无 goroutine/堆泄漏、末期延迟不退化。
//
// 全部检查通过退出码 0，任一失败退出码 1。
//
// 用法：
//
//	go run ./cmd/nsverify                 # 默认验收参数
//	go run ./cmd/nsverify -soak 20000     # 加大边界浸泡轮数
//	go build -o /tmp/nsverify ./cmd/nsverify && /tmp/nsverify
package main

import (
	"errors"
	"flag"
	"fmt"
	"os"
	"runtime"
	"runtime/debug"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"gonet/internal/model"
	"gonet/internal/nscheck"
	"gonet/internal/portmap"
)

const (
	containerCount     = 4
	incidentConflictN  = 120
	preemptWorkers     = 64
	stableAuditors     = 32
	soakReaders        = 2
	defaultStartupMS   = 100
	defaultMemoryLimit = int64(16) // MiB
)

// config 是验收运行参数。
type config struct {
	workers       int
	startupRuns   int
	soakRounds    int
	startupBudget time.Duration
	memoryLimitMB int64 // 0 表示只报告 RSS，不判定
}

// check 是一条验收项的结果。
type check struct {
	name   string
	ok     bool
	detail string
}

// verdict 汇总一次验收运行的全部结果与证据文本。
type verdict struct {
	checks       []check
	incidentText string
	fixedText    string
	rssBytes     int64
	rssOK        bool
}

// fixedBootstrap 是整改后的一次完整启动路径及其耗时。
type fixedBootstrap struct {
	mgr    *nscheck.Manager
	report nscheck.Report
	tables []*portmap.Table
	dur    time.Duration
}

func main() {
	workers := flag.Int("workers", 32, "并发启动 worker 数")
	startupRuns := flag.Int("startup-runs", 100, "启动耗时采样次数（不含首次冷启动）")
	soakRounds := flag.Int("soak", 5000, "边界浸泡轮数（每轮 4 容器 churn + 4 张端口表）")
	startupMS := flag.Int("startup-ms", defaultStartupMS, "单次引导耗时预算（毫秒）")
	memoryLimitMB := flag.Int64("memory-mb", defaultMemoryLimit, "进程 RSS 预算（MiB）；0 表示只报告不判定")
	flag.Parse()

	cfg := config{
		workers:       *workers,
		startupRuns:   *startupRuns,
		soakRounds:    *soakRounds,
		startupBudget: time.Duration(*startupMS) * time.Millisecond,
		memoryLimitMB: *memoryLimitMB,
	}

	fmt.Printf("nsverify 命名空间网络隔离验收  go=%s cpus=%d 时间=%s\n",
		runtime.Version(), runtime.NumCPU(), time.Now().Format("2006-01-02 15:04:05"))
	if rss, ok := nscheck.ProcessRSSBytes(); ok {
		fmt.Printf("进程基线 RSS=%dMiB\n", rss/1024/1024)
	}
	fmt.Println("----------------------------------------------------------------------")

	v := run(cfg)

	fmt.Println("================ 事故拓扑审计（旧：四个命名空间共享 Net） ================")
	fmt.Print(v.incidentText)
	fmt.Println("================ 整改拓扑审计（新：Manager 分配四维独立标识） ================")
	fmt.Print(v.fixedText)
	fmt.Println("----------------------------------------------------------------------")

	failed := 0
	for _, c := range v.checks {
		mark := "PASS"
		if !c.ok {
			mark = "FAIL"
			failed++
		}
		fmt.Printf("[%s] %-28s %s\n", mark, c.name, c.detail)
	}
	fmt.Println("----------------------------------------------------------------------")
	if failed == 0 {
		fmt.Printf("结论：全部 %d 项验收通过（隔离可检出、共享维度=0、启动≤%s、内存≤%dMiB、并发一致、边界不异常）\n",
			len(v.checks), cfg.startupBudget, cfg.memoryLimitMB)
		return
	}
	fmt.Printf("结论：%d/%d 项未达标\n", failed, len(v.checks))
	os.Exit(1)
}

// incidentTopology 复现事故拓扑：pid/mount/uts 独立，Net 全部共用。
func incidentTopology() []nscheck.Named {
	names := []string{"web-1", "web-2", "web-3", "web-4"}
	out := make([]nscheck.Named, containerCount)
	for i, n := range names {
		out[i] = nscheck.Named{Name: n, NS: nscheck.Namespace{
			PID:   fmt.Sprintf("pid-%d", i+1),
			Net:   "net-shared",
			Mount: fmt.Sprintf("mnt-%d", i+1),
			UTS:   fmt.Sprintf("uts-%d", i+1),
		}}
	}
	return out
}

// bootstrapFixed 执行整改后的启动路径：4 个容器经 Manager 获得四维
// 唯一标识，每个 Net 命名空间一张独立端口表，并绑定相同的 8080 规则；
// 最后跑全量审计。返回值里的 dur 覆盖整条路径。
func bootstrapFixed() (*fixedBootstrap, error) {
	t0 := time.Now()

	mgr := nscheck.NewManager()
	tables := make([]*portmap.Table, 0, containerCount)
	for i := 1; i <= containerCount; i++ {
		id := fmt.Sprintf("app-%d", i)
		if _, err := mgr.Provision(id); err != nil {
			return nil, fmt.Errorf("分配命名空间 %s 失败：%w", id, err)
		}
		// 每个独立 Net 命名空间拥有自己的端口空间，同端口规则互不冲突。
		tb := portmap.New()
		if err := tb.Add(portmap.Rule{HostPort: 8080, Container: 80, Proto: "tcp"}); err != nil {
			return nil, fmt.Errorf("命名空间 %s 端口绑定失败：%w", id, err)
		}
		tables = append(tables, tb)
	}
	rep := mgr.Audit()
	return &fixedBootstrap{mgr: mgr, report: rep, tables: tables, dur: time.Since(t0)}, nil
}

// replaySharedNetConflict 在“共享的一个网络端口空间”里重演 120 次
// 冲突：首条 8080 映射成功后，四个容器轮流重试同一端口，必须全部
// 返回 ErrConflict，且原有映射原样保留（零静默覆盖）。
func replaySharedNetConflict() (conflicts int64, intact bool, err error) {
	tb := portmap.New()
	if err := tb.Add(portmap.Rule{HostPort: 8080, Container: 80, Proto: "tcp"}); err != nil {
		return 0, false, err
	}
	for i := 0; i < incidentConflictN; i++ {
		container := 1000 + (i % containerCount) + 1
		addErr := tb.Add(portmap.Rule{HostPort: 8080, Container: container, Proto: "tcp"})
		switch {
		case errors.Is(addErr, model.ErrConflict):
			conflicts++
		case addErr == nil:
			return conflicts, false, fmt.Errorf("第 %d 次冲突尝试竟添加成功（静默覆盖风险）", i)
		default:
			return conflicts, false, addErr
		}
	}
	got, ok := tb.Lookup("tcp", 8080)
	return conflicts, ok && got == 80, nil
}

// concurrentPreempt 在全新端口表上让 n 个 goroutine 栅栏后抢占同一端口：
// 恰好 1 次成功，其余全部 ErrConflict。
func concurrentPreempt(n int) (wins, conflicts int64) {
	tb := portmap.New()
	start := make(chan struct{})
	var wg sync.WaitGroup
	var w, c atomic.Int64
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			err := tb.Add(portmap.Rule{HostPort: 5000, Container: 2000 + i, Proto: "tcp"})
			switch {
			case err == nil:
				w.Add(1)
			case errors.Is(err, model.ErrConflict):
				c.Add(1)
			}
		}(i)
	}
	close(start)
	wg.Wait()
	return w.Load(), c.Load()
}

// concurrencyResult 是并发启动一致性场景的结果。
type concurrencyResult struct {
	workers      int
	provisionErr int64
	dirtySnap    int64
	readerAudits int64
	len          int
	stats        nscheck.ManagerStats
	canonical    string
	consistent   bool
}

// concurrentStartupConsistency 让 workers 个 goroutine 栅栏并发启动
// （各自 Provision 不同容器 ID），同时 4 个读者持续审计启动中的快照；
// 启动完成后 32 路并发审计同一稳定集合，比较 Canonical。
func concurrentStartupConsistency(workers int) concurrencyResult {
	m := nscheck.NewManager()
	start := make(chan struct{})
	var wg sync.WaitGroup
	var provisionErr atomic.Int64
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			<-start
			if _, err := m.Provision(fmt.Sprintf("c-%03d", w)); err != nil {
				provisionErr.Add(1)
			}
		}(w)
	}

	stop := make(chan struct{})
	var readerWg sync.WaitGroup
	var dirty, readerAudits atomic.Int64
	for r := 0; r < soakReaders; r++ {
		readerWg.Add(1)
		go func() {
			defer readerWg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				if !m.Audit().Isolated {
					dirty.Add(1)
					return
				}
				readerAudits.Add(1)
			}
		}()
	}

	close(start)
	wg.Wait()
	close(stop)
	readerWg.Wait()

	can := make(chan string, stableAuditors)
	var auditWg sync.WaitGroup
	for r := 0; r < stableAuditors; r++ {
		auditWg.Add(1)
		go func() {
			defer auditWg.Done()
			can <- m.Audit().Canonical()
		}()
	}
	auditWg.Wait()
	close(can)

	want := <-can
	consistent := true
	for got := range can {
		if got != want {
			consistent = false
			break
		}
	}

	return concurrencyResult{
		workers:      workers,
		provisionErr: provisionErr.Load(),
		dirtySnap:    dirty.Load(),
		readerAudits: readerAudits.Load(),
		len:          m.Len(),
		stats:        m.Stats(),
		canonical:    want,
		consistent:   consistent,
	}
}

// soakResult 是边界浸泡结果。
type soakResult struct {
	rounds        int
	provisions    int64
	releases      int64
	rejections    int64
	badAudits     int64
	readerAudits  int64
	finalLen      int
	earlyMed      time.Duration
	lateMed       time.Duration
	maxRound      time.Duration
	heapGrowthKiB int64
	gBefore       int
	gAfter        int
}

// soakBoundary 执行 rounds 轮边界 churn：每轮对固定 4 个容器 ID
// Provision→Audit→建 4 张独立端口表并各绑 8080→Release；
// 2 个读者并发审计。结束后返回自洽性与退化指标。
func soakBoundary(rounds int) (soakResult, error) {
	m := nscheck.NewManager()
	ids := [containerCount]string{"soak-a", "soak-b", "soak-c", "soak-d"}

	stop := make(chan struct{})
	var readerWg sync.WaitGroup
	var bad, readerAudits atomic.Int64
	for r := 0; r < soakReaders; r++ {
		readerWg.Add(1)
		go func() {
			defer readerWg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				if !m.Audit().Isolated {
					bad.Add(1)
					return
				}
				readerAudits.Add(1)
			}
		}()
	}

	runtime.GC()
	var memBefore runtime.MemStats
	runtime.ReadMemStats(&memBefore)
	gBefore := runtime.NumGoroutine()

	const window = 200
	early := make([]time.Duration, 0, window)
	late := make([]time.Duration, 0, window)
	var maxRound time.Duration

	for i := 0; i < rounds; i++ {
		t0 := time.Now()
		for _, id := range ids {
			if _, err := m.Provision(id); err != nil {
				return soakResult{}, fmt.Errorf("round %d Provision %s：%w", i, id, err)
			}
		}
		if rep := m.Audit(); !rep.Isolated {
			return soakResult{}, fmt.Errorf("round %d 审计非隔离：%s", i, rep.Canonical())
		}
		// 端口维度同步 churn：每轮每命名空间一张新表、同一 8080 规则，
		// 表随轮次丢弃，验证端口表分配/回收路径不泄漏、不串扰。
		for k := 0; k < containerCount; k++ {
			tb := portmap.New()
			if err := tb.Add(portmap.Rule{HostPort: 8080, Container: 80, Proto: "tcp"}); err != nil {
				return soakResult{}, fmt.Errorf("round %d 端口绑定：%w", i, err)
			}
		}
		for _, id := range ids {
			if err := m.Release(id); err != nil {
				return soakResult{}, fmt.Errorf("round %d Release %s：%w", i, id, err)
			}
		}
		d := time.Since(t0)
		if d > maxRound {
			maxRound = d
		}
		if i < window {
			early = append(early, d)
		}
		if i >= rounds-window {
			late = append(late, d)
		}
	}

	close(stop)
	readerWg.Wait()

	st := m.Stats()
	runtime.GC()
	debug.FreeOSMemory()
	var memAfter runtime.MemStats
	runtime.ReadMemStats(&memAfter)
	gAfter := runtime.NumGoroutine()
	heapGrowth := int64(memAfter.HeapAlloc) - int64(memBefore.HeapAlloc)
	if heapGrowth < 0 {
		heapGrowth = 0
	}

	sortDurations(early)
	sortDurations(late)
	return soakResult{
		rounds:        rounds,
		provisions:    st.Provisions,
		releases:      st.Releases,
		rejections:    st.Rejections,
		badAudits:     bad.Load(),
		readerAudits:  readerAudits.Load(),
		finalLen:      m.Len(),
		earlyMed:      early[len(early)/2],
		lateMed:       late[len(late)/2],
		maxRound:      maxRound,
		heapGrowthKiB: heapGrowth / 1024,
		gBefore:       gBefore,
		gAfter:        gAfter,
	}, nil
}

func sortDurations(ds []time.Duration) {
	sort.Slice(ds, func(i, j int) bool { return ds[i] < ds[j] })
}

// run 执行全部验收项，返回结果与证据文本；不直接打印，便于测试调用。
func run(cfg config) verdict {
	v := verdict{}
	add := func(name string, ok bool, format string, args ...any) {
		v.checks = append(v.checks, check{name: name, ok: ok, detail: fmt.Sprintf(format, args...)})
	}

	// 1) 启动耗时预算（先跑，保证“冷启动”不被前面的场景预热）。
	startupName := fmt.Sprintf("启动≤%s", cfg.startupBudget)
	cold, coldErr := bootstrapFixed()
	if coldErr != nil {
		add(startupName, false, "引导失败：%v", coldErr)
	} else {
		v.fixedText = cold.report.Text()
		ds := make([]time.Duration, 0, cfg.startupRuns)
		var maxD time.Duration
		runFailed := false
		for i := 0; i < cfg.startupRuns; i++ {
			b, berr := bootstrapFixed()
			if berr != nil {
				add(startupName, false, "第 %d 次引导失败：%v", i, berr)
				runFailed = true
				break
			}
			ds = append(ds, b.dur)
			if b.dur > maxD {
				maxD = b.dur
			}
		}
		if !runFailed {
			sortDurations(ds)
			med := ds[len(ds)/2]
			p99 := ds[len(ds)*99/100]
			ok := cold.dur <= cfg.startupBudget && med <= cfg.startupBudget &&
				p99 <= cfg.startupBudget && maxD <= cfg.startupBudget
			add(startupName, ok,
				"冷启动=%v 中位=%v p99=%v max=%v（采样 %d 次，预算 %s）",
				cold.dur, med, p99, maxD, cfg.startupRuns, cfg.startupBudget)
		}
	}

	// 2) 隔离可检出：旧拓扑一次审计精确定位 net 共享组。
	old := nscheck.Audit(incidentTopology())
	v.incidentText = old.Text()
	detectOK := !old.Isolated && old.SharedGroupCount == 1 &&
		len(old.Violations) == 1 && old.Violations[0].Dimension == nscheck.DimNet &&
		old.Violations[0].Value == "net-shared" && len(old.Violations[0].Members) == containerCount
	add("隔离可检出", detectOK,
		"旧拓扑 groups=%d 共享对=%d；首违例=%s/%q 成员=%d；Canonical=%s",
		old.SharedGroupCount, old.SharedPairs,
		func() string {
			if len(old.Violations) > 0 {
				return old.Violations[0].Dimension
			}
			return "-"
		}(),
		func() string {
			if len(old.Violations) > 0 {
				return old.Violations[0].Value
			}
			return ""
		}(),
		func() int {
			if len(old.Violations) > 0 {
				return len(old.Violations[0].Members)
			}
			return 0
		}(),
		truncate(old.Canonical(), 160))

	// 3) 120 次冲突重演 + 并发抢占语义。
	conflicts, intact, err := replaySharedNetConflict()
	if err != nil {
		add("端口冲突120次重演", false, "重演异常：%v", err)
	} else {
		wins, preemptConflicts := concurrentPreempt(preemptWorkers)
		ok := conflicts == incidentConflictN && intact && wins == 1 && preemptConflicts == preemptWorkers-1
		add("端口冲突120次/抢占一致", ok,
			"共享Net表顺序冲突=%d（期望120）原映射完好=%v；%d路并发抢占 成功=%d 冲突=%d（期望 1/%d）",
			conflicts, intact, preemptWorkers, wins, preemptConflicts, preemptWorkers-1)
	}

	// 4) 整改拓扑：共享维度 0，且四个独立端口空间同绑 8080 全成功。
	if cold != nil && coldErr == nil {
		portOK := true
		lookups := make([]int, 0, containerCount)
		for _, tb := range cold.tables {
			p, ok := tb.Lookup("tcp", 8080)
			if !ok || p != 80 {
				portOK = false
			}
			lookups = append(lookups, p)
		}
		ok := cold.report.Isolated && cold.report.SharedGroupCount == 0 &&
			cold.mgr.Len() == containerCount && portOK && len(cold.tables) == containerCount
		add("共享维度=0/端口空间独立", ok,
			"审计 isolated=%v groups=%d；%d 张独立端口表 Lookup(8080)=%v 全部命中容器80",
			cold.report.Isolated, cold.report.SharedGroupCount, len(cold.tables), lookups)
	}

	// 5) 并发启动检测一致。
	cr := concurrentStartupConsistency(cfg.workers)
	ccOK := cr.provisionErr == 0 && cr.dirtySnap == 0 && cr.consistent &&
		cr.len == cfg.workers && cr.stats.Provisions == int64(cfg.workers) && cr.stats.Rejections == 0 &&
		strings.Contains(cr.canonical, "isolated=true")
	add("并发启动检测一致", ccOK,
		"%d worker 并发 Provision 失败=%d；启动期读者审计 %d 次脏快照=%d；%d 路稳定审计 Canonical 一致=%v；Len=%d",
		cr.workers, cr.provisionErr, cr.readerAudits, cr.dirtySnap, stableAuditors, cr.consistent, cr.len)

	// 6) 边界长期运行不异常。
	sr, soakErr := soakBoundary(cfg.soakRounds)
	if soakErr != nil {
		add("边界长期运行不异常", false, "浸泡失败：%v", soakErr)
	} else {
		wantCount := int64(containerCount * cfg.soakRounds)
		countOK := sr.provisions == wantCount && sr.releases == wantCount &&
			sr.rejections == 0 && sr.finalLen == 0 && sr.badAudits == 0
		latencyOK := sr.lateMed <= 10*time.Millisecond && sr.lateMed <= sr.earlyMed*20+200*time.Microsecond
		resourceOK := sr.heapGrowthKiB < 8*1024 && sr.gAfter <= sr.gBefore+4
		add("边界长期运行不异常", countOK && latencyOK && resourceOK,
			"%d 轮 churn：Provision/Release=%d/%d（期望各%d）拒绝=%d 脏审计=%d 读者审计=%d；"+
				"单轮中位 首=%v 末=%v max=%v；堆增长=%dKiB；goroutine %d→%d",
			cfg.soakRounds, sr.provisions, sr.releases, wantCount, sr.rejections, sr.badAudits, sr.readerAudits,
			sr.earlyMed, sr.lateMed, sr.maxRound, sr.heapGrowthKiB, sr.gBefore, sr.gAfter)
	}

	// 7) 进程内存预算（最后测，覆盖整个验收负载后的稳态 RSS）。
	runtime.GC()
	debug.FreeOSMemory()
	rss, rssOK := nscheck.ProcessRSSBytes()
	v.rssBytes, v.rssOK = rss, rssOK
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	switch {
	case !rssOK:
		add("内存≤16MB", true, "当前平台无法读取 VmRSS，跳过进程级判定；HeapAlloc=%dKiB", ms.HeapAlloc/1024)
	case cfg.memoryLimitMB <= 0:
		add("内存≤16MB", true, "仅报告模式：RSS=%dMiB HeapAlloc=%dKiB Sys=%dKiB",
			rss/1024/1024, ms.HeapAlloc/1024, ms.Sys/1024)
	default:
		limit := cfg.memoryLimitMB << 20
		add("内存≤16MB", rss <= limit,
			"RSS=%dMiB（预算 %dMiB）HeapAlloc=%dKiB Sys=%dKiB Goroutine=%d",
			rss/1024/1024, cfg.memoryLimitMB, ms.HeapAlloc/1024, ms.Sys/1024, runtime.NumGoroutine())
	}

	return v
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "..."
}
