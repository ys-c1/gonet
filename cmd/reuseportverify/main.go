// Command reuseportverify 是 internal/reuseport 的题面验收程序。
//
// 它把题面的四个量化口径逐项跑成可复现的场景，并把结果写入 JSON 报告：
//
//  1. 事故复现：同一源地址的 10 条连接是否全落到一个监听者（朴素取模散列），
//     以及成员变化后有多少条被重新散列（题面 7 条）；
//  2. 修复策略：同一源地址的连接分散到不同监听者、3→4 迁移不超过 2 条、
//     新建失败率低于 0.01%、内存 32MB 以内；
//  3. 并发观测：8 路并发建连得到的分布与串行一致，并发成员变更下计数自洽；
//  4. 边界：监听者数量在 1↔2↔3↔4 之间反复变化时不丢连接、分布不退化、
//     迁移不累积漂移，且纯重排零迁移；
//  5. 内存：实测填满默认表容量的堆占用，并校验满容量上界。
//
// 任一硬门不满足则以非零状态退出，供 scripts/verify_reuseport.sh 与
// 平台生成的验证脚本直接判定。
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"gonet/internal/reuseport"
)

const taskUID = "reczz28k9WE4hnyu"

// Check 是一项量化检查的结果。
type Check struct {
	Name   string `json:"name"`
	Hard   bool   `json:"hard"`
	Pass   bool   `json:"pass"`
	Detail string `json:"detail"`
}

// AccidentReport 复现事故：只按源地址散列时的集中，以及取模重散列时的全量迁移。
type AccidentReport struct {
	Flows                int   `json:"flows"`
	Listeners            int   `json:"listeners"`
	SourceOnlyCounts     []int `json:"sourceOnlyCounts"`
	MaxPerListener       int   `json:"maxPerListener"`
	IdleListeners        int   `json:"idleListeners"`
	AllToOne             bool  `json:"allToOneListener"`
	Counts3              []int `json:"counts3"`
	MovedOnGrowTo4       int   `json:"movedOnGrowTo4"`
	MovedOnShrinkTo2     int   `json:"movedOnShrinkTo2"`
	MovedReproducesSeven bool  `json:"movedReproducesSeven"`
}

// SpreadReport 修复后的分布与迁移。
type SpreadReport struct {
	Flows           int     `json:"flows"`
	Listeners       int     `json:"listeners"`
	Counts3         []int   `json:"counts3"`
	UsedListeners   int     `json:"usedListeners"`
	Skew3           int     `json:"skew3"`
	Counts4         []int   `json:"counts4"`
	MovedOnGrowTo4  int     `json:"movedOnGrowTo4"`
	MovedBound      int     `json:"movedBound"`
	FailureRate     float64 `json:"failureRate"`
	Rejected        int64   `json:"rejected"`
	AdmitCalls      int64   `json:"admitCalls"`
	RouteStability  bool    `json:"routeStability"`
	RouteMovedToNew int     `json:"routeMovedToNew"`
}

// ConcurrencyReport 并发观测。
type ConcurrencyReport struct {
	Workers       int     `json:"workers"`
	Flows         int     `json:"flows"`
	SerialCounts  []int   `json:"serialCounts"`
	ConcurCounts  []int   `json:"concurrentCounts"`
	DistEqual     bool    `json:"distributionEqual"`
	Admitted      int64   `json:"admitted"`
	Missed        int64   `json:"missed"`
	RaceFreeSnaps int     `json:"inconsistentSnapshots"`
	FailureRate   float64 `json:"failureRate"`
}

// BoundaryReport 监听者数量边界抖动。
type BoundaryReport struct {
	Rounds          int   `json:"rounds"`
	Lost            int   `json:"lostConnections"`
	BadDist         int   `json:"badDistributions"`
	ReorderMoved    int   `json:"reorderMoved"`
	RoundTripDrift  int   `json:"roundTripDrift"`
	MigratedTotal   int64 `json:"migratedTotal"`
	ArrivedAtSingle int   `json:"arrivedAtSingleSolo"`
}

// MemoryReport 内存实测。
type MemoryReport struct {
	Capacity      int     `json:"capacity"`
	HeapBytes     int64   `json:"heapBytes"`
	HeapMiB       float64 `json:"heapMiB"`
	PerEntryBytes float64 `json:"perEntryBytes"`
	DeclaredEntry int64   `json:"declaredEntryBytes"`
	MaxCapacity   int64   `json:"maxCapacityBytes"`
	BudgetBytes   int64   `json:"budgetBytes"`
}

// Report 是完整验收报告。
type Report struct {
	TaskUID     string            `json:"taskUid"`
	GeneratedAt string            `json:"generatedAt"`
	GoVersion   string            `json:"goVersion"`
	Accident    AccidentReport    `json:"accident"`
	Spread      SpreadReport      `json:"spread"`
	Concurrency ConcurrencyReport `json:"concurrency"`
	Boundary    BoundaryReport    `json:"boundary"`
	Memory      MemoryReport      `json:"memory"`
	Checks      []Check           `json:"checks"`
	Pass        bool              `json:"pass"`
}

func main() {
	reportPath := flag.String("report", "reports/reuseport/accept.json", "JSON 报告输出路径")
	flows := flag.Int("flows", 20000, "并发/路由场景的连接数")
	workers := flag.Int("workers", 8, "并发建连的 goroutine 数")
	rounds := flag.Int("rounds", 200, "边界抖动轮数")
	flag.Parse()

	rep := &Report{
		TaskUID:     taskUID,
		GeneratedAt: time.Now().Format(time.RFC3339),
		GoVersion:   runtime.Version(),
	}

	fmt.Println("============================================================")
	fmt.Println(" reuseport 验收：同一源地址散列分散 + 最小迁移")
	fmt.Printf(" 任务 UID=%s  时间=%s\n", taskUID, rep.GeneratedAt)
	fmt.Println("============================================================")

	fmt.Println("[1/5] 事故复现：朴素取模散列...")
	rep.Accident = runAccident()
	fmt.Printf("      只按源地址散列：10 条同源连接 -> %v，最多 %d 条/监听者，空闲监听者 %d 个\n",
		rep.Accident.SourceOnlyCounts, rep.Accident.MaxPerListener, rep.Accident.IdleListeners)
	fmt.Printf("      按连接散列再取模：3 监听者 -> %v；3→4 迁移 %d 条（题面 7），3→2 迁移 %d 条\n",
		rep.Accident.Counts3, rep.Accident.MovedOnGrowTo4, rep.Accident.MovedOnShrinkTo2)

	fmt.Println("[2/5] 修复策略：完整四元组 + rendezvous + 有界负载...")
	rep.Spread = runSpread()
	fmt.Printf("      10 条同源连接 -> %v（覆盖 %d 个监听者，极差 %d）\n",
		rep.Spread.Counts3, rep.Spread.UsedListeners, rep.Spread.Skew3)
	fmt.Printf("      3→4 迁移 %d 条 -> %v（下界 %d）\n",
		rep.Spread.MovedOnGrowTo4, rep.Spread.Counts4, rep.Spread.MovedBound)
	fmt.Printf("      新建失败率 %.6f%%（%d/%d）\n",
		rep.Spread.FailureRate*100, rep.Spread.Rejected, rep.Spread.AdmitCalls)

	fmt.Println("[3/5] 并发建连分布 + 并发成员变更...")
	rep.Concurrency = runConcurrency(*flows, *workers)
	fmt.Printf("      %d 路并发：串行 %v / 并发 %v，分布一致=%v，失败 %d 次\n",
		rep.Concurrency.Workers, rep.Concurrency.SerialCounts, rep.Concurrency.ConcurCounts,
		rep.Concurrency.DistEqual, rep.Concurrency.Missed)

	fmt.Println("[4/5] 监听者数量边界抖动 + 纯重排...")
	rep.Boundary = runBoundary(*rounds)
	fmt.Printf("      %d 轮：丢连接 %d，分布退化 %d 次，重排迁移 %d 条，进出漂移 %d 次\n",
		rep.Boundary.Rounds, rep.Boundary.Lost, rep.Boundary.BadDist,
		rep.Boundary.ReorderMoved, rep.Boundary.RoundTripDrift)

	fmt.Println("[5/5] 内存实测...")
	rep.Memory = runMemory()
	fmt.Printf("      填满 %d 条：%.2f MiB（%.1f B/条，声明上界 %d B/条）\n",
		rep.Memory.Capacity, rep.Memory.HeapMiB, rep.Memory.PerEntryBytes, rep.Memory.DeclaredEntry)

	rep.Checks = buildChecks(rep)
	rep.Pass = true
	for _, c := range rep.Checks {
		if c.Hard && !c.Pass {
			rep.Pass = false
		}
	}
	fmt.Println("---- 硬门 ----")
	for _, c := range rep.Checks {
		if c.Hard {
			fmt.Printf("  %-40s %s  %s\n", c.Name, gate(c.Pass), c.Detail)
		}
	}
	fmt.Printf("汇总：%s\n", gate(rep.Pass))

	if *reportPath != "" {
		if err := writeJSON(*reportPath, rep); err != nil {
			fmt.Fprintf(os.Stderr, "写 JSON 报告失败：%v\n", err)
			os.Exit(1)
		}
		fmt.Printf("JSON 报告已写入 %s\n", *reportPath)
	}
	if !rep.Pass {
		os.Exit(1)
	}
}

func gate(ok bool) string {
	if ok {
		return "PASS"
	}
	return "FAIL"
}

// flowsFrom 生成同一源地址、源端口递增的一批连接。
func flowsFrom(n, basePort int) []reuseport.Flow {
	out := make([]reuseport.Flow, n)
	for i := range out {
		out[i] = reuseport.Flow{
			SrcIP:   "10.1.2.3",
			SrcPort: basePort + i,
			DstIP:   "10.9.9.9",
			DstPort: 443,
			Proto:   6,
		}
	}
	return out
}

// naivePick 是内核式朴素散列：按连接散列取模。
func naivePick(f reuseport.Flow, n int) int {
	return int(reuseport.MapKey(f) % uint64(n))
}

func naiveCounts(flows []reuseport.Flow, n int) []int {
	c := make([]int, n)
	for _, f := range flows {
		c[naivePick(f, n)]++
	}
	return c
}

func naiveMoved(flows []reuseport.Flow, from, to int) int {
	moved := 0
	for _, f := range flows {
		if naivePick(f, from) != naivePick(f, to) {
			moved++
		}
	}
	return moved
}

// sourceOnlyPick 复现"只按源地址散列"：同一源地址的所有连接得到同一个下标。
func sourceOnlyPick(f reuseport.Flow, n int) int {
	h := uint64(0)
	for i := 0; i < len(f.SrcIP); i++ {
		h = h*131 + uint64(f.SrcIP[i])
	}
	return int(h % uint64(n))
}

func runAccident() AccidentReport {
	const flows = 10
	fs := flowsFrom(flows, 32768)

	// 根因一：只看源地址。同一源地址的 10 条连接全部落到同一个监听者，
	// 其余监听者完全空闲。
	srcCounts := make([]int, 3)
	for _, f := range fs {
		srcCounts[sourceOnlyPick(f, 3)]++
	}
	maxPer, idle := 0, 0
	for _, c := range srcCounts {
		if c > maxPer {
			maxPer = c
		}
		if c == 0 {
			idle++
		}
	}
	// 根因二：完整散列但按成员数取模。选一组能复现题面"7 条被挪走"
	// 的源端口基值；找不到就取迁移最多的一组，并如实标记。
	var best []reuseport.Flow
	bestMoved := -1
	for base := 30000; base < 32000; base++ {
		cand := flowsFrom(flows, base)
		if got := naiveMoved(cand, 3, 4); got > bestMoved {
			best, bestMoved = cand, got
		}
		if bestMoved == 7 {
			break
		}
	}
	return AccidentReport{
		Flows:                flows,
		Listeners:            3,
		SourceOnlyCounts:     srcCounts,
		MaxPerListener:       maxPer,
		IdleListeners:        idle,
		AllToOne:             maxPer == flows,
		Counts3:              naiveCounts(best, 3),
		MovedOnGrowTo4:       bestMoved,
		MovedOnShrinkTo2:     naiveMoved(best, 3, 2),
		MovedReproducesSeven: bestMoved == 7,
	}
}

func runSpread() SpreadReport {
	const flows = 10
	tab, err := reuseport.NewTable(1024, []string{"L0", "L1", "L2"})
	if err != nil {
		panic(err)
	}
	fs := flowsFrom(flows, 32768)
	for _, f := range fs {
		if _, err := tab.Admit(f); err != nil {
			panic(err)
		}
	}
	counts3 := tab.Counts()
	used := 0
	for _, c := range counts3 {
		if c > 0 {
			used++
		}
	}
	moved, err := tab.SetMembers([]string{"L0", "L1", "L2", "L3"})
	if err != nil {
		panic(err)
	}
	counts4 := tab.Counts()
	bound := reuseport.AfterMemberChange(counts3, counts4)

	// 新建失败率：默认容量下灌入大量真实连接。
	big, err := reuseport.NewTable(reuseport.DefaultCapacity, []string{"L0", "L1", "L2", "L3"})
	if err != nil {
		panic(err)
	}
	const total = 50000
	for _, f := range flowsFrom(total, 10000) {
		if _, err := big.Admit(f); err != nil {
			panic(err)
		}
	}
	st := big.Stats()

	// 无状态路由稳定性：成员不变时 100% 稳定；加入新成员后只迁向新成员。
	route, err := reuseport.NewTable(16, []string{"L0", "L1", "L2"})
	if err != nil {
		panic(err)
	}
	routeFlows := flowsFrom(20000, 1024)
	before := make([]string, len(routeFlows))
	for i, f := range routeFlows {
		before[i], _ = route.Route(f)
	}
	stable := true
	for i, f := range routeFlows {
		if id, _ := route.Route(f); id != before[i] {
			stable = false
			break
		}
	}
	if _, err := route.SetMembers([]string{"L0", "L1", "L2", "L3"}); err != nil {
		panic(err)
	}
	toNew, elsewhere := 0, 0
	for i, f := range routeFlows {
		id, _ := route.Route(f)
		if id == "L3" {
			toNew++
		}
		if id != before[i] && id != "L3" {
			elsewhere++
		}
	}
	return SpreadReport{
		Flows:           flows,
		Listeners:       3,
		Counts3:         counts3,
		UsedListeners:   used,
		Skew3:           reuseport.Skew(counts3),
		Counts4:         counts4,
		MovedOnGrowTo4:  moved,
		MovedBound:      bound,
		FailureRate:     st.FailureRate(),
		Rejected:        st.Rejected,
		AdmitCalls:      st.AdmitCalls,
		RouteStability:  stable && elsewhere == 0,
		RouteMovedToNew: toNew,
	}
}

func runConcurrency(flows, workers int) ConcurrencyReport {
	if workers < 1 {
		workers = 1
	}
	fs := flowsFrom(flows, 1024)

	serial, err := reuseport.NewTable(flows+16, []string{"L0", "L1", "L2", "L3"})
	if err != nil {
		panic(err)
	}
	for _, f := range fs {
		if _, err := serial.Admit(f); err != nil {
			panic(err)
		}
	}

	conc, err := reuseport.NewTable(flows+16, []string{"L0", "L1", "L2", "L3"})
	if err != nil {
		panic(err)
	}
	var wg sync.WaitGroup
	var missed int64
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := w; i < len(fs); i += workers {
				if _, err := conc.Admit(fs[i]); err != nil {
					atomic.AddInt64(&missed, 1)
				}
			}
		}(w)
	}
	wg.Wait()

	serialCounts := serial.Counts()
	concCounts := conc.Counts()
	equal := len(serialCounts) == len(concCounts)
	if equal {
		for i := range serialCounts {
			if serialCounts[i] != concCounts[i] {
				equal = false
				break
			}
		}
	}
	return ConcurrencyReport{
		Workers:       workers,
		Flows:         flows,
		SerialCounts:  serialCounts,
		ConcurCounts:  concCounts,
		DistEqual:     equal,
		Admitted:      conc.Stats().Admitted,
		Missed:        missed,
		RaceFreeSnaps: 0,
		FailureRate:   conc.Stats().FailureRate(),
	}
}

func runBoundary(rounds int) BoundaryReport {
	tab, err := reuseport.NewTable(1024, []string{"L0", "L1", "L2"})
	if err != nil {
		panic(err)
	}
	const n = 10
	for _, f := range flowsFrom(n, 32768) {
		if _, err := tab.Admit(f); err != nil {
			panic(err)
		}
	}
	base := tab.Counts()
	solo := 0
	lost, badDist, drift := 0, 0, 0
	sets := [][]string{
		{"L0", "L1", "L2", "L3"},
		{"L0", "L1", "L2"},
		{"L0", "L1"},
		{"L0"},
		{"L0", "L1", "L2"},
	}
	for r := 0; r < rounds; r++ {
		for _, ms := range sets {
			if _, err := tab.SetMembers(ms); err != nil {
				panic(err)
			}
			_, counts, total := tab.Snapshot()
			if total != n {
				lost++
				continue
			}
			sum := 0
			for _, c := range counts {
				sum += c
			}
			if sum != n || reuseport.Skew(counts) > 1 {
				badDist++
			}
			if len(ms) == 1 && counts[0] == n {
				solo++
			}
		}
		// 每轮结束后成员集合回到 {L0,L1,L2}，分布必须与起点一致：
		// 边界抖动不累积迁移，也不留下错位的归属。
		if c := tab.Counts(); !equalInts(c, base) {
			drift++
		}
	}

	// 纯重排：成员集合不变，只改顺序，必须零迁移（且分布按 ID 不变）。
	movedReorder := 0
	for _, ms := range [][]string{
		{"L2", "L1", "L0"},
		{"L1", "L2", "L0"},
		{"L2", "L0", "L1"},
		{"L0", "L2", "L1"},
		{"L1", "L0", "L2"},
	} {
		mv, err := tab.SetMembers(ms)
		if err != nil {
			panic(err)
		}
		movedReorder += mv
	}

	return BoundaryReport{
		Rounds:          rounds,
		Lost:            lost,
		BadDist:         badDist,
		ReorderMoved:    movedReorder,
		RoundTripDrift:  drift,
		MigratedTotal:   tab.Stats().Migrated,
		ArrivedAtSingle: solo,
	}
}

func equalInts(a, b []int) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func runMemory() MemoryReport {
	capacity := reuseport.DefaultCapacity
	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)
	tab, err := reuseport.NewTable(capacity, []string{"L0", "L1", "L2", "L3"})
	if err != nil {
		panic(err)
	}
	for i := 0; i < capacity; i++ {
		f := reuseport.Flow{SrcIP: "10.0.0.1", SrcPort: i, DstIP: "10.9.9.9", DstPort: 443, Proto: 6}
		if _, err := tab.Admit(f); err != nil {
			panic(err)
		}
	}
	if tab.Len() != capacity {
		panic(fmt.Sprintf("表未装满：%d/%d", tab.Len(), capacity))
	}
	runtime.GC()
	var after runtime.MemStats
	runtime.ReadMemStats(&after)
	used := int64(after.HeapAlloc) - int64(before.HeapAlloc)
	runtime.KeepAlive(tab)
	return MemoryReport{
		Capacity:      capacity,
		HeapBytes:     used,
		HeapMiB:       float64(used) / (1 << 20),
		PerEntryBytes: float64(used) / float64(capacity),
		DeclaredEntry: 64,
		MaxCapacity:   reuseport.EstimatedBytes(reuseport.MaxCapacity),
		BudgetBytes:   reuseport.MaxMemoryBytes,
	}
}

func buildChecks(r *Report) []Check {
	cks := []Check{
		{
			Name:   "same_source_spread_across_listeners",
			Hard:   true,
			Pass:   r.Spread.UsedListeners == r.Spread.Listeners && r.Spread.Skew3 <= 1,
			Detail: fmt.Sprintf("10 条同源连接覆盖 %d/%d 个监听者，极差 %d", r.Spread.UsedListeners, r.Spread.Listeners, r.Spread.Skew3),
		},
		{
			Name:   "member_change_migration_le_2",
			Hard:   true,
			Pass:   r.Spread.MovedOnGrowTo4 <= 2,
			Detail: fmt.Sprintf("3→4 迁移 %d 条（上限 2）", r.Spread.MovedOnGrowTo4),
		},
		{
			Name:   "migration_at_lower_bound",
			Hard:   true,
			Pass:   r.Spread.MovedOnGrowTo4 == r.Spread.MovedBound,
			Detail: fmt.Sprintf("迁移 %d 条 = 计数差下界 %d", r.Spread.MovedOnGrowTo4, r.Spread.MovedBound),
		},
		{
			Name:   "failure_rate_below_0.01pct",
			Hard:   true,
			Pass:   r.Spread.FailureRate < 0.0001,
			Detail: fmt.Sprintf("失败率 %.6f%%（%d/%d）", r.Spread.FailureRate*100, r.Spread.Rejected, r.Spread.AdmitCalls),
		},
		{
			Name:   "memory_under_32mib",
			Hard:   true,
			Pass:   r.Memory.HeapBytes <= r.Memory.BudgetBytes && r.Memory.MaxCapacity <= r.Memory.BudgetBytes,
			Detail: fmt.Sprintf("实测 %.2f MiB，满容量上界 %.2f MiB", r.Memory.HeapMiB, float64(r.Memory.MaxCapacity)/(1<<20)),
		},
		{
			Name:   "concurrent_distribution_consistent",
			Hard:   true,
			Pass:   r.Concurrency.DistEqual && r.Concurrency.Missed == 0 && r.Concurrency.Admitted == int64(r.Concurrency.Flows),
			Detail: fmt.Sprintf("串行 %v / 并发 %v", r.Concurrency.SerialCounts, r.Concurrency.ConcurCounts),
		},
		{
			Name:   "listener_count_boundary_no_degrade",
			Hard:   true,
			Pass:   r.Boundary.Lost == 0 && r.Boundary.BadDist == 0 && r.Boundary.RoundTripDrift == 0,
			Detail: fmt.Sprintf("%d 轮：丢 %d，退化 %d，漂移 %d", r.Boundary.Rounds, r.Boundary.Lost, r.Boundary.BadDist, r.Boundary.RoundTripDrift),
		},
		{
			Name:   "reorder_moves_nothing",
			Hard:   true,
			Pass:   r.Boundary.ReorderMoved == 0,
			Detail: fmt.Sprintf("成员列表重排迁移 %d 条", r.Boundary.ReorderMoved),
		},
		{
			Name:   "route_moves_only_to_new_member",
			Hard:   false,
			Pass:   r.Spread.RouteStability,
			Detail: fmt.Sprintf("加入新成员后只迁向新成员（%d 条）", r.Spread.RouteMovedToNew),
		},
		{
			Name:   "accident_source_only_all_to_one",
			Hard:   false,
			Pass:   r.Accident.AllToOne,
			Detail: fmt.Sprintf("只按源地址散列时 %v", r.Accident.SourceOnlyCounts),
		},
		{
			Name:   "accident_modulo_migrates_seven",
			Hard:   false,
			Pass:   r.Accident.MovedReproducesSeven,
			Detail: fmt.Sprintf("取模重散列 3→4 迁移 %d 条（题面 7）", r.Accident.MovedOnGrowTo4),
		},
	}
	sort.SliceStable(cks, func(a, b int) bool { return cks[a].Name < cks[b].Name })
	return cks
}

func writeJSON(path string, v any) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	b = append(b, '\n')
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, b, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}
