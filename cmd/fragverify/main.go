package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"gonet/internal/fragment"
)

type report struct {
	GeneratedAt        string              `json:"generatedAt"`
	Config             map[string]any      `json:"config"`
	Scene100           *sceneReport        `json:"scene100FaultMix"`
	Happy100           *happyReport        `json:"happy100Timing"`
	Concurrency        *concurrencyReport  `json:"concurrency"`
	BoundarySequential *soakReport         `json:"boundarySequential"`
	BoundaryConcurrent *concBoundaryReport `json:"boundaryConcurrent"`
	Eviction           *evictionReport     `json:"ttlEvictionSoak"`
	Memory             *memoryReport       `json:"memory"`
	Gates              map[string]bool     `json:"gates"`
	Pass               bool                `json:"pass"`
}

type happyReport struct {
	ContentExact bool         `json:"contentExact"`
	Timing       timingReport `json:"timing"`
}

func main() {
	rounds := flag.Int("rounds", 51, "场景计时轮数（取 p95 判定 2ms SLO）")
	concWorkers := flag.Int("conc-workers", 16, "并发重组 worker 数")
	concPer := flag.Int("conc-per", 100, "每个 worker 的报文数")
	soakCycles := flag.Int("soak-cycles", 400, "最大分片边界顺序长稳循环数")
	boundWorkers := flag.Int("bound-workers", 8, "最大分片边界并发 worker 数")
	boundPer := flag.Int("bound-per", 50, "每个边界并发 worker 的循环数")
	evictCycles := flag.Int("evict-cycles", 1000, "TTL 清扫长稳循环数")
	maxFrags := flag.Int("max-frags", fragment.DefaultMaxFragments, "分片数最大边界")
	memLimitMiB := flag.Int("mem-limit-mib", 32, "内存硬上限（MiB）")
	latencyGateMS := flag.Float64("latency-gate-ms", 2.0, "100 报文整批重组 p95 耗时门槛（毫秒）")
	reportPath := flag.String("report", "reports/fragment/accept.json", "JSON 报告输出路径，空串不写")
	flag.Parse()

	fmt.Printf("fragment 验收：MTU=%d maxFrags=%d rounds=%d 并发=%dx%d 边界循环=%d 驱逐循环=%d 内存上限=%dMiB 时延门槛=%.2fms\n",
		fragment.MTU, *maxFrags, *rounds, *concWorkers, *concPer, *soakCycles, *evictCycles, *memLimitMiB, *latencyGateMS)

	// 1) 题目原场景：100 报文 + 6 故障 + 全乱序。
	fmt.Println("[1/6] 故障混合场景（100 报文，6 个注入故障，乱序到达）...")
	faults := buildFaultScene()
	scene := evaluateFaultScene(faults, *rounds)
	fmt.Printf("      成功=%d 明确失败=%d 错误内容=%d 类别=%v 结局精确=%v 乱序一致=%v\n",
		scene.Successes, scene.ExplicitFailures, scene.WrongContent, scene.KindCounts,
		scene.OutcomesExact, scene.OOOConsistent)
	fmt.Printf("      朴素无校验对照：2 个翻转报文被静默拼错=%d；按到达顺序裸拼接不符=%d；注入保真=%v\n",
		scene.NaiveCorruptSilent, scene.NaiveArrivalOrder, scene.InjectionFidelityOK)
	fmt.Printf("      重组耗时(含收尾) min=%.3fms p50=%.3f p95=%.3f p99=%.3f max=%.3f（门槛 p95≤%.2f）\n",
		scene.Timing.MinMS, scene.Timing.P50MS, scene.Timing.P95MS, scene.Timing.P99MS,
		scene.Timing.MaxMS, *latencyGateMS)

	// 2) 全健康 100 报文纯吞吐。
	fmt.Println("[2/6] 健康 100 报文吞吐计时...")
	happy := buildHappyScene()
	happyExact, happyTiming := evaluateHappyScene(happy, *rounds)
	fmt.Printf("      内容逐字节正确=%v；min=%.3f p50=%.3f p95=%.3f max=%.3fms\n",
		happyExact, happyTiming.MinMS, happyTiming.P50MS, happyTiming.P95MS, happyTiming.MaxMS)

	// 3) 并发重组计数。
	fmt.Printf("[3/6] 并发重组（%d worker × %d 报文，共享 Reassembler）...\n", *concWorkers, *concPer)
	conc := runConcurrency(*concWorkers, *concPer)
	fmt.Printf("      调用方成功=%d 异常=%d；Stats completed=%d failed=%d；会话残留=%d  held=%dB；恒等式=%v 计数精确=%v\n",
		conc.CallerOK, conc.CallerBad, conc.StatsCompleted, conc.StatsFailed,
		conc.ActiveSessions, conc.BytesHeld, conc.IdentityOK, conc.CountsExact)

	// 4) 最大分片边界顺序长稳。
	fmt.Printf("[4/6] 最大分片边界顺序长稳（每报文恰好 %d 片 / %d 字节，%d 轮，乱序）...\n",
		*maxFrags, *maxFrags*fragment.MTU, *soakCycles)
	bseq := runBoundarySequential(*soakCycles, *maxFrags)
	fmt.Printf("      completed=%d failed=%d 内容错=%d 残留会话=%d held=%dB peak=%dB；首窗中位=%.3fms 尾窗中位=%.3fms p95=%.3fms 退化比=%.2f 不退化=%v\n",
		bseq.Completed, bseq.Failed, bseq.ContentWrong, bseq.ActiveSessions, bseq.BytesHeld, bseq.PeakBytes,
		bseq.FirstMedianMS, bseq.LastMedianMS, bseq.LastP95MS, bseq.DegradationRatio, bseq.NoDegradation)

	// 5) 最大分片边界并发 + TTL 驱逐长稳。
	fmt.Printf("[5/6] 最大分片边界并发（%d worker × %d 轮）与 TTL 驱逐千轮...\n", *boundWorkers, *boundPer)
	bconc := runBoundaryConcurrent(*boundWorkers, *boundPer, *maxFrags)
	fmt.Printf("      并发边界 completed=%d/%d failed=%d 内容错=%d 计数精确=%v\n",
		bconc.Completed, bconc.Messages, bconc.Failed, bconc.ContentWrong, bconc.CountsExact)
	evict := runEvictionSoak(*evictCycles, *maxFrags)
	fmt.Printf("      TTL 驱逐 cycles=%d 超时计数=%d 残留会话=%d held=%dB；Heap %.2f→%.2fMiB（增长 %.2f）clean=%v\n",
		evict.Cycles, evict.TimeoutFailures, evict.ActiveSessions, evict.BytesHeld,
		evict.HeapBeforeMiB, evict.HeapAfterMiB, evict.HeapGrowthMiB, evict.Clean)

	// 6) 内存预算。
	fmt.Printf("[6/6] 内存口径与 %dMiB 硬预算强制实验...\n", *memLimitMiB)
	mem := measureMemory(*memLimitMiB)
	fmt.Printf("      负载 HeapAlloc=%.2fMiB RSS=%.2fMiB(HWM %.2f)；压力峰值记账=%.2fMiB（上限 %dMiB）越界拒绝=%v pass=%v\n",
		mem.WorkloadHeapAllocMiB, mem.RSSMiB, mem.RSSHWM,
		float64(mem.PressurePeakBytes)/miB, *memLimitMiB, mem.LimitEnforced, mem.Pass)

	// ---- 门槛汇总 ----
	gates := map[string]bool{
		"fault_scene_6_explicit_errors": scene.OutcomesExact && scene.ExplicitFailures == 6 &&
			scene.KindCounts[string(fragment.KindChecksum)] == 2 &&
			scene.KindCounts[string(fragment.KindIncomplete)] == 2 &&
			scene.KindCounts[string(fragment.KindConflict)] == 2,
		"zero_wrong_content":              scene.WrongContent == 0 && happyExact,
		"latency_scene100_p95_under_2ms":  scene.Timing.P95MS <= *latencyGateMS,
		"latency_happy100_p95_under_2ms":  happyTiming.P95MS <= *latencyGateMS,
		"ooo_result_consistent":           scene.OOOConsistent && happyExact,
		"concurrency_counts_exact":        conc.CountsExact,
		"max_boundary_longrun_no_degrade": bseq.NoDegradation && bconc.CountsExact && evict.Clean,
		"memory_under_32mib":              mem.Pass,
		"fault_injection_fidelity":        scene.InjectionFidelityOK,
	}
	pass := true
	fmt.Println("\n----- 门槛 -----")
	for name, ok := range gates {
		label := "PASS"
		if !ok {
			label = "FAIL"
			pass = false
		}
		fmt.Printf("  %-34s %s\n", name, label)
	}
	fmt.Printf("汇总：%s\n", gateLabel(pass))

	rep := report{
		GeneratedAt: time.Now().Format(time.RFC3339),
		Config: map[string]any{
			"mtu": fragment.MTU, "messages": sceneMessages, "rounds": *rounds,
			"concWorkers": *concWorkers, "concPerWorker": *concPer,
			"soakCycles": *soakCycles, "boundWorkers": *boundWorkers, "boundPerWorker": *boundPer,
			"evictCycles": *evictCycles, "maxFragments": *maxFrags,
			"memLimitMiB": *memLimitMiB, "latencyGateMS": *latencyGateMS,
		},
		Scene100:           scene,
		Happy100:           &happyReport{ContentExact: happyExact, Timing: happyTiming},
		Concurrency:        conc,
		BoundarySequential: bseq,
		BoundaryConcurrent: bconc,
		Eviction:           evict,
		Memory:             mem,
		Gates:              gates,
		Pass:               pass,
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
		return "全部门槛通过 ✅"
	}
	return "存在未通过门槛 ❌"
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
