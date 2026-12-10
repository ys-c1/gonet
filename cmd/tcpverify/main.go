// Command tcpverify 是 tcpwindow 题目的端到端验收程序：
//
//	go run ./cmd/tcpverify
//
// 它依次运行：题面事故复现（naive 对照）、修复后的窗口流水线（90MB/s
// 建模链路、128MiB 载荷）、并发窗口计数一致性、零窗口长期开合，并测量
// 进程峰值 RSS。所有硬性要求汇总为 gates，任一失败以退出码 1 结束，
// 并把完整指标写成 JSON 报告（默认 reports/tcpwindow/accept.json）。
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"

	"gonet/internal/tcpwindow"
)

const miB = 1 << 20

type memReport struct {
	RSSMiB       float64 `json:"rssMiB"`
	RSSHWMMiB    float64 `json:"rssHwmMiB"`
	HeapAllocMiB float64 `json:"heapAllocMiB"`
	HeapSysMiB   float64 `json:"heapSysMiB"`
	LimitMiB     int     `json:"limitMib"`
	Pass         bool    `json:"pass"`
	Source       string  `json:"source"`
}

type verifyReport struct {
	GeneratedAt   string                      `json:"generatedAt"`
	Host          map[string]any              `json:"host"`
	NaiveIncident tcpwindow.NaiveReport       `json:"naiveIncident"`
	Accept        *tcpwindow.PipelineReport   `json:"acceptPipeline"`
	Concurrency   tcpwindow.ConcurrencyReport `json:"concurrency"`
	Soak          tcpwindow.SoakReport        `json:"zeroWindowSoak"`
	Memory        memReport                   `json:"memory"`
	Gates         map[string]bool             `json:"gates"`
	Pass          bool                        `json:"pass"`
}

func main() {
	acceptBytes := flag.Int("accept-bytes", 128*miB, "验收流水线载荷字节数")
	linkMbps := flag.Float64("link-mbps", 90, "建模链路容量（十进制 MB/s）")
	congMiB := flag.Int("cong-win-mib", 8, "拥塞窗口（MiB）")
	recvMiB := flag.Int("recv-buf-mib", 8, "接收环容量/初始对端窗口（MiB）")
	concWorkers := flag.Int("conc-workers", 16, "并发发送 goroutine 数")
	concPerKiB := flag.Int("conc-per-kib", 256, "每个并发 worker 发送量（KiB）")
	concWindowKiB := flag.Int("conc-window-kib", 1024, "并发场景共享窗口（KiB）")
	soakCycles := flag.Int("soak-cycles", 200, "零窗口开合循环数")
	soakRingKiB := flag.Int("soak-ring-kib", 128, "长稳每轮环容量（KiB）")
	soakChunkKiB := flag.Int("soak-chunk-kib", 16, "长稳块大小（KiB）")
	memLimitMiB := flag.Int("mem-limit-mib", 32, "内存硬上限（MiB，按进程峰值 RSS HWM）")
	reportPath := flag.String("report", "reports/tcpwindow/accept.json", "JSON 报告输出路径，空串不写")
	flag.Parse()

	fmt.Println("tcpwindow 验收：窗口流控 / 零溢出 / 零重传 / 吞吐 / 内存 / 并发一致 / 零窗口长稳")
	fmt.Printf("配置：accept=%dMiB link=%.0fMB/s cong=%dMiB recv=%dMiB 并发=%dx%dKiB(window %dKiB) soak=%d轮(ring %dKiB/chunk %dKiB) mem≤%dMiB\n\n",
		*acceptBytes/miB, *linkMbps, *congMiB, *recvMiB,
		*concWorkers, *concPerKiB, *concWindowKiB,
		*soakCycles, *soakRingKiB, *soakChunkKiB, *memLimitMiB)

	// 1) 题面事故确定性复现 + 朴素停等速率对照。
	fmt.Println("[1/4] 题面事故复现（旧逻辑对照）...")
	naive := tcpwindow.RunNaiveIncident()
	fmt.Printf("      60B 窗口仍发 %dB（超发 %dB）；溢出事件=%d（丢弃 %dB）；RTO 重传=%d；线上总字节=%d\n",
		naive.HeadlineSendBytes, naive.OversentBytes, naive.OverflowEvents,
		naive.OverflowDroppedBytes, naive.Retransmissions, naive.TotalWireBytes)
	fmt.Printf("      朴素逐字节+停等路径实测有效速率=%.2f MB/s（题面观测约 12，链路 90）；事故计数保真=%v\n\n",
		naive.StopWaitGoodputMBps, naive.IncidentFidelity)

	// 2) 修复后的窗口流水线（核心验收）。
	fmt.Println("[2/4] 修复后窗口流水线（严格不超窗 + 接收窗口反馈 + 批量拷贝 + 流水线）...")
	accept := tcpwindow.RunPipeline(tcpwindow.PipelineConfig{
		TotalBytes:    int64(*acceptBytes),
		CongWin:       *congMiB * miB,
		RecvBuffer:    *recvMiB * miB,
		Segment:       tcpwindow.MaxSegment,
		QueueSegs:     8,
		LinkRateMBps:  *linkMbps,
		DrainChunk:    64 << 10,
		VerifyPattern: true,
	})
	m := accept.Metrics
	fmt.Printf("      载荷=%dMiB 用时=%.0fms 有效速率=%.2f MB/s（%.2f MiB/s，门槛 ≥60）\n",
		m.TotalBytes/miB, m.DurationMS, m.GoodputMBps, m.GoodputMiBps)
	fmt.Printf("      sent=%d arrived=%d delivered=%d segments=%d\n",
		m.SentBytes, m.ArrivedBytes, m.DeliveredBytes, m.Segments)
	fmt.Printf("      重传=%d 溢出事件=%d/字节=%d 内容错=%d 窗口违规=%d 最大在途=%dB 零窗等待=%d\n",
		m.Retransmits, m.OverflowEvents, m.OverflowBytes, m.ContentMismatch,
		m.WindowViolations, m.MaxInFlight, m.ZeroWindowWaits)
	fmt.Printf("      结构记账内存上界=%.2f MiB（上限 %d MiB）\n\n",
		float64(m.AccountedBytes)/miB, *memLimitMiB)

	// 3) 并发窗口计数一致性。
	fmt.Println("[3/4] 并发发送窗口计数一致性（多 goroutine 共享 Controller）...")
	conc := tcpwindow.RunConcurrencyStress(tcpwindow.ConcurrencyConfig{
		Workers:        *concWorkers,
		BytesPerWorker: int64(*concPerKiB) * 1024,
		Window:         *concWindowKiB * 1024,
		Chunk:          4 << 10,
	})
	fmt.Printf("      workers=%d 总字节=%d reserved=%d acked=%d 末在途=%d 峰值在途=%d\n",
		conc.Config.Workers, conc.TotalBytes, conc.ReservedBytes, conc.AckedBytes,
		conc.FinalInFlight, conc.MaxInFlight)
	fmt.Printf("      采样越界=%d 控制器违规=%d 等待次数=%d 用时=%.2fms 恒等式=%v\n\n",
		conc.SampledViolations, conc.ControllerViolations, conc.WaitBlocks,
		conc.DurationMS, conc.IdentityOK)

	// 4) 零窗口边界长期运行。
	fmt.Println("[4/4] 零窗口边界长期开合...")
	soak := tcpwindow.RunZeroWindowSoak(tcpwindow.SoakConfig{
		Cycles:    *soakCycles,
		RingBytes: *soakRingKiB * 1024,
		Chunk:     *soakChunkKiB * 1024,
	})
	fmt.Printf("      循环=%d/%d 达零窗=%d 交付=%d/%d 内容错=%d 溢出=%d 违规=%d\n",
		soak.CompletedCycles, soak.Config.Cycles, soak.ZeroReachedCycles,
		soak.DeliveredBytes, soak.TotalBytes, soak.Mismatches,
		soak.OverflowEvents, soak.WindowViolations)
	fmt.Printf("      恢复时延中位 前1/3=%.3fms 后1/3=%.3fms 退化比=%.2f max=%.3fms\n",
		soak.FirstThirdMedianMS, soak.LastThirdMedianMS, soak.DegradationRatio, soak.MaxRecoveryMS)
	fmt.Printf("      goroutine %d→%d（增长 %d）；Heap 漂移比=%.2f；总用时=%.0fms\n\n",
		soak.GoroutinesBefore, soak.GoroutinesAfter, soak.GoroutineGrowth,
		soak.HeapDriftRatio, soak.DurationMS)

	// 内存口径：进程峰值 RSS（VmHWM），强口径。
	mem := measureMemory(*memLimitMiB)
	fmt.Printf("内存：RSS=%.2fMiB 峰值HWM=%.2fMiB（门 ≤%dMiB）HeapAlloc=%.2f HeapSys=%.2f pass=%v（%s）\n\n",
		mem.RSSMiB, mem.RSSHWMMiB, mem.LimitMiB, mem.HeapAllocMiB, mem.HeapSysMiB, mem.Pass, mem.Source)

	// ---- 汇总门：与题面要求逐条对应 ----
	gates := map[string]bool{
		"incident_replay_fidelity_120vs60_3retrans_8overflow": naive.IncidentFidelity,
		"send_within_window": accept.Gates[tcpwindow.GateSentWithinWindow],
		"zero_retransmit":    accept.Gates[tcpwindow.GateZeroRetransmit],
		"zero_buffer_overflow": accept.Gates[tcpwindow.GateZeroOverflow] &&
			soak.Gates["zero_overflow_and_violation"],
		"goodput_ge_60mbps":                   accept.Gates[tcpwindow.GateGoodputAtLeast60],
		"memory_under_32mib":                  mem.Pass && accept.Gates[tcpwindow.GateMemoryUnder32MiB],
		"concurrent_window_counts_consistent": conc.Pass,
		"zero_window_longrun_no_degradation":  soak.Pass,
		"content_exact_end_to_end": accept.Gates[tcpwindow.GateContentExact] &&
			soak.Gates["all_bytes_delivered_exact"],
	}
	pass := true
	fmt.Println("----- 题面门槛 -----")
	for _, name := range sortedKeys(gates) {
		label := "PASS"
		if !gates[name] {
			label = "FAIL"
			pass = false
		}
		fmt.Printf("  %-52s %s\n", name, label)
	}
	fmt.Printf("\n汇总：%s\n", gateLabel(pass))

	rep := verifyReport{
		GeneratedAt:   time.Now().Format(time.RFC3339),
		Host:          hostInfo(),
		NaiveIncident: naive,
		Accept:        accept,
		Concurrency:   conc,
		Soak:          soak,
		Memory:        mem,
		Gates:         gates,
		Pass:          pass,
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

func sortedKeys(m map[string]bool) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	// 固定展示顺序，便于阅读。
	order := []string{
		"incident_replay_fidelity_120vs60_3retrans_8overflow",
		"send_within_window",
		"zero_retransmit",
		"zero_buffer_overflow",
		"goodput_ge_60mbps",
		"memory_under_32mib",
		"concurrent_window_counts_consistent",
		"zero_window_longrun_no_degradation",
		"content_exact_end_to_end",
	}
	out := make([]string, 0, len(keys))
	seen := map[string]bool{}
	for _, k := range order {
		if _, ok := m[k]; ok {
			out = append(out, k)
			seen[k] = true
		}
	}
	for _, k := range keys {
		if !seen[k] {
			out = append(out, k)
		}
	}
	return out
}

func gateLabel(ok bool) string {
	if ok {
		return "全部要求通过 ✅"
	}
	return "存在未通过要求 ❌"
}

func writeReport(path string, r verifyReport) error {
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

func hostInfo() map[string]any {
	info := map[string]any{
		"goVersion": runtime.Version(),
		"goarch":    runtime.GOARCH,
		"goos":      runtime.GOOS,
		"cpus":      runtime.NumCPU(),
	}
	if data, err := os.ReadFile("/proc/meminfo"); err == nil {
		for _, line := range strings.Split(string(data), "\n") {
			if strings.HasPrefix(line, "MemTotal:") {
				fields := strings.Fields(line)
				if len(fields) >= 2 {
					if kb, err := strconv.ParseInt(fields[1], 10, 64); err == nil {
						info["memTotalMiB"] = kb / 1024
					}
				}
				break
			}
		}
	}
	return info
}

// measureMemory 用 /proc/self/status 的 VmRSS/VmHWM 做强口径内存度量，
// 并辅以 runtime 堆统计。非 Linux 环境回退到 runtime 统计。
func measureMemory(limitMiB int) memReport {
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	mem := memReport{
		HeapAllocMiB: float64(ms.HeapAlloc) / miB,
		HeapSysMiB:   float64(ms.HeapSys) / miB,
		LimitMiB:     limitMiB,
		Source:       "/proc/self/status VmRSS/VmHWM",
	}
	data, err := os.ReadFile("/proc/self/status")
	if err != nil {
		mem.RSSMiB = float64(ms.Sys) / miB
		mem.RSSHWMMiB = mem.RSSMiB
		mem.Source = "runtime.MemStats (no /proc)"
	} else {
		for _, line := range strings.Split(string(data), "\n") {
			fields := strings.Fields(line)
			if len(fields) < 2 {
				continue
			}
			switch fields[0] {
			case "VmRSS:":
				if kb, e := strconv.ParseFloat(fields[1], 64); e == nil {
					mem.RSSMiB = kb / 1024
				}
			case "VmHWM:":
				if kb, e := strconv.ParseFloat(fields[1], 64); e == nil {
					mem.RSSHWMMiB = kb / 1024
				}
			}
		}
	}
	mem.Pass = mem.RSSHWMMiB <= float64(limitMiB)
	return mem
}
