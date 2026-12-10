// Command pollerverify 是 internal/poller 的题面验收程序。
//
// 它运行四类场景并把量化门槛结果写入 JSON 报告：
//  1. 确定性事故复现：朴素 ET 单次读漏派发恰好 120 次、p99≈300ms；
//     朴素 LT 全量重派发不丢帧但派发次数放大；
//  2. 修复策略（ET 唤醒 + drain 到 EAGAIN + 长度前缀半包重组 + worker 池）
//     在同一负载下零丢失、序与内容一致、虚拟 p99≤10ms；
//  3. 并发派发计数精确（32 FD × 250 帧 × 8 worker，atomic 计数恒等）；
//  4. 20000 帧随机半包切分长稳、16MiB 内存预算与强制上限；
//  5. 本机真实墙钟 p99≤10ms、事件驱动循环单核占用≤20%（rusage 实测），
//     并以朴素 LT 忙轮询作为高占用对照。
//
// 任一硬门不满足则以非零状态退出，供 scripts/verify_poller.sh 与
// 平台生成的验证脚本直接判定。
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"gonet/internal/poller"
)

const taskUID = "reczz28juwxRarHN"

type verifyReport struct {
	TaskUID     string                  `json:"taskUid"`
	GeneratedAt string                  `json:"generatedAt"`
	GoVersion   string                  `json:"goVersion"`
	Acceptance  *poller.AcceptReport    `json:"acceptance"`
	Realtime    *poller.RealtimeReport  `json:"realtime"`
	Occupancy   *poller.OccupancyReport `json:"occupancy"`
	Gates       map[string]bool         `json:"gates"`
	Pass        bool                    `json:"pass"`
}

func main() {
	reportPath := flag.String("report", "reports/poller/accept.json", "JSON 报告输出路径")
	summaryPath := flag.String("summary", "reports/poller/SUMMARY.md", "Markdown 汇总输出路径")
	quick := flag.Bool("quick", false, "快速模式（缩小长稳/实时规模，用于冒烟）")
	rtFrames := flag.Int("rt-frames", 4000, "真实时延场景帧数")
	rtFDs := flag.Int("rt-fds", 64, "真实时延场景 FD 数")
	rtGateMS := flag.Float64("rt-gate-ms", 10, "真实 p99 读/派发时延硬门（毫秒）")
	occDurationMS := flag.Int("occ-duration-ms", 1500, "占用测量每阶段时长（毫秒）")
	occFPS := flag.Int("occ-fps", 1000, "占用场景请求注入速率（帧/秒，受定时器粒度钳制）")
	occGatePct := flag.Float64("occ-gate-pct", 20, "事件驱动循环单核占用硬门（%）")
	flag.Parse()

	cfg := poller.DefaultAcceptConfig()
	if *quick {
		cfg.ConcurrencyPerFD = 64
		cfg.SoakFrames = 2000
		*rtFrames = 500
		*occDurationMS = 400
	}

	fmt.Println("============================================================")
	fmt.Println(" poller 验收：边沿/水平触发派发修复（ET + drain-to-EAGAIN）")
	fmt.Printf(" 任务 UID=%s  时间=%s\n", taskUID, time.Now().Format(time.RFC3339))
	fmt.Println("============================================================")

	fmt.Println("[1/5] 确定性事故复现 + 修复策略全场景（120 事件 / 480 帧）...")
	acc := poller.RunAcceptance(cfg)
	printDiagnosis(acc)
	printFixed(acc)
	printConcurrency(acc)
	printSoakMemory(acc)

	fmt.Println("[2/5] 本机真实墙钟时延场景（goroutine + ChanWaiter + Dispatcher）...")
	rt, err := poller.RunRealtimeSLA(*rtFrames, *rtFDs, *rtGateMS)
	if err != nil {
		fmt.Fprintf(os.Stderr, "实时时延场景失败：%v\n", err)
		os.Exit(1)
	}
	fmt.Printf("      发送=%d 交付=%d 内容一致=%v；p50=%.4fms p95=%.4f p99=%.4f max=%.4f（门 p99≤%.0fms）-> %s\n",
		rt.Sent, rt.Delivered, rt.ContentExact, rt.Latency.P50MS, rt.Latency.P95MS, rt.Latency.P99MS,
		rt.Latency.MaxMS, rt.GateP99MS, gateLabel(rt.Pass))

	fmt.Println("[3/5] CPU 占用实测（rusage，单核口径；固定事件驱动 vs 朴素 LT 忙轮询）...")
	occ, err := poller.MeasureOccupancy(time.Duration(*occDurationMS)*time.Millisecond, *occFPS, 64, *occGatePct)
	if err != nil {
		fmt.Fprintf(os.Stderr, "占用测量失败：%v\n", err)
		os.Exit(1)
	}
	fmt.Printf("      固定 ET-drain：CPU/墙钟=%.2f%% 单核（注入 %d / 交付 %d 帧，门≤%.0f%%）-> %s\n",
		occ.FixedCorePct, occ.FixedInjected, occ.FixedFrames, occ.FixedGatePct, gateLabel(occ.FixedPass))
	fmt.Printf("      朴素 LT 忙轮询对照：CPU/墙钟=%.2f%% 单核（%d 轮 / 注入 %d / 拼帧 %d）对照显著=%v\n",
		occ.SpinCorePct, occ.SpinRounds, occ.SpinInjected, occ.SpinFrames, occ.SpinContrastOK)

	fmt.Println("[4/5] 汇总硬门...")
	gates := buildGates(acc, rt, occ)
	pass := true
	for name, ok := range gates {
		fmt.Printf("  %-42s %s\n", name, gateLabel(ok))
		if !ok {
			pass = false
		}
	}
	fmt.Printf("汇总：%s\n", gateLabel(pass))

	rep := verifyReport{
		TaskUID:     taskUID,
		GeneratedAt: time.Now().Format(time.RFC3339),
		GoVersion:   goVersion(),
		Acceptance:  acc,
		Realtime:    rt,
		Occupancy:   occ,
		Gates:       gates,
		Pass:        pass,
	}
	if *reportPath != "" {
		if err := writeJSON(*reportPath, rep); err != nil {
			fmt.Fprintf(os.Stderr, "写 JSON 报告失败：%v\n", err)
			os.Exit(1)
		}
		fmt.Printf("[5/5] JSON 报告已写入 %s\n", *reportPath)
	}
	if *summaryPath != "" {
		if err := writeSummary(*summaryPath, &rep); err != nil {
			fmt.Fprintf(os.Stderr, "写 SUMMARY 失败：%v\n", err)
			os.Exit(1)
		}
		fmt.Printf("      Markdown 汇总已写入 %s\n", *summaryPath)
	}
	if !pass {
		os.Exit(1)
	}
}

func buildGates(acc *poller.AcceptReport, rt *poller.RealtimeReport, occ *poller.OccupancyReport) map[string]bool {
	gates := map[string]bool{}
	for _, c := range acc.Checks {
		if c.Hard {
			gates[c.Name] = c.Pass
		}
	}
	gates["realtime_p99_le_10ms"] = rt.Pass
	gates["occupancy_fixed_le_20pct"] = occ.FixedPass
	gates["occupancy_lt_spin_contrast"] = occ.SpinContrastOK
	return gates
}

func printDiagnosis(acc *poller.AcceptReport) {
	e := acc.Diagnosis.ETNaive
	l := acc.Diagnosis.LTNaive
	fmt.Printf("      [ET 朴素对照] 唤醒事件=%d 漏派发=%d（题面 120）交付=%d；虚拟 p99=%.1fms（题面≈300）\n",
		acc.Config.Clusters*acc.Config.BatchesPerCluster, e.MissedEvents, e.Delivered, e.Latency.P99MS)
	fmt.Printf("      [LT 朴素对照] 漏派发=%d 轮数=%d 派发调用=%d 每帧平均派发=%.2f 次；模型忙等占比≈%.1f%%\n",
		l.MissedEvents, l.Rounds, l.DispatchCalls, l.RedundantPerFrame, l.ModeledBusyPct)
}

func printFixed(acc *poller.AcceptReport) {
	f := acc.Fixed
	fmt.Printf("      [修复 ET-drain] 发送=%d 交付=%d 不一致=%d；虚拟 p50=%.4f p99=%.4f max=%.4f ms；记账峰值=%dB\n",
		f.SentFrames, f.Delivered, f.SeqMismatch, f.Latency.P50MS, f.Latency.P99MS, f.Latency.MaxMS, f.MemPeakBytes)
	c := f.Stats
	fmt.Printf("      计数：轮=%d 唤醒=%d 就绪FD=%d 读调用=%d 读字节=%d drain循环=%d EAGAIN=%d 帧=%d 派发=%d 错误=%d\n",
		c.Rounds, c.Notifications, c.ReadyFDs, c.ReadCalls, c.BytesRead, c.DrainLoops, c.WouldBlock,
		c.Frames, c.Dispatched, c.Errors)
}

func printConcurrency(acc *poller.AcceptReport) {
	c := acc.Concurrency
	fmt.Printf("      [并发派发] %d worker × %d FD × %d 帧：发送=%d 登记=%d 唯一序号=%d 坏/重=%d；计数恒等=%v\n",
		c.Workers, c.FDs, c.PerFD, c.Sent, c.RecorderSeen, c.UniqueSeqs, c.ContentBad, c.CountersExact)
}

func printSoakMemory(acc *poller.AcceptReport) {
	s := acc.Soak
	m := acc.Memory
	fmt.Printf("      [半包长稳] %d 帧 / %d 随机块：交付=%d 坏帧=%d 残留=%dB 错误=%d；堆 %.2f→%.2fMiB\n",
		s.Frames, s.ChunksFed, s.Delivered, s.ContentBad, s.ResidualBytes, s.Errors, s.HeapBeforeMiB, s.HeapAfterMiB)
	fmt.Printf("      [内存] 16MiB 门：默认配置静态上界=%.2fMiB；固定峰值=%dB 长稳峰值=%dB；预算守卫拒绝=%d 次有效=%v；RSS≈%.1fMiB(诊断)\n",
		float64(m.DefaultBoundBytes)/poller.MiB, m.FixedPeakBytes, m.SoakPeakBytes, m.BudgetRejects, m.BudgetGuardWorks, m.RSSMiB)
}

func gateLabel(ok bool) string {
	if ok {
		return "PASS"
	}
	return "FAIL"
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
	return os.WriteFile(path, b, 0o644)
}

func writeSummary(path string, rep *verifyReport) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	var sb []byte
	w := func(format string, args ...any) { sb = append(sb, fmt.Sprintf(format, args...)...) }
	w("# poller 事件派发修复 —— 验收汇总\n\n")
	w("- 任务 UID：`%s`\n", rep.TaskUID)
	w("- 生成时间：%s　Go：%s\n", rep.GeneratedAt, rep.GoVersion)
	w("- 判定：全部硬门通过为 **PASS**；阈值全部取自题面（不丢事件、p99≤10ms、占用≤20%%、内存≤16MB）。\n\n")
	w("## 硬门结果\n\n| 门 | 结果 |\n|---|---|\n")
	for name, ok := range rep.Gates {
		mark := "✅ PASS"
		if !ok {
			mark = "❌ FAIL"
		}
		w("| `%s` | %s |\n", name, mark)
	}
	w("\n## 事故复现（确定性模型）\n\n")
	e := rep.Acceptance.Diagnosis.ETNaive
	l := rep.Acceptance.Diagnosis.LTNaive
	w("- 朴素 ET 单次读不排空：漏派发 **%d** 次（题面 120），虚拟 p99 **%.1f ms**（题面 300ms）。\n", e.MissedEvents, e.Latency.P99MS)
	w("- 朴素 LT 全量重派发：漏派发 0，但 %d 轮中全表扫描 FD **%d** 次、派发调用 **%d** 次（每帧平均派发 %.2f 次）；这种不阻塞的忙轮询形态本机实测单核占用约 **%.0f%%**（见下），对应题面 LT 占用 65%% 的放大机制。\n",
		l.Rounds, l.ScanCalls, l.DispatchCalls, l.RedundantPerFrame, rep.Occupancy.SpinCorePct)
	f := rep.Acceptance.Fixed
	w("- 修复路径（ET + drain-to-EAGAIN + 半包重组）：发送 %d / 交付 %d / 不一致 %d，虚拟 p99 %.4f ms。\n\n", f.SentFrames, f.Delivered, f.SeqMismatch, f.Latency.P99MS)
	w("## 本机实测\n\n")
	w("- 真实墙钟 p99：**%.4f ms**（%d 帧，门 ≤ %.0f ms，内容一致=%v）。\n", rep.Realtime.Latency.P99MS, rep.Realtime.Frames, rep.Realtime.GateP99MS, rep.Realtime.ContentExact)
	w("- CPU 占用（rusage 单核口径，%.0fms/阶段，请求 %d 帧/s）：固定 ET-drain **%.2f%%**（注入 %d/交付 %d，门 ≤ %.0f%%）；朴素 LT 忙轮询对照 **%.2f%%**（%d 轮）。\n",
		rep.Occupancy.DurationMS, rep.Occupancy.TargetFPS, rep.Occupancy.FixedCorePct,
		rep.Occupancy.FixedInjected, rep.Occupancy.FixedFrames, rep.Occupancy.FixedGatePct,
		rep.Occupancy.SpinCorePct, rep.Occupancy.SpinRounds)
	s := rep.Acceptance.Soak
	m := rep.Acceptance.Memory
	w("- 半包长稳：%d 帧 / %d 随机块，坏帧 %d，残留 %dB；堆 %.2f→%.2f MiB。\n", s.Frames, s.ChunksFed, s.ContentBad, s.ResidualBytes, s.HeapBeforeMiB, s.HeapAfterMiB)
	w("- 内存：默认配置静态上界 %.2f MiB，场景峰值固定 %dB / 长稳 %dB，预算守卫拒绝 %d 次；RSS ≈ %.1f MiB（含 Go 运行时，诊断项）。\n\n",
		float64(m.DefaultBoundBytes)/poller.MiB, m.FixedPeakBytes, m.SoakPeakBytes, m.BudgetRejects, m.RSSMiB)
	w("## 复现命令\n\n```bash\nbash scripts/verify_poller.sh\n# 或单独运行\ngo test -race -count=1 ./internal/poller/\ngo run ./cmd/pollerverify -report reports/poller/accept.json\n```\n")
	return os.WriteFile(path, sb, 0o644)
}
