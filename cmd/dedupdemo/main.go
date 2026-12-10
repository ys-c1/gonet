// Command dedupdemo 用题面的事故数字对 internal/dedup 做可复现验收：
// 同一批消息重复投递 1200 次、进程重启后 8000 条重复、单次判定延迟、
// 64MB 内存上限、并发计数、滑动边界长跑不退化，并与无淘汰的朴素 map
// 做对照。所有门禁失败都会以非零退出码结束。
//
// 用法：
//
//	go run ./cmd/dedupdemo                 运行全部进程内验收并打印实测数字
//	go run ./cmd/dedupdemo seed  --state F --keys 20000 --redeliver 1200
//	go run ./cmd/dedupdemo verify --state F --dup 8000
//
// seed 与 verify 是两个独立进程，配合 scripts/dedup-check.sh 构成
// 真实的“写快照 → 进程退出 → 新进程加载”重启验证。
package main

import (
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

	"gonet/internal/dedup"
)

const (
	incidentBatch     = 20000
	incidentRedeliver = 1200
	incidentTTL       = 100_000 // 逻辑时间单位；1200 轮时钟推进远小于窗口
	restartDupCount   = 8000
	latencySamples    = 200_000
	memoryProbeKeys   = 200_000
	longRunSteps      = 100_000
)

type reporter struct{ failures int }

func (r *reporter) stage(name string) { fmt.Printf("\n===== %s =====\n", name) }

func (r *reporter) passf(format string, args ...any) {
	fmt.Printf("  [PASS] "+format+"\n", args...)
}

func (r *reporter) failf(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "  [FAIL] "+format+"\n", args...)
	r.failures++
}

func (r *reporter) gate(cond bool, format string, args ...any) {
	if cond {
		r.passf(format, args...)
	} else {
		r.failf(format, args...)
	}
}

func main() {
	switch {
	case len(os.Args) >= 2 && os.Args[1] == "seed":
		runSeed(os.Args[2:])
	case len(os.Args) >= 2 && os.Args[1] == "verify":
		runVerify(os.Args[2:])
	case len(os.Args) >= 2 && (os.Args[1] == "-h" || os.Args[1] == "--help" || os.Args[1] == "help"):
		usage()
	default:
		runAll()
	}
}

func usage() {
	fmt.Println(`dedupdemo —— 去重窗口事故场景验收

用法:
  dedupdemo                     运行全部进程内验收（六个需求点 + 朴素对照）
  dedupdemo seed  --state PATH  生成 1200 次重复投递场景并保存快照
                  [--keys 20000] [--redeliver 1200] [--ttl 100000]
  dedupdemo verify --state PATH  新进程加载快照并验证重启后重复拦截
                  [--dup 8000] [--keys 20000]`)
}

func mustWindow(ttl int) *dedup.Window {
	w, err := dedup.New(ttl)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	return w
}

// runAll 是单进程内的完整证据链。
func runAll() {
	r := &reporter{}
	fmt.Printf("gonet dedup 验收  go=%s %s/%s CPU=%d 时间=%s\n",
		runtime.Version(), runtime.GOOS, runtime.GOARCH, runtime.NumCPU(),
		time.Now().Format("2006-01-02 15:04:05"))

	keys := make([]string, incidentBatch)
	for b := range keys {
		keys[b] = "msg-" + strconv.Itoa(b)
	}

	// 阶段 1：1200 次重复投递，全部拦住且计数精确。
	r.stage(fmt.Sprintf("阶段1 事故复现：%d 条消息 × 每条重复投递 %d 次", incidentBatch, incidentRedeliver))
	w := mustWindow(incidentTTL)
	var acc, dup int64
	t0 := time.Now()
	for round := 0; round < incidentRedeliver; round++ {
		now := round
		for b := 0; b < incidentBatch; b++ {
			if w.Seen(keys[b], now) {
				dup++
			} else {
				acc++
			}
		}
	}
	waveDur := time.Since(t0)
	st := w.Stats()
	fmt.Printf("  总判定 %d，耗时 %s（%.1f 万次判定/秒）；放行 %d，拦截 %d\n",
		incidentBatch*incidentRedeliver, waveDur,
		float64(incidentBatch*incidentRedeliver)/waveDur.Seconds()/1e4, acc, dup)
	r.gate(acc == incidentBatch, "首次放行数=%d（期望 %d）", acc, incidentBatch)
	wantDup := int64(incidentBatch * (incidentRedeliver - 1))
	r.gate(dup == wantDup, "重复拦截数=%d（期望 %d）", dup, wantDup)
	r.gate(st.Checks == int64(incidentBatch*incidentRedeliver) && st.Accepted == acc && st.Duplicates == dup,
		"窗口原子计数与返回值聚合一致：Checks=%d Accepted=%d Duplicates=%d", st.Checks, st.Accepted, st.Duplicates)

	single := mustWindow(incidentTTL)
	first := single.Seen("msg-0", 0)
	singleBlocked := 0
	for round := 1; round < incidentRedeliver; round++ {
		if single.Seen("msg-0", round) {
			singleBlocked++
		}
	}
	r.gate(!first && singleBlocked == incidentRedeliver-1,
		"单键连投 %d 次：第 1 次放行，后 %d 次全部拦截（实测 %d）",
		incidentRedeliver, incidentRedeliver-1, singleBlocked)

	// 阶段 2：快照落盘 + 重新加载，模拟进程重启后 8000 条重复。
	r.stage(fmt.Sprintf("阶段2 重启持久化：快照保存 → LoadFile 重建 → 重启后 %d 条重复", restartDupCount))
	statePath := filepath.Join(os.TempDir(), fmt.Sprintf("gonet-dedup-demo-%d.bin", time.Now().UnixNano()))
	defer os.Remove(statePath)
	pw, err := dedup.NewFile(incidentTTL, statePath)
	if err != nil {
		r.failf("创建持久化窗口失败：%v", err)
	} else {
		for b := 0; b < incidentBatch; b++ {
			pw.Seen(keys[b], 0)
		}
		if err := pw.Close(); err != nil {
			r.failf("快照保存失败：%v", err)
		}
		if info, err := os.Stat(statePath); err == nil {
			fmt.Printf("  快照文件 %s 大小 %d 字节（魔数+版本+CRC32+原子 rename）\n", statePath, info.Size())
		}
		rw, err := dedup.LoadFile(statePath)
		if err != nil {
			r.failf("重启加载快照失败：%v", err)
		} else {
			restoredKeys := rw.Len()
			afterBlocked := 0
			for i := 0; i < restartDupCount; i++ {
				if rw.Seen(keys[i%incidentBatch], i+1) {
					afterBlocked++
				}
			}
			newKeyBlocked := rw.Seen("msg-post-restart-new", restartDupCount+1000)
			fmt.Printf("  重启恢复键数=%d；%d 条重启后重复拦截=%d；新消息判定重复=%v（应为 false）；放行新键后 Len=%d\n",
				restoredKeys, restartDupCount, afterBlocked, newKeyBlocked, rw.Len())
			r.gate(restoredKeys == incidentBatch, "快照恢复键数=%d（期望 %d）", restoredKeys, incidentBatch)
			r.gate(afterBlocked == restartDupCount, "重启后 %d 条重复全部拦住（实测 %d）", restartDupCount, afterBlocked)
			r.gate(!newKeyBlocked, "重启后的真正新消息正常放行，没有误杀")
		}
	}

	// 阶段 3：单次判定延迟分布（重复命中热路径，逐次计时）。
	r.stage(fmt.Sprintf("阶段3 单次判定延迟：%d 次重复命中逐次计时", latencySamples))
	latW := mustWindow(1_000_000_000)
	latKeys := make([]string, 4096)
	for i := range latKeys {
		latKeys[i] = "hot-" + strconv.Itoa(i)
		latW.Seen(latKeys[i], 0)
	}
	durs := make([]int64, latencySamples)
	for i := 0; i < latencySamples; i++ {
		t := time.Now()
		latW.Seen(latKeys[i%len(latKeys)], 1)
		durs[i] = time.Since(t).Nanoseconds()
	}
	avg := int64(0)
	for _, d := range durs {
		avg += d
	}
	avg /= latencySamples
	p50 := percentileNS(durs, 0.50)
	p99 := percentileNS(durs, 0.99)
	p999 := percentileNS(durs, 0.999)
	maxD := percentileNS(durs, 1.0)
	fmt.Printf("  avg=%dns p50=%dns p99=%dns p999=%dns max=%dns（1ms=1000000ns）\n", avg, p50, p99, p999, maxD)
	r.gate(p99 < 1_000_000, "p99 单次判定 %dns < 1ms", p99)
	r.gate(maxD < 1_000_000, "最大单次判定 %dns < 1ms", maxD)

	// 阶段 4：内存上限，20 万存活键下读进程 RSS。
	r.stage(fmt.Sprintf("阶段4 内存占用：%d 个存活键 + 强制 GC 后读 VmRSS", memoryProbeKeys))
	memW := mustWindow(60_000)
	for i := 0; i < memoryProbeKeys; i++ {
		memW.Seen("mem-"+pad8(i), 0)
	}
	runtime.GC()
	runtime.GC()
	debug.FreeOSMemory()
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	rss := readRSSBytes()
	fmt.Printf("  窗口键数=%d；HeapAlloc=%.2fMiB HeapInuse=%.2fMiB Sys=%.2fMiB VmRSS=%.2fMiB\n",
		memW.Len(), bytesToMiB(ms.HeapAlloc), bytesToMiB(ms.HeapInuse), bytesToMiB(ms.Sys), bytesToMiB(rss))
	r.gate(rss > 0 && rss < 64<<20, "进程 VmRSS=%.2fMiB < 64MiB", bytesToMiB(rss))

	// 阶段 5：16 worker 并发投递，返回值聚合与窗口计数逐分对齐。
	r.stage("阶段5 并发投递计数：16 workers × 20000 次，固定逻辑时钟")
	cw := mustWindow(1000)
	const workers = 16
	const sharedCalls = 4000
	const privateKeys = 2500
	const privateCalls = privateKeys * 4
	const globalKeys = 777
	const globalCalls = 6000
	perWorker := sharedCalls + privateCalls + globalCalls
	var wg sync.WaitGroup
	var retDup, retAcc atomic.Int64
	barrier := make(chan struct{})
	t0 = time.Now()
	for g := 0; g < workers; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			<-barrier
			var d, a int64
			for i := 0; i < sharedCalls; i++ {
				if cw.Seen("shared-"+strconv.Itoa(i%1000), 7) {
					d++
				} else {
					a++
				}
			}
			for i := 0; i < privateCalls; i++ {
				key := "w" + strconv.Itoa(g) + "-priv-" + strconv.Itoa(i%privateKeys)
				if cw.Seen(key, 7) {
					d++
				} else {
					a++
				}
			}
			for i := 0; i < globalCalls; i++ {
				if cw.Seen("global-"+strconv.Itoa(i%globalKeys), 7) {
					d++
				} else {
					a++
				}
			}
			retDup.Add(d)
			retAcc.Add(a)
		}(g)
	}
	close(barrier)
	wg.Wait()
	concDur := time.Since(t0)
	cst := cw.Stats()
	wantAccepted := int64(1000 + workers*privateKeys + globalKeys)
	totalCalls := int64(workers * perWorker)
	fmt.Printf("  总判定=%d 耗时=%s（%.1f 万次/秒）；Stats Checks/Accepted/Duplicates=%d/%d/%d；返回聚合=%d/%d；Len=%d\n",
		totalCalls, concDur,
		float64(totalCalls)/concDur.Seconds()/1e4,
		cst.Checks, cst.Accepted, cst.Duplicates, retAcc.Load(), retDup.Load(), cw.Len())
	r.gate(cst.Checks == totalCalls, "并发判定总数=%d 精确", totalCalls)
	r.gate(cst.Accepted == wantAccepted && cst.Duplicates == totalCalls-wantAccepted,
		"并发下放行=%d（期望不同键 %d）、拦截=%d（期望 %d）",
		cst.Accepted, wantAccepted, cst.Duplicates, totalCalls-wantAccepted)
	r.gate(cst.Accepted == retAcc.Load() && cst.Duplicates == retDup.Load(),
		"窗口计数与各 goroutine 返回值聚合完全一致")
	r.gate(int64(cw.Len()) == wantAccepted, "并发结束窗口键数=%d（期望 %d）", cw.Len(), wantAccepted)

	// 阶段 6：长跑滑动边界，键永不复用，检验有界淘汰与耗时不退化；
	// 旁边放一个骨架式朴素 map（无自动淘汰）做对照。
	r.stage(fmt.Sprintf("阶段6 滑动边界长跑：%d 个不同键、ttl=1000，对照朴素 map", longRunSteps))
	lw := mustWindow(1000)
	maxLen := 0
	tFirst := time.Now()
	for s := 0; s < 20000; s++ {
		lw.Seen("run-"+strconv.Itoa(s), s)
	}
	firstStepAvg := time.Since(tFirst) / 20000
	for s := 20000; s < 80000; s++ {
		lw.Seen("run-"+strconv.Itoa(s), s)
		if s%1000 == 999 {
			lw.Prune(s)
		}
	}
	tLast := time.Now()
	for s := 80000; s < longRunSteps; s++ {
		lw.Seen("run-"+strconv.Itoa(s), s)
		if s%1000 == 999 {
			lw.Prune(s)
			if l := lw.Len(); l > maxLen {
				maxLen = l
			}
		}
	}
	lastStepAvg := time.Since(tLast) / 20000
	lst := lw.Stats()
	ratio := float64(lastStepAvg) / float64(firstStepAvg)
	fmt.Printf("  本实现：前 2 万步均耗 %dns/步，后 2 万步均耗 %dns/步，退化比 %.2fx；Len 采样峰值=%d；累计淘汰=%d\n",
		firstStepAvg.Nanoseconds(), lastStepAvg.Nanoseconds(), ratio, maxLen, lst.Pruned)
	r.gate(maxLen <= 1000+64, "长跑 Len 峰值=%d 有界（ttl=1000，容忍 64 批次滞后）", maxLen)
	r.gate(ratio < 4, "前后段单步耗时退化比 %.2fx < 4，长期运行不退化", ratio)

	naive := &naiveWindow{ttl: 1000, seen: make(map[string]int64)}
	for s := 0; s < longRunSteps; s++ {
		naive.Seen("naive-"+strconv.Itoa(s), int64(s))
	}
	naiveLen := len(naive.seen)
	tp := time.Now()
	naivePruned := naive.Prune(longRunSteps)
	naivePruneDur := time.Since(tp)
	tp = time.Now()
	ourPruned := lw.Prune(longRunSteps + 1)
	ourPruneDur := time.Since(tp)
	fmt.Printf("  朴素 map（无自动淘汰）：%d 步后 Len=%d（键只增不减），末尾全表 Prune 删除 %d 条耗时 %s\n",
		longRunSteps, naiveLen, naivePruned, naivePruneDur)
	fmt.Printf("  本实现末尾 Prune 删除 %d 条耗时 %s（队列增量排空）\n", ourPruned, ourPruneDur)
	r.gate(naiveLen == longRunSteps && maxLen < naiveLen/10,
		"对照成立：朴素实现无界增长到 %d，本实现峰值仅 %d", naiveLen, maxLen)

	if r.failures > 0 {
		fmt.Fprintf(os.Stderr, "\nDEDUP_DEMO_RESULT=FAIL  未通过门禁 %d 项\n", r.failures)
		os.Exit(1)
	}
	fmt.Println("\nDEDUP_DEMO_RESULT=PASS  六项要求全部有实测数字且门禁通过")
}

// runSeed 是跨进程重启验证的第一阶段：跑事故投递并保存快照后退出。
func runSeed(args []string) {
	fs := flag.NewFlagSet("seed", flag.ExitOnError)
	state := fs.String("state", "", "快照文件路径（必填）")
	keysN := fs.Int("keys", incidentBatch, "批次消息数")
	redeliver := fs.Int("redeliver", incidentRedeliver, "每条消息重复投递次数")
	ttlV := fs.Int("ttl", incidentTTL, "窗口长度（逻辑时间单位）")
	if err := fs.Parse(args); err != nil {
		os.Exit(2)
	}
	if *state == "" {
		fmt.Fprintln(os.Stderr, "seed 需要 --state <路径>")
		usage()
		os.Exit(2)
	}
	w, err := dedup.NewFile(*ttlV, *state)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	keyList := make([]string, *keysN)
	for b := range keyList {
		keyList[b] = "msg-" + strconv.Itoa(b)
	}
	var acc, dup int64
	t0 := time.Now()
	for round := 0; round < *redeliver; round++ {
		for b := 0; b < *keysN; b++ {
			if w.Seen(keyList[b], round) {
				dup++
			} else {
				acc++
			}
		}
	}
	waveDur := time.Since(t0)
	if err := w.Close(); err != nil {
		fmt.Fprintln(os.Stderr, "保存快照失败：", err)
		os.Exit(1)
	}
	info, _ := os.Stat(*state)
	fmt.Printf("SEED_OK state=%s keys=%d redeliver=%d total=%d accepted=%d duplicates=%d elapsed=%s snapshotBytes=%d\n",
		*state, *keysN, *redeliver, *keysN**redeliver, acc, dup, waveDur, info.Size())
	if acc != int64(*keysN) || dup != int64(*keysN)*int64(*redeliver)-int64(*keysN) {
		fmt.Fprintln(os.Stderr, "seed 计数不符合预期")
		os.Exit(1)
	}
}

// runVerify 是跨进程重启验证的第二阶段：新进程加载快照并投递 8000 条重复。
func runVerify(args []string) {
	fs := flag.NewFlagSet("verify", flag.ExitOnError)
	state := fs.String("state", "", "快照文件路径（必填）")
	dupN := fs.Int("dup", restartDupCount, "重启后重复投递条数")
	keysN := fs.Int("keys", incidentBatch, "种子批次消息数")
	if err := fs.Parse(args); err != nil {
		os.Exit(2)
	}
	if *state == "" {
		fmt.Fprintln(os.Stderr, "verify 需要 --state <路径>")
		usage()
		os.Exit(2)
	}
	w, err := dedup.LoadFile(*state)
	if err != nil {
		fmt.Fprintln(os.Stderr, "加载快照失败：", err)
		os.Exit(1)
	}
	restoredKeys := w.Len()
	blocked := 0
	for i := 0; i < *dupN; i++ {
		key := "msg-" + strconv.Itoa(i%*keysN)
		if w.Seen(key, i+1) {
			blocked++
		} else {
			fmt.Fprintf(os.Stderr, "重启后第 %d 条重复被放行：%s\n", i, key)
			os.Exit(1)
		}
	}
	newKey := "msg-post-restart-" + strconv.FormatInt(time.Now().UnixNano(), 10)
	newBlocked := w.Seen(newKey, int(*dupN)+1000)
	fmt.Printf("VERIFY_OK state=%s restoredKeys=%d duplicates=%d blocked=%d newMessageBlocked=%v finalLen=%d\n",
		*state, restoredKeys, *dupN, blocked, newBlocked, w.Len())
	if blocked != *dupN || newBlocked {
		fmt.Fprintln(os.Stderr, "verify 门禁失败：重复未全拦或新消息被误杀")
		os.Exit(1)
	}
}

// naiveWindow 是题面事故中那种最简单的 map 窗口：只记一个时间戳，
// 自身不做淘汰，Prune 全表扫描。仅用于对照实验，不放在生产包里。
type naiveWindow struct {
	ttl  int64
	seen map[string]int64
}

func (n *naiveWindow) Seen(key string, now int64) bool {
	if at, ok := n.seen[key]; ok && now-at < n.ttl {
		return true
	}
	n.seen[key] = now
	return false
}

func (n *naiveWindow) Prune(now int64) int {
	del := 0
	for k, at := range n.seen {
		if now-at >= n.ttl {
			delete(n.seen, k)
			del++
		}
	}
	return del
}

func percentileNS(d []int64, p float64) int64 {
	cp := append([]int64(nil), d...)
	sort.Slice(cp, func(i, j int) bool { return cp[i] < cp[j] })
	idx := int(float64(len(cp)-1) * p)
	if idx < 0 {
		idx = 0
	}
	if idx >= len(cp) {
		idx = len(cp) - 1
	}
	return cp[idx]
}

func pad8(i int) string {
	s := strconv.Itoa(i)
	if len(s) >= 8 {
		return s
	}
	return strings.Repeat("0", 8-len(s)) + s
}

func bytesToMiB(b uint64) float64 { return float64(b) / (1024 * 1024) }

// readRSSBytes 从 Linux /proc/self/status 读 VmRSS；非 Linux 或读取失败
// 返回 0，调用方据此跳过内存门禁而不是编造数字。
func readRSSBytes() uint64 {
	data, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return 0
	}
	for _, line := range strings.Split(string(data), "\n") {
		if strings.HasPrefix(line, "VmRSS:") {
			var kb uint64
			if _, err := fmt.Sscanf(line, "VmRSS: %d kB", &kb); err == nil {
				return kb * 1024
			}
		}
	}
	return 0
}
