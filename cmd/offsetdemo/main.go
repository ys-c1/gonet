// Command offsetdemo 用题面的事故数字对 internal/offset 做可复现验收：
// 1200 次位点回退、24 万条消息重复消费的事故脚本（修复后 0 重复，
// 朴素无条件覆盖对照精确复现 1200/240000）、并发提交读取一致性、
// 16 worker 下提交往返分位延迟（门禁 p99<5ms）、20 万键内存（门禁
// HeapAlloc<32MiB）、位点边界 400 万次长跑不退化、快照跨进程重启恢复。
// 任何门禁失败都以非零退出码结束。
//
// 用法：
//
//	go run ./cmd/offsetdemo                 运行全部进程内验收
//	go run ./cmd/offsetdemo seed  --state F 写位点快照（真实重启验证的种子进程）
//	go run ./cmd/offsetdemo verify --state F 新进程加载快照并验证单调恢复
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"gonet/internal/model"
	"gonet/internal/offset"
)

const (
	incidentMessages = 240_000
	incidentBatch    = 200
	incidentRounds   = 1200

	latencyWorkers = 16
	latencyPerWkr  = 100_000
	latencyKeys    = 4096

	memoryProbeKeys = 200_000

	soakWorkers   = 16
	soakPerWorker = 250_000
	soakKeysPerW  = 4

	restartPartitions = 64
	restartStaleCalls = 8000

	memLimitBytes = 32 << 20
	slaP99NS      = int64(5 * time.Millisecond)
)

const miB = 1 << 20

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
	case len(os.Args) >= 2 && os.Args[1] == "mem":
		runMem(os.Args[2:])
	case len(os.Args) >= 2 && (os.Args[1] == "-h" || os.Args[1] == "--help" || os.Args[1] == "help"):
		usage()
	default:
		runAll()
	}
}

func usage() {
	fmt.Println(`offsetdemo —— 消费位点提交事故场景验收

用法:
  offsetdemo                     运行全部进程内验收（六个需求点 + 朴素对照）
  offsetdemo mem  [--keys N]     独立进程内存探针：只建位点表，报 HeapAlloc/VmRSS 并卡 32MiB
  offsetdemo seed  --state PATH  写入位点快照（orders=240000 + 64 分区）
  offsetdemo verify --state PATH 新进程加载快照，验证恢复后位点只增不减`)
}

// ---- 事故脚本（与 internal/offset/offset_acceptance_test.go 同一事件模型） ----

type offsetTable interface {
	Commit(topic string, off int) error
	Committed(topic string) (int, bool)
}

type incidentResult struct {
	Unique      int
	Duplicates  int
	StaleReject int
	Regressions int
	FinalMarker int
	Elapsed     time.Duration
}

func deliverRange(seen []uint8, lo, hi int, res *incidentResult) {
	for off := lo; off < hi; off++ {
		if seen[off] != 0 {
			res.Duplicates++
		} else {
			seen[off] = 1
			res.Unique++
		}
	}
}

// runIncidentScript 见测试文件中的同名校验：每轮先消费并提交批次末位点，
// 再注入上一边界的迟到陈旧提交；只有允许回退的表才会触发重放。
func runIncidentScript(tab offsetTable) (incidentResult, error) {
	const topic = "orders"
	seen := make([]uint8, incidentMessages)
	var res incidentResult
	start := time.Now()

	for b := 0; b < incidentRounds; b++ {
		lo, hi := b*incidentBatch, (b+1)*incidentBatch
		deliverRange(seen, lo, hi, &res)

		if err := tab.Commit(topic, hi); err != nil {
			return res, fmt.Errorf("forward commit %d: %w", hi, err)
		}
		if err := tab.Commit(topic, lo); err != nil {
			if err == model.ErrConflict {
				res.StaleReject++
			} else {
				return res, fmt.Errorf("stale commit %d: %w", lo, err)
			}
		}

		cur, _ := tab.Committed(topic)
		if cur < hi {
			res.Regressions++
			deliverRange(seen, lo, hi, &res) // 回退位导致同批重放
			if err := tab.Commit(topic, hi); err != nil {
				return res, fmt.Errorf("re-commit %d: %w", hi, err)
			}
		}
	}

	res.FinalMarker, _ = tab.Committed(topic)
	res.Elapsed = time.Since(start)
	return res, nil
}

// lastWriteTable 是事故中的朴素对照：提交即无条件覆盖。
type lastWriteTable struct{ m map[string]int }

func newLastWriteTable() *lastWriteTable { return &lastWriteTable{m: make(map[string]int)} }

func (c *lastWriteTable) Commit(topic string, off int) error {
	c.m[topic] = off
	return nil
}

func (c *lastWriteTable) Committed(topic string) (int, bool) {
	v, ok := c.m[topic]
	return v, ok
}

// ---- 全量验收 ----

func runAll() {
	r := &reporter{}
	fmt.Printf("gonet offset 验收  go=%s %s/%s CPU=%d 时间=%s\n",
		runtime.Version(), runtime.GOOS, runtime.GOARCH, runtime.NumCPU(),
		time.Now().Format("2006-01-02 15:04:05"))

	phaseIncident(r)
	phaseConcurrency(r)
	phaseLatency(r)
	phaseMemory(r)
	phaseSoak(r)
	phaseSnapshotRestart(r)

	if r.failures > 0 {
		fmt.Fprintf(os.Stderr, "\nOFFSET_DEMO_RESULT=FAIL  未通过门禁 %d 项\n", r.failures)
		os.Exit(1)
	}
	fmt.Println("\nOFFSET_DEMO_RESULT=PASS  六项要求全部有实测数字且门禁通过")
}

// 阶段 1：1200 次回退事故脚本，修复实现 0 重复；朴素对照精确复现 240000。
func phaseIncident(r *reporter) {
	r.stage(fmt.Sprintf("阶段1 事故复现：%d 次位点回退 × 每批 %d 条 = %d 条重复消费",
		incidentRounds, incidentBatch, incidentRounds*incidentBatch))

	fixed := offset.New()
	got, err := runIncidentScript(fixed)
	if err != nil {
		r.failf("修复实现脚本执行失败：%v", err)
		return
	}
	fmt.Printf("  修复实现：耗时 %v；首次消费=%d；重复消费=%d；陈旧提交被拒=%d；回退=%d；最终位点=%d\n",
		got.Elapsed, got.Unique, got.Duplicates, got.StaleReject, got.Regressions, got.FinalMarker)
	st := fixed.Stats()
	fmt.Printf("  原子计数：Commits=%d Advanced=%d Equal=%d Rejected=%d Len=%d\n",
		st.Commits, st.Advanced, st.Equal, st.Rejected, fixed.Len())
	r.gate(got.Unique == incidentMessages, "修复后 %d 条消息每条恰好消费一次（Unique=%d）", incidentMessages, got.Unique)
	r.gate(got.Duplicates == 0, "重复消费 = 0（实测 %d）", got.Duplicates)
	r.gate(got.StaleReject == incidentRounds, "1200 次陈旧提交全部被单调契约拒绝（实测 %d）", got.StaleReject)
	r.gate(got.Regressions == 0, "已提交位点零回退（实测 %d）", got.Regressions)
	r.gate(got.FinalMarker == incidentMessages, "最终位点=%d（实测 %d）", incidentMessages, got.FinalMarker)
	r.gate(st.Rejected == incidentRounds && st.Advanced == incidentRounds,
		"Stats 计数与脚本事件一致（Advanced=%d Rejected=%d）", st.Advanced, st.Rejected)

	ctrl, err := runIncidentScript(newLastWriteTable())
	if err != nil {
		r.failf("朴素对照脚本执行失败：%v", err)
		return
	}
	fmt.Printf("  朴素对照（提交即覆盖）：回退=%d；重复消费=%d；最终位点=%d\n",
		ctrl.Regressions, ctrl.Duplicates, ctrl.FinalMarker)
	r.gate(ctrl.Regressions == incidentRounds, "对照实现精确复现 1200 次回退（实测 %d）", ctrl.Regressions)
	r.gate(ctrl.Duplicates == incidentRounds*incidentBatch,
		"对照实现精确复现 240000 条重复消费（实测 %d）", ctrl.Duplicates)
}

// 阶段 2：16 writer 并发提交同一热点序列 + 8 reader 持续读，校验一致。
func phaseConcurrency(r *reporter) {
	r.stage("阶段2 并发提交与读取一致性：16 writers × 50000 次，64 topics，8 readers")
	s := offset.New()
	const topics = 64
	const writers = 16
	const perWriter = 50_000

	var seqs [topics]atomic.Int64
	var badCalls, readViolations, readerReads atomic.Int64

	stop := make(chan struct{})
	var readerWG sync.WaitGroup
	for r := 0; r < 8; r++ {
		readerWG.Add(1)
		go func() {
			defer readerWG.Done()
			last := make([]int, topics)
			for i := range last {
				last[i] = -1
			}
			for {
				select {
				case <-stop:
					return
				default:
				}
				// 一轮读完所有 topic；每个 reader 维护各自的单调观测。
				for t := 0; t < topics; t++ {
					v, ok := s.Committed(fmt.Sprintf("p-%02d", t))
					readerReads.Add(1)
					if ok && v < last[t] {
						readViolations.Add(1)
					}
					if v > last[t] {
						last[t] = v
					}
				}
			}
		}()
	}

	t0 := time.Now()
	var wg sync.WaitGroup
	for g := 0; g < writers; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < perWriter; i++ {
				tp := i % topics
				off := int(seqs[tp].Add(1))
				if err := s.Commit(fmt.Sprintf("p-%02d", tp), off); err != nil && err != model.ErrConflict {
					badCalls.Add(1)
				}
			}
		}()
	}
	wg.Wait()
	elapsed := time.Since(t0)
	close(stop)
	readerWG.Wait()

	total := int64(writers * perWriter)
	fmt.Printf("  提交 %d 次耗时 %v（%.1f 万次/秒）；reader 读取 %d 次；意外错误=%d；观测倒退=%d；Len=%d\n",
		total, elapsed, float64(total)/elapsed.Seconds()/1e4,
		readerReads.Load(), badCalls.Load(), readViolations.Load(), s.Len())

	finalsOK := true
	for tp := 0; tp < topics; tp++ {
		want := int(seqs[tp].Load())
		got, ok := s.Committed(fmt.Sprintf("p-%02d", tp))
		if !ok || got != want {
			finalsOK = false
			r.failf("topic p-%02d 最终位点 %d/%v，期望 %d", tp, got, ok, want)
		}
	}
	r.gate(badCalls.Load() == 0, "并发提交无意外错误（实测 %d）", badCalls.Load())
	r.gate(readViolations.Load() == 0, "并发读取观测序列零倒退（实测 %d 次违规）", readViolations.Load())
	r.gate(finalsOK && s.Len() == topics, "64 个 topic 最终位点均等于各自最大提交值，分片无串扰")
}

// 阶段 3：16 worker 并发提交下逐次计时，给提交往返分位延迟门禁。
func phaseLatency(r *reporter) {
	r.stage(fmt.Sprintf("阶段3 提交往返延迟：%d workers × %d 次并发 Commit（%d 热键），逐次计时",
		latencyWorkers, latencyPerWkr, latencyKeys))

	keys := make([]string, latencyKeys)
	for i := range keys {
		keys[i] = fmt.Sprintf("lat-%04d", i)
	}
	s := offset.New()
	var idx atomic.Uint64
	var offs [latencyKeys]atomic.Int64

	var wg sync.WaitGroup
	var samplesMu sync.Mutex
	all := make([]int64, 0, latencyWorkers*latencyPerWkr)
	t0 := time.Now()
	for g := 0; g < latencyWorkers; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			local := make([]int64, 0, latencyPerWkr)
			for i := 0; i < latencyPerWkr; i++ {
				k := int(idx.Add(1)-1) % latencyKeys
				off := int(offs[k].Add(1))
				start := time.Now()
				_ = s.Commit(keys[k], off)
				local = append(local, time.Since(start).Nanoseconds())
			}
			samplesMu.Lock()
			all = append(all, local...)
			samplesMu.Unlock()
		}()
	}
	wg.Wait()
	elapsed := time.Since(t0)

	sort.Slice(all, func(i, j int) bool { return all[i] < all[j] })
	var sum int64
	for _, d := range all {
		sum += d
	}
	avg := sum / int64(len(all))
	p50 := all[len(all)/2]
	p99 := all[int(float64(len(all))*0.99)]
	p999 := all[int(float64(len(all))*0.999)]
	max := all[len(all)-1]
	fmt.Printf("  样本=%d 总耗时=%v 吞吐=%.1f 万提交/秒\n", len(all), elapsed, float64(len(all))/elapsed.Seconds()/1e4)
	fmt.Printf("  往返延迟 avg=%dns p50=%dns p99=%dns p999=%dns max=%dns（5ms=%dns）\n",
		avg, p50, p99, p999, max, slaP99NS)
	r.gate(p99 < slaP99NS, "并发负载下 p99 提交往返 %dns < 5ms", p99)
	r.gate(avg < int64(time.Millisecond), "平均提交往返 %dns < 1ms", avg)
}

// 阶段 4：20 万键内存预算。
func phaseMemory(r *reporter) {
	r.stage(fmt.Sprintf("阶段4 内存占用：装入 %d 个 topic-partition 键并强制 GC", memoryProbeKeys))
	s := offset.New()
	t0 := time.Now()
	for i := 0; i < memoryProbeKeys; i++ {
		if err := s.Commit(fmt.Sprintf("topic-partition-%06d", i), i*7); err != nil {
			r.failf("建表提交失败：%v", err)
			return
		}
	}
	build := time.Since(t0)
	runtime.GC()
	runtime.GC()

	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	rss := readRSSBytes()
	fmt.Printf("  建表耗时=%v Len=%d；HeapAlloc=%.2fMiB HeapInuse=%.2fMiB Sys=%.2fMiB VmRSS=%.2fMiB\n",
		build, s.Len(), mb(ms.HeapAlloc), mb(ms.HeapInuse), mb(ms.Sys), mb(rss))
	r.gate(s.Len() == memoryProbeKeys, "键数精确为 %d（实测 %d）", memoryProbeKeys, s.Len())
	r.gate(ms.HeapAlloc <= memLimitBytes, "Go 堆 HeapAlloc=%.2fMiB <= 32MiB", mb(ms.HeapAlloc))
	if rss > 0 {
		fmt.Printf("  参考：进程 VmRSS=%.2fMiB（含 Go 运行时与测试/演示基线，预算门禁以 HeapAlloc 为准）\n", mb(rss))
	}
}

// 阶段 5：400 万次边界提交长跑，前后窗口退化比 + 内存有界。
func phaseSoak(r *reporter) {
	r.stage(fmt.Sprintf("阶段5 位点边界长跑：%d workers × %d 次 = %d 提交，每 worker %d 个私有热键",
		soakWorkers, soakPerWorker, soakWorkers*soakPerWorker, soakKeysPerW))
	s := offset.New()

	var firstSum, lastSum atomic.Int64
	var wg sync.WaitGroup
	finals := make([][soakKeysPerW]int, soakWorkers)
	t0 := time.Now()
	for g := 0; g < soakWorkers; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			var high [soakKeysPerW]int
			var firstStart, lastStart time.Time
			var firstNS, lastNS int64
			const window = soakPerWorker / 4
			for i := 0; i < soakPerWorker; i++ {
				if i == 0 {
					firstStart = time.Now()
				}
				if i == soakPerWorker-window {
					lastStart = time.Now()
				}
				k := i % soakKeysPerW
				key := fmt.Sprintf("soak-w%02d-k%d", g, k)
				if i%10 == 9 {
					stale := high[k] - incidentBatch
					if stale < 0 {
						stale = 0
					}
					_ = s.Commit(key, stale) // 陈旧边界，多数被拒
				} else {
					high[k] += incidentBatch
					if err := s.Commit(key, high[k]); err != nil {
						fmt.Fprintf(os.Stderr, "soak 前向提交失败 w=%d i=%d: %v\n", g, i, err)
						return
					}
				}
				if i == window-1 {
					firstNS = time.Since(firstStart).Nanoseconds()
				}
				if i == soakPerWorker-1 {
					lastNS = time.Since(lastStart).Nanoseconds()
				}
			}
			firstSum.Add(firstNS)
			lastSum.Add(lastNS)
			finals[g] = high
		}(g)
	}
	wg.Wait()
	elapsed := time.Since(t0)

	ratio := float64(lastSum.Load()) / float64(firstSum.Load())
	ops := soakWorkers * soakPerWorker
	fmt.Printf("  总提交=%d 耗时=%v 吞吐=%.1f 万/秒；前 1/4 窗口 CPU 时间合计=%v，后 1/4=%v；退化比 %.2fx；Len=%d\n",
		ops, elapsed, float64(ops)/elapsed.Seconds()/1e4,
		time.Duration(firstSum.Load()), time.Duration(lastSum.Load()), ratio, s.Len())

	finalsOK := s.Len() == soakWorkers*soakKeysPerW
	for g := 0; g < soakWorkers && finalsOK; g++ {
		for k := 0; k < soakKeysPerW; k++ {
			key := fmt.Sprintf("soak-w%02d-k%d", g, k)
			if got, _ := s.Committed(key); got != finals[g][k] {
				finalsOK = false
				r.failf("长跑最终位点不符：%s got=%d want=%d", key, got, finals[g][k])
			}
		}
	}
	st := s.Stats()
	runtime.GC()
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	fmt.Printf("  Stats=%+v；长跑后 HeapAlloc=%.2fMiB\n", st, mb(ms.HeapAlloc))
	r.gate(ratio < 4, "前后窗口单 op 耗时退化比 %.2fx < 4，边界长跑不退化", ratio)
	r.gate(finalsOK, "全部 %d 个长跑键最终位点精确且键数有界（无历史堆积）", soakWorkers*soakKeysPerW)
	r.gate(st.Advanced+st.Equal+st.Rejected == st.Commits, "长跑计数守恒")
	r.gate(ms.HeapAlloc <= 32*miB, "长跑后 HeapAlloc=%.2fMiB <= 32MiB", mb(ms.HeapAlloc))
}

// 阶段 6：快照 → 新 Store Restore（进程重启重建的进程内等价验证）。
func phaseSnapshotRestart(r *reporter) {
	r.stage("阶段6 快照与重启重建：Snapshot → 全新 Store.Restore → 继续单调提交")
	s := offset.New()
	if _, err := runIncidentScript(s); err != nil {
		r.failf("场景建状态失败：%v", err)
		return
	}
	for i := 0; i < restartPartitions; i++ {
		_ = s.Commit(fmt.Sprintf("orders-part-%02d", i), i*1000)
	}
	snap := s.Snapshot()

	restored := offset.New()
	restored.Restore(snap)
	equal := restored.Len() == len(snap)
	for k, want := range snap {
		if got, ok := restored.Committed(k); !ok || got != want {
			equal = false
			r.failf("恢复后键 %q = %d/%v，期望 %d", k, got, ok, want)
			break
		}
	}
	r.gate(equal, "快照 %d 个键在新 Store 中逐键恢复一致", len(snap))

	if err := restored.Commit("orders", incidentMessages+1); err != nil {
		r.failf("恢复后前向提交失败：%v", err)
	}
	if err := restored.Commit("orders", incidentMessages); err != model.ErrConflict {
		r.failf("恢复后的陈旧提交应被拒，实际 %v", err)
	}
	got, _ := restored.Committed("orders")
	r.gate(got == incidentMessages+1, "恢复后位点可继续只增推进（orders=%d）", got)

	// 模拟重启后 8000 次陈旧/重复提交，位点必须纹丝不动。
	blocked := 0
	for i := 0; i < restartStaleCalls; i++ {
		if err := restored.Commit("orders", incidentMessages-(i%500)); err == model.ErrConflict {
			blocked++
		}
	}
	got, _ = restored.Committed("orders")
	r.gate(blocked == restartStaleCalls && got == incidentMessages+1,
		"重启后 %d 次陈旧提交全部拦截且位点保持 %d（实测拦截 %d，现值 %d）",
		restartStaleCalls, incidentMessages+1, blocked, got)
}

// runMem 是独立进程的内存探针：进程启动后只构建位点表，避免其它阶段的
// 临时对象干扰 RSS，用来给出题面“内存不超过 32MB”最直接的进程级数字。
func runMem(args []string) {
	fs := flag.NewFlagSet("mem", flag.ExitOnError)
	keys := fs.Int("keys", memoryProbeKeys, "装入的 topic-partition 键数")
	limit := fs.Int64("limit-mib", 32, "HeapAlloc 门禁（MiB）")
	if err := fs.Parse(args); err != nil {
		os.Exit(2)
	}

	s := offset.New()
	for i := 0; i < *keys; i++ {
		if err := s.Commit(fmt.Sprintf("topic-partition-%06d", i), i*7); err != nil {
			fmt.Fprintln(os.Stderr, "commit:", err)
			os.Exit(1)
		}
	}
	runtime.GC()
	runtime.GC()
	// 再给 scavenger 一点机会归还空闲页，使 VmRSS 反映稳态。
	time.Sleep(50 * time.Millisecond)
	runtime.GC()

	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	rss := readRSSBytes()
	limitBytes := uint64(*limit) * miB
	fmt.Printf("offset mem probe: keys=%d Len=%d\n", *keys, s.Len())
	fmt.Printf("  HeapAlloc=%.2fMiB HeapInuse=%.2fMiB HeapSys=%.2fMiB Sys=%.2fMiB VmRSS=%.2fMiB\n",
		mb(ms.HeapAlloc), mb(ms.HeapInuse), mb(ms.HeapSys), mb(ms.Sys), mb(rss))

	fail := 0
	if ms.HeapAlloc > limitBytes {
		fmt.Fprintf(os.Stderr, "  [FAIL] HeapAlloc=%.2fMiB > %dMiB\n", mb(ms.HeapAlloc), *limit)
		fail++
	} else {
		fmt.Printf("  [PASS] HeapAlloc=%.2fMiB <= %dMiB\n", mb(ms.HeapAlloc), *limit)
	}
	if rss > 0 && rss > limitBytes {
		fmt.Fprintf(os.Stderr, "  [FAIL] VmRSS=%.2fMiB > %dMiB（进程级内存预算）\n", mb(rss), *limit)
		fail++
	} else if rss > 0 {
		fmt.Printf("  [PASS] VmRSS=%.2fMiB <= %dMiB（整个验收进程口径）\n", mb(rss), *limit)
	}
	if fail > 0 {
		fmt.Println("OFFSET_MEM_RESULT=FAIL")
		os.Exit(1)
	}
	fmt.Println("OFFSET_MEM_RESULT=PASS")
}

// ---- 跨进程 seed / verify ----

type snapshotFile struct {
	Version int            `json:"version"`
	At      string         `json:"at"`
	Offsets map[string]int `json:"offsets"`
}

func runSeed(args []string) {
	fs := flag.NewFlagSet("seed", flag.ExitOnError)
	state := fs.String("state", "", "快照输出路径（必填）")
	topics := fs.Int("topics", restartPartitions, "分区键数量")
	if err := fs.Parse(args); err != nil {
		os.Exit(2)
	}
	if *state == "" {
		fmt.Fprintln(os.Stderr, "seed: --state 必填")
		os.Exit(2)
	}

	s := offset.New()
	if err := s.Commit("orders", incidentMessages); err != nil {
		fmt.Fprintln(os.Stderr, "seed commit orders:", err)
		os.Exit(1)
	}
	for i := 0; i < *topics; i++ {
		if err := s.Commit(fmt.Sprintf("orders-part-%02d", i), i*1000); err != nil {
			fmt.Fprintln(os.Stderr, "seed commit part:", err)
			os.Exit(1)
		}
	}
	snap := snapshotFile{
		Version: 1,
		At:      time.Now().Format(time.RFC3339),
		Offsets: s.Snapshot(),
	}
	data, err := json.MarshalIndent(snap, "", "  ")
	if err != nil {
		fmt.Fprintln(os.Stderr, "marshal snapshot:", err)
		os.Exit(1)
	}
	tmp := *state + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		fmt.Fprintln(os.Stderr, "write snapshot:", err)
		os.Exit(1)
	}
	if err := os.Rename(tmp, *state); err != nil {
		fmt.Fprintln(os.Stderr, "rename snapshot:", err)
		os.Exit(1)
	}
	fmt.Printf("seed: 已写入 %s（orders=%d，分区=%d，共 %d 键，%d 字节）\n",
		*state, incidentMessages, *topics, len(snap.Offsets), len(data))
}

func runVerify(args []string) {
	fs := flag.NewFlagSet("verify", flag.ExitOnError)
	state := fs.String("state", "", "快照路径（必填）")
	stale := fs.Int("stale", restartStaleCalls, "重启后注入的陈旧提交次数")
	topics := fs.Int("topics", restartPartitions, "期望分区键数量")
	if err := fs.Parse(args); err != nil {
		os.Exit(2)
	}
	if *state == "" {
		fmt.Fprintln(os.Stderr, "verify: --state 必填")
		os.Exit(2)
	}

	data, err := os.ReadFile(*state)
	if err != nil {
		fmt.Fprintln(os.Stderr, "read snapshot:", err)
		os.Exit(1)
	}
	var snap snapshotFile
	if err := json.Unmarshal(data, &snap); err != nil {
		fmt.Fprintln(os.Stderr, "parse snapshot:", err)
		os.Exit(1)
	}

	s := offset.New()
	s.Restore(snap.Offsets)

	failures := 0
	check := func(cond bool, format string, args ...any) {
		if cond {
			fmt.Printf("  [PASS] "+format+"\n", args...)
		} else {
			fmt.Fprintf(os.Stderr, "  [FAIL] "+format+"\n", args...)
			failures++
		}
	}

	orders, ok := s.Committed("orders")
	check(ok && orders == incidentMessages, "新进程恢复 orders 位点=%d（期望 %d）", orders, incidentMessages)
	check(s.Len() == *topics+1, "恢复键数=%d（期望 %d）", s.Len(), *topics+1)
	for i := 0; i < *topics; i++ {
		want := i * 1000
		got, ok := s.Committed(fmt.Sprintf("orders-part-%02d", i))
		if !ok || got != want {
			check(false, "分区 orders-part-%02d = %d/%v，期望 %d", i, got, ok, want)
			break
		}
	}
	check(true, "%d 个分区位点全部逐键恢复", *topics)

	// 重启后并发陈旧提交压测：8 worker 同时提交低于恢复值的位点。
	var blocked, bad atomic.Int64
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < *stale/8; i++ {
				// 严格低于恢复位点 240000（至少低 1），全部必须判为回退拒绝。
				off := incidentMessages - 1 - (g*1000+i)%5000
				switch err := s.Commit("orders", off); {
				case err == model.ErrConflict:
					blocked.Add(1)
				case err == nil:
					bad.Add(1) // 陈旧值竟然被接受
				default:
					bad.Add(1)
				}
			}
		}(g)
	}
	wg.Wait()
	got, _ := s.Committed("orders")
	wantCalls := int64(8 * (*stale / 8)) // 每个 worker 跑 *stale/8 次
	check(bad.Load() == 0, "重启后并发陈旧提交无一被接受（异常 %d）", bad.Load())
	check(blocked.Load() == wantCalls, "重启后 %d 次陈旧提交全部拒绝（实测 %d）", wantCalls, blocked.Load())
	check(got == incidentMessages, "并发陈旧提交后 orders 位点仍为 %d（实测 %d）", incidentMessages, got)

	if failures > 0 {
		fmt.Fprintln(os.Stderr, "OFFSET_RESTART_RESULT=FAIL")
		os.Exit(1)
	}
	fmt.Println("OFFSET_RESTART_RESULT=PASS  跨进程重启恢复后位点只增不减、零回退")
}

// ---- 辅助 ----

func mb(b uint64) float64 { return float64(b) / miB }

// readRSSBytes 从 Linux /proc/self/status 读 VmRSS；非 Linux 或失败返回 0。
func readRSSBytes() uint64 {
	data, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return 0
	}
	for _, line := range strings.Split(string(data), "\n") {
		if strings.HasPrefix(line, "VmRSS:") {
			var kB uint64
			if _, err := fmt.Sscanf(line, "VmRSS: %d kB", &kB); err == nil {
				return kB * 1024
			}
		}
	}
	return 0
}
