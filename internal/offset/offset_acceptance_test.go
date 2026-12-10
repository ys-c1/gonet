package offset

import (
	"errors"
	"fmt"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"gonet/internal/model"
)

// 题面事故的固定数字：1200 次位点回退，每次把一个 200 条的批次重新消费，
// 合计 1200*200 = 240000 条重复消费。
const (
	offAccMessages = 240_000
	offAccBatch    = 200
	offAccRounds   = 1200
)

const offAccMiB = 1 << 20

// offAccTable 是事故脚本依赖的最小位点表接口；*Store 与朴素对照实现都满足。
type offAccTable interface {
	Commit(topic string, off int) error
	Committed(topic string) (int, bool)
}

type offAccResult struct {
	Unique      int // 首次投递的 offset 条数
	Duplicates  int // 重复投递次数（账本计数）
	StaleReject int // 被单调契约拒绝的陈旧提交数
	Regressions int // 观测到的已提交位点回退次数
	FinalMarker int // 脚本结束时的已提交位点
}

// offAccDeliver 把 [lo,hi) 的 offset 各投递一次。seen 记录该 offset 是否
// 曾经投递；重复命中时计入 Duplicates。
func offAccDeliver(seen []uint8, lo, hi int, res *offAccResult) {
	for off := lo; off < hi; off++ {
		if seen[off] != 0 {
			res.Duplicates++
		} else {
			seen[off] = 1
			res.Unique++
		}
	}
}

// offAccRunScript 执行题面事件脚本，逐轮精确复现事故因果链：
//
//	每轮 b：消费第 b 个 200 条批次 [b*200,(b+1)*200)（首次）→
//	提交批次末位点 (b+1)*200 → 注入一条迟到的陈旧提交 b*200（上一边界）。
//	若表允许回退（朴素实现），观测到 marker 跌回 b*200，消费者按回退位
//	点重放刚处理的批次，产生 200 条重复，随后重新提交正确边界恢复推进；
//	若表原子地拒绝陈旧提交（修复后 Store），marker 不动，没有重放。
func offAccRunScript(tab offAccTable) (offAccResult, error) {
	const topic = "orders"
	seen := make([]uint8, offAccMessages)
	var res offAccResult

	for b := 0; b < offAccRounds; b++ {
		lo, hi := b*offAccBatch, (b+1)*offAccBatch

		// 阶段 A：正常消费当前批次。
		offAccDeliver(seen, lo, hi, &res)

		// 提交批次末位点（只增契约下必然成功推进）。
		if err := tab.Commit(topic, hi); err != nil {
			return res, fmt.Errorf("forward commit %d: %w", hi, err)
		}

		// 注入迟到的陈旧提交：值为上一边界 lo。
		if err := tab.Commit(topic, lo); err != nil {
			if errors.Is(err, model.ErrConflict) {
				res.StaleReject++
			} else {
				return res, fmt.Errorf("stale commit %d: %w", lo, err)
			}
		}

		cur, _ := tab.Committed(topic)
		if cur < hi {
			// 事故发生：位点回退了一个批次。消费者按回退位点重新拉取，
			// 重放的恰好是刚处理完的 [lo,hi)。
			res.Regressions++
			offAccDeliver(seen, lo, hi, &res)
			// 重新提交正确边界，让后续轮次继续向前。
			if err := tab.Commit(topic, hi); err != nil {
				return res, fmt.Errorf("re-commit %d: %w", hi, err)
			}
		}
	}

	res.FinalMarker, _ = tab.Committed(topic)
	return res, nil
}

// offAccLastWriteTable 是事故中的朴素提交表对照：Commit 无条件覆盖，
// 精确对应“check-then-set 无原子保护时，并发交错让旧值最后写入”的失败
// 结果（本脚本以确定性事件顺序等价表达该结果）。
type offAccLastWriteTable struct{ m map[string]int }

func newOffAccLastWriteTable() *offAccLastWriteTable {
	return &offAccLastWriteTable{m: make(map[string]int)}
}

func (c *offAccLastWriteTable) Commit(topic string, off int) error {
	c.m[topic] = off
	return nil
}

func (c *offAccLastWriteTable) Committed(topic string) (int, bool) {
	v, ok := c.m[topic]
	return v, ok
}

// TestOffsetAcceptIncidentFixedStoreZeroDuplicates 用修复后的 Store 跑完整
// 1200 轮回退脚本：1200 次陈旧提交必须全部被拒，位点零回退，24 万条
// 消息每条恰好消费一次，重复消费为 0。
func TestOffsetAcceptIncidentFixedStoreZeroDuplicates(t *testing.T) {
	s := New()
	res, err := offAccRunScript(s)
	if err != nil {
		t.Fatal(err)
	}
	if res.Unique != offAccMessages {
		t.Fatalf("首次消费条数应为 %d，实际 %d", offAccMessages, res.Unique)
	}
	if res.Duplicates != 0 {
		t.Fatalf("修复后重复消费必须为 0，实际 %d", res.Duplicates)
	}
	if res.StaleReject != offAccRounds {
		t.Fatalf("陈旧提交应全部被拒 %d 次，实际 %d", offAccRounds, res.StaleReject)
	}
	if res.Regressions != 0 {
		t.Fatalf("位点回退次数必须为 0，实际 %d", res.Regressions)
	}
	if res.FinalMarker != offAccMessages {
		t.Fatalf("最终位点应为 %d，实际 %d", offAccMessages, res.FinalMarker)
	}

	st := s.Stats()
	if st.Commits != 2*offAccRounds {
		t.Fatalf("提交调用总数应为 %d，实际 %d", 2*offAccRounds, st.Commits)
	}
	if st.Advanced != offAccRounds {
		t.Fatalf("前向推进应为 %d，实际 %d", offAccRounds, st.Advanced)
	}
	if st.Rejected != offAccRounds {
		t.Fatalf("拒绝计数应为 %d，实际 %d", offAccRounds, st.Rejected)
	}
	if st.Advanced+st.Equal+st.Rejected != st.Commits {
		t.Fatalf("计数不守恒：%d+%d+%d != %d", st.Advanced, st.Equal, st.Rejected, st.Commits)
	}
	if s.Len() != 1 {
		t.Fatalf("应只跟踪 1 个 topic，实际 %d", s.Len())
	}
}

// TestOffsetAcceptNaiveControlReproduces240k 证明脚本确实有区分度：
// 无条件覆盖的朴素表在同一脚本下精确复现题面数字——1200 次回退、
// 每次 200 条重复，合计 240000 条重复消费。
func TestOffsetAcceptNaiveControlReproduces240k(t *testing.T) {
	ctrl := newOffAccLastWriteTable()
	res, err := offAccRunScript(ctrl)
	if err != nil {
		t.Fatal(err)
	}
	wantDup := offAccRounds * offAccBatch
	if res.Regressions != offAccRounds {
		t.Fatalf("对照实现应观测到 %d 次回退，实际 %d", offAccRounds, res.Regressions)
	}
	if res.Duplicates != wantDup {
		t.Fatalf("对照实现应产生 %d 条重复消费，实际 %d", wantDup, res.Duplicates)
	}
	if res.Unique != offAccMessages {
		t.Fatalf("对照脚本仍应覆盖全部 %d 条唯一消息，实际 %d", offAccMessages, res.Unique)
	}
	if res.FinalMarker != offAccMessages {
		t.Fatalf("脚本结束后位点应被重新提交到 %d，实际 %d", offAccMessages, res.FinalMarker)
	}
	t.Logf("朴素对照：回退 %d 次，重复消费 %d 条（与题面 1200/240000 一致）",
		res.Regressions, res.Duplicates)
}

// TestOffsetAcceptContractValidationAndIntBoundary 钉死基线契约、哨兵
// 错误的恒等返回（既有测试用 == 比较）、幂等提交与大位点边界。
func TestOffsetAcceptContractValidationAndIntBoundary(t *testing.T) {
	s := New()

	if err := s.Commit("", 1); err != model.ErrBadOption {
		t.Fatalf("空 topic 应返回 model.ErrBadOption，实际 %v", err)
	}
	if err := s.Commit("t", -1); err != model.ErrBadOption {
		t.Fatalf("负位点应返回 model.ErrBadOption，实际 %v", err)
	}
	if _, ok := s.Committed("t"); ok {
		t.Fatal("未提交的 topic 不应存在")
	}

	if err := s.Commit("t", 10); err != nil {
		t.Fatal(err)
	}
	// 同一边界重复提交是幂等成功。
	if err := s.Commit("t", 10); err != nil {
		t.Fatalf("相等位点的幂等提交不应报错：%v", err)
	}
	err := s.Commit("t", 9)
	if err != model.ErrConflict {
		t.Fatalf("回退提交必须恒等返回 model.ErrConflict，实际 %v", err)
	}
	if !errors.Is(err, model.ErrConflict) {
		t.Fatal("ErrConflict 应支持 errors.Is")
	}
	if v, _ := s.Committed("t"); v != 10 {
		t.Fatalf("被拒后位点必须保持 10，实际 %d", v)
	}
	if s.Lag("t", 25) != 15 {
		t.Fatalf("Lag 应为 15，实际 %d", s.Lag("t", 25))
	}
	if s.Lag("t", 10) != 0 {
		t.Fatalf("high==committed 时 Lag 应为 0，实际 %d", s.Lag("t", 10))
	}
	if s.Lag("t", 4) != 0 {
		t.Fatalf("high 落后于位点时 Lag 应为 0，实际 %d", s.Lag("t", 4))
	}
	if s.Lag("never", 8) != 8 {
		t.Fatalf("未提交 topic 的 Lag 应按全量 high=8，实际 %d", s.Lag("never", 8))
	}

	// 大位点边界：1<<62 附近比较与 Lag 减法都不得溢出或回退。
	big := int(1 << 62)
	if err := s.Commit("big", big); err != nil {
		t.Fatal(err)
	}
	if err := s.Commit("big", big-1); err != model.ErrConflict {
		t.Fatalf("大位点的回退也必须被拒，实际 %v", err)
	}
	if got := s.Lag("big", big+1000); got != 1000 {
		t.Fatalf("大位点 Lag 应为 1000，实际 %d", got)
	}
	if got := s.Lag("big", big-1); got != 0 {
		t.Fatalf("大位点 high 落后时 Lag 应为 0，实际 %d", got)
	}
}

// TestOffsetAcceptConcurrentMonotonicAndReadConsistency 16 个 writer 并发
// 提交全局唯一递增序列（到达顺序任意，必然夹杂回退被拒），8 个 reader
// 持续读取。要求：无意外错误、任一 reader 观测序列单调不减、最终位点等于
// 最大值、原子计数与实际拒绝数一致。配合 -race 验证无数据竞争。
func TestOffsetAcceptConcurrentMonotonicAndReadConsistency(t *testing.T) {
	s := New()
	const topic = "hot"
	const writers = 16
	const perWriter = 20_000
	total := writers * perWriter

	var seq atomic.Int64
	var conflictCalls, badCalls, readViolations, readerReads atomic.Int64

	stop := make(chan struct{})
	var readerWG sync.WaitGroup
	for r := 0; r < 8; r++ {
		readerWG.Add(1)
		go func() {
			defer readerWG.Done()
			last := -1
			for {
				select {
				case <-stop:
					return
				default:
				}
				v, ok := s.Committed(topic)
				readerReads.Add(1)
				if ok {
					// 表内位点只增不减，单个 reader 的观测序列必须单调。
					if v < last {
						readViolations.Add(1)
					}
					if v > last {
						last = v
					}
				}
			}
		}()
	}

	var wg sync.WaitGroup
	for g := 0; g < writers; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < perWriter; i++ {
				off := int(seq.Add(1))
				switch err := s.Commit(topic, off); {
				case err == nil:
				case errors.Is(err, model.ErrConflict):
					conflictCalls.Add(1)
				default:
					badCalls.Add(1)
				}
			}
		}()
	}
	wg.Wait()
	close(stop)
	readerWG.Wait()

	if badCalls.Load() != 0 {
		t.Fatalf("并发提交出现非预期错误 %d 次", badCalls.Load())
	}
	if readViolations.Load() != 0 {
		t.Fatalf("并发读取观测到位点倒退 %d 次", readViolations.Load())
	}
	if v, ok := s.Committed(topic); !ok || v != total {
		t.Fatalf("并发结束后最终位点应为 %d，实际 %d/%v", total, v, ok)
	}

	st := s.Stats()
	if st.Commits != int64(total) {
		t.Fatalf("Commits 计数应为 %d，实际 %d", total, st.Commits)
	}
	if st.Rejected != conflictCalls.Load() {
		t.Fatalf("Stats.Rejected=%d 与调用方观测拒绝数 %d 不一致", st.Rejected, conflictCalls.Load())
	}
	if st.Advanced+st.Equal+st.Rejected != st.Commits {
		t.Fatalf("计数不守恒：%+v", st)
	}
	if st.Advanced == 0 || st.Rejected == 0 {
		t.Fatalf("乱序并发应同时产生推进与拒绝：advanced=%d rejected=%d", st.Advanced, st.Rejected)
	}
	t.Logf("并发一致性：提交 %d（推进 %d/幂等 %d/拒绝 %d），reader 读取 %d 次零倒退",
		st.Commits, st.Advanced, st.Equal, st.Rejected, readerReads.Load())
}

// TestOffsetAcceptConcurrentMultiTopicFinal 多 topic 分片场景：16 worker
// 并发写 64 个 topic，每个 topic 的位点由独立原子序列分配，结束后每个
// topic 的最终值都必须等于其分配序列的最大值，分片间互不干扰。
func TestOffsetAcceptConcurrentMultiTopicFinal(t *testing.T) {
	s := New()
	const topics = 64
	const workers = 16
	const perWorker = 5000

	var seqs [topics]atomic.Int64
	var bad atomic.Int64
	var wg sync.WaitGroup
	for g := 0; g < workers; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < perWorker; i++ {
				tp := i % topics
				v := int(seqs[tp].Add(1))
				if err := s.Commit(fmt.Sprintf("p-%02d", tp), v); err != nil && !errors.Is(err, model.ErrConflict) {
					bad.Add(1)
				}
			}
		}()
	}
	wg.Wait()

	if bad.Load() != 0 {
		t.Fatalf("多 topic 并发出现非预期错误 %d 次", bad.Load())
	}
	if s.Len() != topics {
		t.Fatalf("应跟踪 %d 个 topic，实际 %d", topics, s.Len())
	}
	for tp := 0; tp < topics; tp++ {
		want := int(seqs[tp].Load())
		got, ok := s.Committed(fmt.Sprintf("p-%02d", tp))
		if !ok || got != want {
			t.Fatalf("topic p-%02d 最终位点 %d/%v，期望 %d", tp, got, ok, want)
		}
	}
}

// TestOffsetAcceptSnapshotRestoreRoundTrip 验证 Snapshot 是一致独立副本，
// Restore 可在新 Store（等价进程重启重建）中完整恢复位点并继续单调提交；
// 并发快照期间 race 干净且快照可遍历。
func TestOffsetAcceptSnapshotRestoreRoundTrip(t *testing.T) {
	s := New()
	if _, err := offAccRunScript(s); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 1000; i++ {
		if err := s.Commit(fmt.Sprintf("part-%04d", i), i*3); err != nil {
			t.Fatal(err)
		}
	}

	snap := s.Snapshot()
	if len(snap) != 1001 {
		t.Fatalf("快照应含 1001 个键，实际 %d", len(snap))
	}
	// 修改副本不得影响原表。
	snap["orders"] = -999
	if v, _ := s.Committed("orders"); v != offAccMessages {
		t.Fatalf("快照副本被修改后原表位点变化：%d", v)
	}

	// 用未被污染的新快照恢复到全新 Store。
	clean := s.Snapshot()
	s2 := New()
	s2.Restore(clean)
	if s2.Len() != s.Len() {
		t.Fatalf("恢复后键数 %d 与原表 %d 不一致", s2.Len(), s.Len())
	}
	for k, want := range clean {
		got, ok := s2.Committed(k)
		if !ok || got != want {
			t.Fatalf("恢复后键 %q = %d/%v，期望 %d", k, got, ok, want)
		}
	}
	if err := s2.Commit("orders", offAccMessages+1); err != nil {
		t.Fatalf("恢复后前向提交应成功：%v", err)
	}
	if err := s2.Commit("orders", offAccMessages); err != model.ErrConflict {
		t.Fatalf("恢复后的旧位点提交应被拒绝，实际 %v", err)
	}
}

// TestOffsetAcceptConcurrentSnapshot 并发提交期间反复 Snapshot：
// race 检测器下不得有竞争，且每次快照都能完整遍历、键数与 Len 口径一致。
func TestOffsetAcceptConcurrentSnapshot(t *testing.T) {
	s := New()
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 5000; i++ {
				_ = s.Commit(fmt.Sprintf("snap-%d", i%256), i)
			}
		}(g)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 100; i++ {
			snap := s.Snapshot()
			for k, v := range snap {
				if v < 0 || k == "" {
					t.Errorf("快照出现非法条目 %q=%d", k, v)
					return
				}
			}
		}
	}()
	wg.Wait()
	if s.Len() != 256 {
		t.Fatalf("最终应有 256 个键，实际 %d", s.Len())
	}
}

// TestOffsetAcceptLongRunBoundaryNoDegradation 位点边界长跑：200 万次提交
// （86% 前向按 200 批次推进、14% 陈旧边界提交），32 个热点 topic。
// 要求前后两个 20 万窗口的单 op 耗时退化比 < 4，键数恒为 32（无历史
// 堆积），最终位点精确，堆内存有界。
func TestOffsetAcceptLongRunBoundaryNoDegradation(t *testing.T) {
	const topics = 32
	const ops = 2_000_000
	const window = 200_000

	s := New()
	high := make([]int, topics)
	name := func(tp int) string { return fmt.Sprintf("boundary-%02d", tp) }

	var firstStart, lastStart time.Time
	var firstDur, lastDur time.Duration
	for i := 0; i < ops; i++ {
		if i == 0 {
			firstStart = time.Now()
		}
		if i == ops-window {
			lastStart = time.Now()
		}
		tp := i % topics
		if i%7 == 0 {
			// 陈旧边界提交：提交该 topic 上一批的旧位点。
			stale := high[tp] - offAccBatch
			if stale < 0 {
				stale = 0
			}
			if err := s.Commit(name(tp), stale); err != nil && !errors.Is(err, model.ErrConflict) {
				t.Fatalf("陈旧提交返回意外错误：%v", err)
			}
		} else {
			high[tp] += offAccBatch
			if err := s.Commit(name(tp), high[tp]); err != nil {
				t.Fatalf("前向提交失败：%v", err)
			}
		}
		if i == window-1 {
			firstDur = time.Since(firstStart)
		}
		if i == ops-1 {
			lastDur = time.Since(lastStart)
		}
	}

	ratio := float64(lastDur) / float64(firstDur)
	t.Logf("长跑 %d 次：前窗口 %v（%.1f ns/op），后窗口 %v（%.1f ns/op），退化比 %.2fx",
		ops, firstDur, float64(firstDur)/window,
		lastDur, float64(lastDur)/window, ratio)
	if ratio > 4 {
		t.Fatalf("位点边界长跑延迟退化 %.2fx（>4），存在累积性退化", ratio)
	}
	if s.Len() != topics {
		t.Fatalf("长跑后键数应稳定为 %d，实际 %d（疑似历史状态堆积）", topics, s.Len())
	}
	for tp := 0; tp < topics; tp++ {
		if v, _ := s.Committed(name(tp)); v != high[tp] {
			t.Fatalf("topic %d 最终位点 %d，期望 %d", tp, v, high[tp])
		}
	}
	st := s.Stats()
	if st.Commits != ops || st.Advanced+st.Equal+st.Rejected != st.Commits {
		t.Fatalf("长跑计数异常：%+v", st)
	}

	runtime.GC()
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	t.Logf("长跑后 HeapAlloc=%.2fMiB", float64(ms.HeapAlloc)/offAccMiB)
	if ms.HeapAlloc > 16*offAccMiB {
		t.Fatalf("长跑后 HeapAlloc=%.2fMiB 超过 16MiB 有界预算", float64(ms.HeapAlloc)/offAccMiB)
	}
}

// TestOffsetAcceptMemoryBudget32MiB 装入 10 万个 topic-partition 键后强制
// GC，进程 Go 堆必须在题面 32MB 内存预算之内（表本身只存当前位点，不
// 保留提交历史）。
func TestOffsetAcceptMemoryBudget32MiB(t *testing.T) {
	const n = 100_000
	s := New()
	for i := 0; i < n; i++ {
		if err := s.Commit(fmt.Sprintf("topic-partition-%06d", i), i); err != nil {
			t.Fatal(err)
		}
	}
	runtime.GC()
	runtime.GC()
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	t.Logf("装入 %d 键后 HeapAlloc=%.2fMiB HeapInuse=%.2fMiB Sys=%.2fMiB",
		n, float64(ms.HeapAlloc)/offAccMiB, float64(ms.HeapInuse)/offAccMiB, float64(ms.Sys)/offAccMiB)
	if ms.HeapAlloc > 32*offAccMiB {
		t.Fatalf("HeapAlloc=%.2fMiB 超过 32MiB 内存预算", float64(ms.HeapAlloc)/offAccMiB)
	}
	if s.Len() != n {
		t.Fatalf("键数应为 %d，实际 %d", n, s.Len())
	}
}

// TestOffsetAcceptCommitLatencyP99SLA 串行 20 万次提交（4096 个热键轮转、
// 每键严格递增），逐次计时，要求 p99 往返 < 5ms、平均 < 1ms。
// 并发负载下的分位延迟由 cmd/offsetdemo 阶段 3 实测门禁。
func TestOffsetAcceptCommitLatencyP99SLA(t *testing.T) {
	s := New()
	const n = 200_000
	const keyCount = 4096
	keys := make([]string, keyCount)
	for i := range keys {
		keys[i] = fmt.Sprintf("hot-%04d", i)
	}
	offs := make([]int, keyCount)
	samples := make([]int64, n)

	for i := 0; i < n; i++ {
		k := i % keyCount
		offs[k]++
		start := time.Now()
		if err := s.Commit(keys[k], offs[k]); err != nil {
			t.Fatal(err)
		}
		samples[i] = time.Since(start).Nanoseconds()
	}
	sort.Slice(samples, func(i, j int) bool { return samples[i] < samples[j] })
	var sum int64
	for _, d := range samples {
		sum += d
	}
	avg := sum / n
	p50 := samples[n/2]
	p99 := samples[int(float64(n)*0.99)]
	p999 := samples[int(float64(n)*0.999)]
	t.Logf("Commit 串行 n=%d avg=%dns p50=%dns p99=%dns p999=%dns max=%dns（SLA p99<5ms）",
		n, avg, p50, p99, p999, samples[n-1])
	if p99 > 5_000_000 {
		t.Fatalf("p99 提交往返 %dns 超过 5ms 预算", p99)
	}
	if avg > 1_000_000 {
		t.Fatalf("平均提交往返 %dns 超过 1ms", avg)
	}
}
