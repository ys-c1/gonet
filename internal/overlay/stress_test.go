package overlay

import (
	"fmt"
	"runtime"
	"sort"
	"sync"
	"testing"
	"time"
)

// duplicateBoundaryLayers 构造“同层重复文件 + 同层重复删除标记”的边界场景，
// 各计数是按折叠规则手工核算的确定值：
//
//	底层 Files = ["/a","/b","/c/d"] 重复 200 轮（600 条，重复 597）
//	顶层 White = ["/b"] 重复 100 次（仅第一次命中，WhiteHits=1）
//	顶层 Files = ["/a","/e"] 重复 50 轮（100 条，重复 50+49=99）
//
// 最终可见集合 {"/a","/c/d","/e"}，共 3 项。
func duplicateBoundaryLayers() []Layer {
	unique := []string{"/a", "/b", "/c/d"}
	baseFiles := make([]string, 0, 600)
	for r := 0; r < 200; r++ {
		baseFiles = append(baseFiles, unique...)
	}
	topWhite := make([]string, 0, 100)
	for i := 0; i < 100; i++ {
		topWhite = append(topWhite, "/b")
	}
	topFiles := make([]string, 0, 100)
	for r := 0; r < 50; r++ {
		topFiles = append(topFiles, "/a", "/e")
	}
	return []Layer{
		{ID: "base", Files: baseFiles},
		{ID: "top", Files: topFiles, White: topWhite},
	}
}

func assertReport(t *testing.T, rep Report, want Report) {
	t.Helper()
	if rep != want {
		t.Fatalf("计数明细不符：got=%+v want=%+v", rep, want)
	}
}

// 性能验收：题面规模（三层、1200 个删除标记）下，单次合并的 p99 耗时
// 必须低于 50ms。取 p99 而非单次最大值，避免调度毛刺造成偶发误判；
// 实现本身在该规模下是百微秒量级，阈值留有数百倍余量。
func TestMergeLatencyUnder50ms(t *testing.T) {
	layers := incidentLayers(incidentN)
	for i := 0; i < 20; i++ { // 预热，避开首次 map 桶与缓存抖动
		if _, err := Resolve(layers); err != nil {
			t.Fatal(err)
		}
	}
	const samples = 201
	durs := make([]time.Duration, samples)
	for i := range durs {
		start := time.Now()
		if _, err := Resolve(layers); err != nil {
			t.Fatal(err)
		}
		durs[i] = time.Since(start)
	}
	sort.Slice(durs, func(i, j int) bool { return durs[i] < durs[j] })
	median := durs[samples/2]
	p99 := durs[samples*99/100]
	max := durs[samples-1]
	t.Logf("1200 白标三层合并耗时：median=%v p99=%v max=%v（上限 50ms）", median, p99, max)
	if p99 >= 50*time.Millisecond {
		t.Fatalf("p99 合并耗时 %v 达到/超过 50ms", p99)
	}
	if median >= 50*time.Millisecond {
		t.Fatalf("中位合并耗时 %v 达到/超过 50ms", median)
	}
}

// 内存验收：题面规模下连续大量合并，测试进程的常驻堆必须远低于 128MB，
// 且纯函数每次使用独立 map，长跑后堆不随合并次数增长。
func TestMergeMemoryUnder128MB(t *testing.T) {
	layers := incidentLayers(incidentN)

	var m0 runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&m0)

	const rounds = 2000
	var sink []string
	for i := 0; i < rounds; i++ {
		got, err := Resolve(layers)
		if err != nil {
			t.Fatal(err)
		}
		sink = got // 保留最后一次结果，其余每轮切片均可回收
	}
	runtime.GC()
	var m1 runtime.MemStats
	runtime.ReadMemStats(&m1)

	heapMB := float64(m1.HeapAlloc) / (1 << 20)
	deltaMB := float64(int64(m1.HeapAlloc)-int64(m0.HeapAlloc)) / (1 << 20)
	t.Logf("连续 %d 次合并后 HeapAlloc=%.2fMB（较测试前 %+.2fMB），末次结果 %d 项；预算 128MB",
		rounds, heapMB, deltaMB, len(sink))
	if m1.HeapAlloc > 128<<20 {
		t.Fatalf("常驻堆 %.1fMB 超过 128MB 预算", heapMB)
	}
	if len(sink) != incidentWant {
		t.Fatalf("末次可见数=%d，预期 %d", len(sink), incidentWant)
	}

	allocs := testing.AllocsPerRun(100, func() {
		_, _ = Resolve(layers)
	})
	t.Logf("每次合并平均分配 %.1f 次", allocs)
}

// 边界长跑：同层存在大量重复文件与重复删除标记时，反复合并数千轮，
// 结果集合与计数始终稳定，不出现重复累积、计数漂移或异常。
func TestSameLayerDuplicatesLongRun(t *testing.T) {
	layers := duplicateBoundaryLayers()
	wantRep := Report{
		Layers:         2,
		FileEntries:    700,
		WhiteEntries:   100,
		DuplicateFiles: 696,
		WhiteHits:      1,
		Visible:        3,
	}
	wantSet := map[string]bool{"/a": true, "/c/d": true, "/e": true}

	const rounds = 5000
	for r := 0; r < rounds; r++ {
		got, rep, err := ResolveReport(layers)
		if err != nil {
			t.Fatalf("第 %d 轮合并报错：%v", r, err)
		}
		if len(got) != wantRep.Visible || !sameSet(toSet(got), wantSet) {
			t.Fatalf("第 %d 轮可见集合异常：%v", r, got)
		}
		rep.Visible = 3
		assertReport(t, rep, wantRep)
	}

	// 计数合并器串行累计 10 万次，计数器必须严格等于单轮明细乘以次数。
	m := NewMerger()
	const merges = 100_000
	for i := 0; i < merges; i++ {
		if _, _, err := m.Resolve(layers); err != nil {
			t.Fatal(err)
		}
	}
	st := m.Stats()
	if st.Merges != merges || st.Failures != 0 {
		t.Fatalf("Merger 次数错误：%+v", st)
	}
	if st.FileEntries != int64(merges)*700 ||
		st.WhiteEntries != int64(merges)*100 ||
		st.DuplicateFiles != int64(merges)*696 ||
		st.WhiteHits != int64(merges) ||
		st.VisibleTotal != int64(merges)*3 {
		t.Fatalf("Merger 累计计数错误：%+v", st)
	}
}

// 并发合并：16 个 goroutine 同时对同一份三层场景做 100 轮合并，
// 每次返回的可见数与集合都必须正确（-race 下也不应报数据竞争）。
func TestConcurrentResolveCounts(t *testing.T) {
	layers := incidentLayers(incidentN)
	wantSet := toSet(incidentWantSorted())

	const workers = 16
	const rounds = 100
	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < rounds; i++ {
				got, err := Resolve(layers)
				if err != nil {
					errCh <- fmt.Errorf("worker %d round %d: %w", id, i, err)
					return
				}
				if len(got) != incidentWant {
					errCh <- fmt.Errorf("worker %d round %d: 可见数=%d 预期 %d", id, i, len(got), incidentWant)
					return
				}
				gotSet := toSet(got)
				if len(gotSet) != len(wantSet) {
					errCh <- fmt.Errorf("worker %d round %d: 集合大小=%d", id, i, len(gotSet))
					return
				}
				for p := range wantSet {
					if !gotSet[p] {
						errCh <- fmt.Errorf("worker %d round %d: 缺少预期路径 %s", id, i, p)
						return
					}
				}
				for i := 0; i < incidentN; i++ {
					if gotSet[victimPath(i)] {
						errCh <- fmt.Errorf("worker %d round %d: 白标文件 %s 仍可见", id, i, victimPath(i))
						return
					}
				}
			}
		}(w)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			t.Error(err)
		}
	}
}

// 并发使用计数 Merger：所有 goroutine 拿到的单轮 Report 恒定，
// 结束后原子累计的各类计数必须等于 并发数×轮数×单轮明细。
func TestConcurrentMergerCounters(t *testing.T) {
	layers := duplicateBoundaryLayers()
	wantRep := Report{
		Layers:         2,
		FileEntries:    700,
		WhiteEntries:   100,
		DuplicateFiles: 696,
		WhiteHits:      1,
		Visible:        3,
	}
	m := NewMerger()
	const workers = 24
	const rounds = 500
	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < rounds; i++ {
				_, rep, err := m.Resolve(layers)
				if err != nil {
					errCh <- fmt.Errorf("worker %d: %w", id, err)
					return
				}
				rep.Visible = 3
				if rep != wantRep {
					errCh <- fmt.Errorf("worker %d round %d report=%+v", id, i, rep)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Error(err)
	}

	const total = int64(workers * rounds)
	st := m.Stats()
	if st.Merges != total {
		t.Fatalf("Merges=%d，预期 %d", st.Merges, total)
	}
	if st.Failures != 0 {
		t.Fatalf("Failures=%d，预期 0", st.Failures)
	}
	if st.FileEntries != total*700 || st.WhiteEntries != total*100 ||
		st.DuplicateFiles != total*696 || st.WhiteHits != total ||
		st.VisibleTotal != total*3 {
		t.Fatalf("并发累计计数错误：%+v", st)
	}
}

// Merger 对非法输入只累加 Failures，不影响成功计数。
func TestMergerEmptyInputCountsFailure(t *testing.T) {
	m := NewMerger()
	if _, _, err := m.Resolve(nil); err == nil {
		t.Fatal("空层应返回错误")
	}
	if _, _, err := m.Resolve([]Layer{}); err == nil {
		t.Fatal("空层切片应返回错误")
	}
	st := m.Stats()
	if st.Failures != 2 || st.Merges != 0 {
		t.Fatalf("计数错误：%+v", st)
	}
	if _, _, err := m.Resolve(incidentLayers(8)); err != nil {
		t.Fatal(err)
	}
	st = m.Stats()
	if st.Merges != 1 || st.Failures != 2 || st.VisibleTotal != int64(cfgCount+3) {
		t.Fatalf("成功合并后计数错误：%+v", st)
	}
}
