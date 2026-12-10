package nscheck

import (
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// TestBoundarySoakNoAnomaly 对应验收口径“命名空间边界上长期运行不异常”：
// 反复在同一组 4 个容器 ID 上 Provision→审计→Release（身份序列单调
// 递增、索引随释放清除），同时有读者并发审计；结束后核对计数自洽、
// 所有快照干净、goroutine 与堆不泄漏、末期单轮延迟不退化。
//
// 短模式（go test -short）缩小轮数，供 CI 快速反馈；默认轮数足以
// 触发 map 桶复用、计数器与调度边界问题。配合 -race 运行。
func TestBoundarySoakNoAnomaly(t *testing.T) {
	rounds := 3000
	if testing.Short() {
		rounds = 300
	}
	ids := [4]string{"soak-a", "soak-b", "soak-c", "soak-d"}

	m := NewManager()
	stop := make(chan struct{})
	var readerWg sync.WaitGroup
	var badSnapshots atomic.Int64
	var readerAudits atomic.Int64
	for r := 0; r < 4; r++ {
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
					badSnapshots.Add(1)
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
	start := time.Now()

	for i := 0; i < rounds; i++ {
		t0 := time.Now()
		for _, id := range ids {
			if _, err := m.Provision(id); err != nil {
				t.Fatalf("round %d Provision %s：%v", i, id, err)
			}
		}
		if rep := m.Audit(); !rep.Isolated {
			t.Fatalf("round %d 拓扑非隔离：%s", i, rep.Canonical())
		}
		for _, id := range ids {
			if err := m.Release(id); err != nil {
				t.Fatalf("round %d Release %s：%v", i, id, err)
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
	elapsed := time.Since(start)

	close(stop)
	readerWg.Wait()

	st := m.Stats()
	if m.Len() != 0 {
		t.Fatalf("浸泡结束后应全部释放，Len=%d", m.Len())
	}
	wantProvisions := int64(4 * rounds)
	if st.Provisions != wantProvisions || st.Releases != wantProvisions {
		t.Fatalf("计数不自洽：provisions=%d releases=%d，期望各 %d（stats=%+v）",
			st.Provisions, st.Releases, wantProvisions, st)
	}
	if st.Rejections != 0 {
		t.Fatalf("浸泡过程不应有拒绝：%+v", st)
	}
	if badSnapshots.Load() != 0 {
		t.Fatalf("浸泡期间出现 %d 个非隔离快照", badSnapshots.Load())
	}

	runtime.GC()
	var memAfter runtime.MemStats
	runtime.ReadMemStats(&memAfter)
	gAfter := runtime.NumGoroutine()
	heapGrowth := int64(memAfter.HeapAlloc) - int64(memBefore.HeapAlloc)
	if heapGrowth < 0 {
		heapGrowth = 0
	}

	sortDurations(early)
	sortDurations(late)
	earlyMed := early[len(early)/2]
	lateMed := late[len(late)/2]
	t.Logf("浸泡 %d 轮耗时 %s；单轮中位 首=%v 末=%v max=%v；读者审计 %d 次；堆增长 %dKiB；goroutine %d→%d",
		rounds, elapsed, earlyMed, lateMed, maxRound, readerAudits.Load(),
		heapGrowth/1024, gBefore, gAfter)

	// 延迟不退化：末期中位远低于 10ms，且不超过首期中位的 20 倍再加余量。
	if lateMed > 10*time.Millisecond {
		t.Fatalf("末期单轮中位耗时 %v 超过 10ms，边界运行退化", lateMed)
	}
	if lateMed > earlyMed*20+200*time.Microsecond {
		t.Fatalf("末期延迟 %v 相对首期 %v 显著退化", lateMed, earlyMed)
	}
	// 结构都是小 map/切片，堆增长留 8MB 宽松上限（真正的 16MB 进程预算由 cmd/nsverify 的 RSS 检查把关）。
	if heapGrowth > 8<<20 {
		t.Fatalf("浸泡后堆增长 %d 字节超过 8MB，疑似泄漏", heapGrowth)
	}
	if gAfter > gBefore+4 {
		t.Fatalf("goroutine 疑似泄漏：%d→%d", gBefore, gAfter)
	}
}

// TestManagerChurnIdentityNeverRepeats 长期 churn 后，新分配的标识
// 绝不与当前集合冲突，且单调序号保证跨轮次标识不重复。
func TestManagerChurnIdentityNeverRepeats(t *testing.T) {
	m := NewManager()
	const rounds = 2000
	seen := make(map[string]struct{}, 4*rounds)
	for i := 0; i < rounds; i++ {
		for _, id := range []string{"x", "y"} {
			ns, err := m.Provision(id)
			if err != nil {
				t.Fatalf("round %d provision %s：%v", i, id, err)
			}
			for _, v := range ns.Values() {
				if _, dup := seen[v]; dup {
					t.Fatalf("标识 %s 在长期 churn 中重复分配", v)
				}
				seen[v] = struct{}{}
			}
		}
		if r := m.Audit(); !r.Isolated {
			t.Fatalf("round %d 审计非隔离", i)
		}
		if err := m.Release("x"); err != nil {
			t.Fatal(err)
		}
		if err := m.Release("y"); err != nil {
			t.Fatal(err)
		}
	}
	if m.Len() != 0 {
		t.Fatalf("结束后 Len=%d", m.Len())
	}
}

func sortDurations(ds []time.Duration) { sort.Slice(ds, func(i, j int) bool { return ds[i] < ds[j] }) }
