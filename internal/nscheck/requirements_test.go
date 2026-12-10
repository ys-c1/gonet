package nscheck

import (
	"fmt"
	"runtime"
	"testing"
	"time"
)

// startupBootstrap 是验收口径里“启动”的被测路径：
// 建注册中心 → 为四个容器分配四维独立命名空间 → 全量审计出报告。
// 不含任何 sleep 或真实系统调用，只做本模块负责的身份分配与检测。
func startupBootstrap() (*Manager, Report) {
	m := NewManager()
	for i := 1; i <= 4; i++ {
		if _, err := m.Provision(fmt.Sprintf("app-%d", i)); err != nil {
			panic(err)
		}
	}
	return m, m.Audit()
}

// TestStartupBudget100ms 单次四命名空间引导必须在 100ms 预算内；
// 实际实现是微秒级，这里给足调度余量，防止共享 CI 抖动造成误报。
func TestStartupBudget100ms(t *testing.T) {
	// 冷启动一次（含首次 map 增长等）。
	coldStart := time.Now()
	_, rep := startupBootstrap()
	cold := time.Since(coldStart)
	if !rep.Isolated {
		t.Fatalf("冷启动拓扑应隔离：%s", rep.Canonical())
	}
	if cold > 100*time.Millisecond {
		t.Fatalf("冷启动引导耗时 %v 超过 100ms 预算", cold)
	}

	const n = 200
	durations := make([]time.Duration, n)
	var max time.Duration
	for i := 0; i < n; i++ {
		t0 := time.Now()
		_, r := startupBootstrap()
		d := time.Since(t0)
		durations[i] = d
		if d > max {
			max = d
		}
		if !r.Isolated {
			t.Fatalf("第 %d 次引导拓扑非隔离", i)
		}
	}
	sortDurations(durations)
	median := durations[n/2]
	p99 := durations[len(durations)*99/100]
	t.Logf("四命名空间引导：冷启动=%v 中位=%v p99=%v max=%v（预算 100ms）", cold, median, p99, max)
	if median > 100*time.Millisecond || p99 > 100*time.Millisecond || max > 100*time.Millisecond {
		t.Fatalf("启动耗时超预算：median=%v p99=%v max=%v", median, p99, max)
	}
}

// TestCoreMemoryFootprint 四命名空间核心结构（Manager + 4 条记录 +
// 审计报告）的堆增量必须远低于 16MB 进程预算；进程级 RSS 口径由
// cmd/nsverify 在真实验收运行中用 ProcessRSSBytes 把关。
func TestCoreMemoryFootprint(t *testing.T) {
	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)

	m, rep := startupBootstrap()
	// 再生成若干份报告，模拟启动期多次检测。
	for i := 0; i < 64; i++ {
		_ = m.Audit()
		_ = rep.Canonical()
	}
	runtime.GC()
	var after runtime.MemStats
	runtime.ReadMemStats(&after)

	growth := int64(after.HeapAlloc) - int64(before.HeapAlloc)
	if growth < 0 {
		growth = 0
	}
	rss, rssOK := ProcessRSSBytes()
	// 注意：这里只记录 RSS。16MiB 是“验收进程/组件”的运行预算，由
	// cmd/nsverify 以普通构建（非 -race 测试二进制）在真实验收运行中强制；
	// race 检测二进制自带插桩运行时，RSS 天然更高，不能作为该口径的判据。
	t.Logf("四命名空间核心堆增量=%dKiB；当前测试进程 RSS=%dMiB（可读=%v，race 下偏高属正常）；HeapAlloc=%dKiB Sys=%dKiB",
		growth/1024, rss/1024/1024, rssOK, after.HeapAlloc/1024, after.Sys/1024)
	const coreLimit = 2 << 20 // 核心结构自身 2MB 上限，相对 16MB 总预算留足余量
	if growth > coreLimit {
		t.Fatalf("核心堆增量 %d 字节超过 %d", growth, coreLimit)
	}
}

// TestAcceptanceScenarioNumbers 把题面的四个数字口径钉成回归测试：
// 旧拓扑检出 1 个 net 共享组；新拓扑共享组 0；检测结论可重复。
func TestAcceptanceScenarioNumbers(t *testing.T) {
	old := Audit(incidentTopology())
	if old.SharedGroupCount != 1 || old.Violations[0].Dimension != DimNet {
		t.Fatalf("旧拓扑应检出唯一 net 共享组：%s", old.Canonical())
	}
	m := NewManager()
	for i := 1; i <= 4; i++ {
		if _, err := m.Provision(fmt.Sprintf("ns-%d", i)); err != nil {
			t.Fatal(err)
		}
	}
	newRep := m.Audit()
	if newRep.SharedGroupCount != 0 || !newRep.Isolated {
		t.Fatalf("新拓扑共享维度必须为 0：%s", newRep.Canonical())
	}
	if old.Canonical() != Audit(incidentTopology()).Canonical() {
		t.Fatal("事故拓扑检测结论不可复现")
	}
}

func BenchmarkAuditIncidentFour(b *testing.B) {
	list := incidentTopology()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = Audit(list)
	}
}

func BenchmarkAuditIsolatedFour(b *testing.B) {
	list := []Named{
		{Name: "app-1", NS: Namespace{PID: "p1", Net: "n1", Mount: "m1", UTS: "u1"}},
		{Name: "app-2", NS: Namespace{PID: "p2", Net: "n2", Mount: "m2", UTS: "u2"}},
		{Name: "app-3", NS: Namespace{PID: "p3", Net: "n3", Mount: "m3", UTS: "u3"}},
		{Name: "app-4", NS: Namespace{PID: "p4", Net: "n4", Mount: "m4", UTS: "u4"}},
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = Audit(list)
	}
}

func BenchmarkAudit256(b *testing.B) {
	list := make([]Named, 256)
	for i := range list {
		list[i] = Named{Name: fmt.Sprintf("c-%03d", i), NS: Namespace{
			PID: fmt.Sprintf("p-%d", i), Net: fmt.Sprintf("n-%d", i),
			Mount: fmt.Sprintf("m-%d", i), UTS: fmt.Sprintf("u-%d", i),
		}}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = Audit(list)
	}
}

func BenchmarkManagerProvisionFour(b *testing.B) {
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		m := NewManager()
		for j := 1; j <= 4; j++ {
			if _, err := m.Provision(fmt.Sprintf("app-%d", j)); err != nil {
				b.Fatal(err)
			}
		}
		_ = m.Audit()
	}
}
