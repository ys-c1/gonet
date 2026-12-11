package nat

import (
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"gonet/internal/model"
)

// 本文件是 NAT 模块的验收回归集，逐条对应任务验收口径：
//  1. 外部端口冲突被统计并拒绝（含 120 次串行/并发冲突）；
//  2. 300 条长连接在远超初始老化窗口的虚拟时钟下因持续命中而不被老化断开；
//  3. 表项数与真实相符（冲突/拒绝/续期/重映射/老化后 Len 与计数自洽）；
//  4. 打满 MaxEntries 边界时堆增量不超过 16MiB，且满表冲突/查询不退化；
//  5. 并发新建后所有观测者看到的表项数一致，冲突计数无丢失（配合 -race）。

// ep 生成互不相同的内部/外部端点字符串。
func ep(id int, inside bool) string {
	hi := (id >> 8) & 0xff
	lo := id & 0xff
	if inside {
		// 10.0.hi.lo:port，id 与 IP 末两段一一对应，全局唯一。
		return fmt.Sprintf("10.0.%d.%d:%d", hi, lo, 10000+(id%50000))
	}
	// 172.16.hi.lo:port，外部端点全局唯一。
	return fmt.Sprintf("172.16.%d.%d:%d", hi, lo, 20000+(id%40000))
}

// TestAcceptConflict120 复现“2 个内部地址映射到同一外部端口、冲突 120 次
// 没有统计”：先建立 1 条占用外部端点 P 的映射，随后 120 个不同内部地址
// 反复映射到同一 P，必须每次返回 ErrConflict 且冲突计数恰好为 120，
// 原有映射不被破坏、表项数仍为 1。
func TestAcceptConflict120(t *testing.T) {
	tb := New()
	const sharedOutside = "198.51.100.7:40000"
	if err := tb.Add(Mapping{Inside: "10.0.0.1:1001", Outside: sharedOutside, Expire: 100000}); err != nil {
		t.Fatalf("首条映射应成功：%v", err)
	}

	for i := 0; i < 120; i++ {
		m := Mapping{
			Inside:  fmt.Sprintf("10.0.1.%d:%d", i&0xff, 2000+i),
			Outside: sharedOutside, // 与首条映射同一外部端口
			Expire:  100000,
		}
		if err := tb.Add(m); err != model.ErrConflict {
			t.Fatalf("第 %d 次冲突应返回 model.ErrConflict，实际：%v", i+1, err)
		}
	}

	if got := tb.Conflicts(); got != 120 {
		t.Fatalf("冲突计数应为 120，实际 %d（冲突未统计）", got)
	}
	if tb.Len() != 1 {
		t.Fatalf("120 次冲突均被拒绝，表项数应为 1，实际 %d", tb.Len())
	}
	if out, ok := tb.Lookup("10.0.0.1:1001", 1); !ok || out != sharedOutside {
		t.Fatalf("冲突后原有映射应原样保留：out=%q ok=%v", out, ok)
	}
	st := tb.Stats()
	if st.Conflicts != 120 || st.Adds != 1 {
		t.Fatalf("计数快照不自洽：%+v", st)
	}
}

// TestAcceptConflict120Concurrent 120 个 goroutine 同时冲击同一外部端口，
// 验证锁保护下冲突计数不丢更新、map 不并发写坏。
func TestAcceptConflict120Concurrent(t *testing.T) {
	tb := New()
	const sharedOutside = "203.0.113.9:45000"
	if err := tb.Add(Mapping{Inside: "10.1.0.1:1111", Outside: sharedOutside, Expire: 1 << 30}); err != nil {
		t.Fatal(err)
	}

	const n = 120
	var wg sync.WaitGroup
	start := make(chan struct{})
	var conflicts, otherErrs atomic.Int64
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			err := tb.Add(Mapping{
				Inside:  fmt.Sprintf("10.2.%d.%d:%d", i>>8, i&0xff, 3000+i),
				Outside: sharedOutside,
				Expire:  1 << 30,
			})
			if err == model.ErrConflict {
				conflicts.Add(1)
			} else if err != nil {
				otherErrs.Add(1)
				t.Errorf("意外错误：%v", err)
			}
		}(i)
	}
	close(start)
	wg.Wait()

	if conflicts.Load() != n {
		t.Fatalf("并发冲突应恰好 %d 次，实际 %d", n, conflicts.Load())
	}
	if otherErrs.Load() != 0 {
		t.Fatalf("出现非冲突错误 %d 次", otherErrs.Load())
	}
	if got := tb.Conflicts(); got != n {
		t.Fatalf("Conflicts() 应为 %d，实际 %d（并发计数丢失）", n, got)
	}
	if tb.Len() != 1 {
		t.Fatalf("并发冲突不应新增表项，Len=%d", tb.Len())
	}
}

// TestAcceptLongConnectionsSurviveAging300 复现“表项老化后 300 个长连接被
// 错误断开”：300 条表项初始窗口只有 60 个时钟单位，在 3600 个单位的虚拟
// 时长内每秒都有报文（Lookup）并周期性 Age 清扫；滑动续期后全部存活。
func TestAcceptLongConnectionsSurviveAging300(t *testing.T) {
	const n = 300
	const window = 60
	const horizon = 3600

	tb := New()
	insides := make([]string, n)
	for i := 0; i < n; i++ {
		insides[i] = fmt.Sprintf("10.20.%d.%d:50000", i>>8, i&0xff)
		m := Mapping{Inside: insides[i], Outside: fmt.Sprintf("198.18.%d.%d:%d", i>>8, i&0xff, 40000+i%1000), Expire: window}
		if err := tb.Add(m); err != nil {
			t.Fatalf("长连接 %d 建表失败：%v", i, err)
		}
	}
	if tb.Len() != n {
		t.Fatalf("建表后应为 %d 条，实际 %d", n, tb.Len())
	}

	// 模拟长连接持续有报文：每个时钟单位对全部连接做一次转发查找；
	// 每 30 个单位跑一次老化清扫（与真实老化线程一致）。
	for now := 1; now <= horizon; now++ {
		for i := 0; i < n; i++ {
			out, ok := tb.Lookup(insides[i], now)
			if !ok {
				t.Fatalf("长连接 %d 在 now=%d 被老化断开（滑动续期失效）", i, now)
			}
			if out == "" {
				t.Fatalf("长连接 %d 在 now=%d 返回空外部地址", i, now)
			}
		}
		if now%30 == 0 {
			if removed := tb.Age(now); removed != 0 {
				t.Fatalf("now=%d 的老化不应回收任何活跃长连接，回收 %d 条", now, removed)
			}
		}
	}

	// 最终一次老化（时刻已远超初始 Expire=60）后，300 条必须全部还在。
	if removed := tb.Age(horizon); removed != 0 {
		t.Fatalf("最终老化误删 %d 条活跃长连接", removed)
	}
	if tb.Len() != n {
		t.Fatalf("老化后表项数应为 %d，实际 %d", n, tb.Len())
	}
	for i := 0; i < n; i++ {
		if _, ok := tb.Lookup(insides[i], horizon+1); !ok {
			t.Fatalf("长连接 %d 在长跑结束后仍不可查", i)
		}
	}
	st := tb.Stats()
	if st.Aged != 0 {
		t.Fatalf("活跃长连接不应产生老化计数，Aged=%d", st.Aged)
	}
}

// TestAcceptIdleEntriesStillAge 反向对照：没有流量的表项仍须按 Expire 老化，
// 且 Lookup 命中后的滑动只延长一个窗口，不影响最终回收（守住骨架 TestNat）。
func TestAcceptIdleEntriesStillAge(t *testing.T) {
	tb := New()
	if err := tb.Add(Mapping{Inside: "10.0.0.1:80", Outside: "1.1.1.1:9000", Expire: 10}); err != nil {
		t.Fatal(err)
	}
	if _, ok := tb.Lookup("10.0.0.1:80", 5); !ok {
		t.Fatal("now=5 时应命中")
	}
	// 命中后续期到 5+10=15；now=20 仍应老化掉。
	if n := tb.Age(20); n != 1 {
		t.Fatalf("滑动后超过新截止时刻应老化 1 条，实际 %d", n)
	}
	if tb.Len() != 0 {
		t.Fatalf("老化后表应为空，Len=%d", tb.Len())
	}

	// 从未被查找的短窗口表项，到点即回收。
	tb2 := New()
	if err := tb2.Add(Mapping{Inside: "10.0.0.2:80", Outside: "1.1.1.2:9000", Expire: 5}); err != nil {
		t.Fatal(err)
	}
	if _, ok := tb2.Lookup("10.0.0.2:80", 4); !ok {
		t.Fatal("now=4 应命中")
	}
	if tb2.LiveLen(4) != 1 {
		t.Fatalf("now=4 有效表项应为 1，实际 %d", tb2.LiveLen(4))
	}
	if n := tb2.Age(10); n != 1 {
		t.Fatalf("应回收 1 条，实际 %d", n)
	}
	if tb2.Len() != 0 || tb2.LiveLen(10) != 0 {
		t.Fatalf("老化后 Len/LiveLen 应为 0：Len=%d LiveLen=%d", tb2.Len(), tb2.LiveLen(10))
	}
}

// TestAcceptCountMatchesReality 混合生命周期下表项数与各类计数严格相符。
func TestAcceptCountMatchesReality(t *testing.T) {
	tb := New()
	const n = 100
	for i := 0; i < n; i++ {
		if err := tb.Add(Mapping{Inside: ep(i, true), Outside: ep(i, false), Expire: 10000}); err != nil {
			t.Fatalf("新建 %d 失败：%v", i, err)
		}
	}
	if tb.Len() != n || tb.Count() != n {
		t.Fatalf("建表后 Len/Count 应为 %d：Len=%d Count=%d", n, tb.Len(), tb.Count())
	}

	// 30 次冲突拒绝，不增加表项。
	shared := ep(0, false)
	for i := 0; i < 30; i++ {
		err := tb.Add(Mapping{Inside: fmt.Sprintf("9.9.%d.%d:1", i>>8, i&0xff), Outside: shared, Expire: 1})
		if err != model.ErrConflict {
			t.Fatalf("冲突应被拒绝：%v", err)
		}
	}
	if tb.Len() != n {
		t.Fatalf("冲突后表项数仍应为 %d，实际 %d", n, tb.Len())
	}
	if tb.Conflicts() != 30 {
		t.Fatalf("冲突计数应为 30，实际 %d", tb.Conflicts())
	}

	// 同一 Inside、同一 Outside 重复登记：幂等续期，数量与 Adds 不变。
	if err := tb.Add(Mapping{Inside: ep(0, true), Outside: ep(0, false), Expire: 20000}); err != nil {
		t.Fatalf("同流续期应成功：%v", err)
	}
	st := tb.Stats()
	if st.Entries != n || st.Adds != n || st.Replaced != 0 {
		t.Fatalf("幂等续期不应改变数量/新建/替换计数：%+v", st)
	}

	// 同一 Inside 改映射到空闲外部端点：Replaced+1，Len 不变，旧外部端点释放。
	oldOutside := ep(1, false)
	newOutside := "100.64.0.9:5353"
	if err := tb.Add(Mapping{Inside: ep(1, true), Outside: newOutside, Expire: 20000}); err != nil {
		t.Fatalf("重映射应成功：%v", err)
	}
	if tb.Len() != n {
		t.Fatalf("重映射不改变表项数，Len=%d", tb.Len())
	}
	if tb.Stats().Replaced != 1 {
		t.Fatalf("替换计数应为 1：%+v", tb.Stats())
	}
	// 旧外部端点已释放，可被新的内部流占用。
	if err := tb.Add(Mapping{Inside: "10.99.0.1:1234", Outside: oldOutside, Expire: 20000}); err != nil {
		t.Fatalf("重映射释放的旧外部端点应可再次分配：%v", err)
	}
	if tb.Len() != n+1 {
		t.Fatalf("新增内部流后应为 %d，实际 %d", n+1, tb.Len())
	}
	// 新外部端点确实指向重映射后的 Inside。
	if out, ok := tb.Lookup(ep(1, true), 1); !ok || out != newOutside {
		t.Fatalf("重映射后查询应返回新外部端点：%q %v", out, ok)
	}

	// 全部老化：删除数 == 当前表项数，索引清空，计数自洽。
	removed := tb.Age(1_000_000)
	if removed != n+1 {
		t.Fatalf("应老化 %d 条，实际 %d", n+1, removed)
	}
	if tb.Len() != 0 {
		t.Fatalf("老化后 Len 应为 0，实际 %d", tb.Len())
	}
	st = tb.Stats()
	if st.Aged != n+1 || st.Adds != n+1 {
		t.Fatalf("终态计数不自洽：%+v", st)
	}
	if st.Adds != st.Entries+st.Aged {
		t.Fatalf("不变量 Adds == Entries + Aged 不成立：%+v", st)
	}
}

// TestAcceptConcurrentCreatesCountConsistent 并发新建 16000 条互不相同的
// 映射，结束后多个观测者并发读取 Len，必须始终等于真实表项数。
func TestAcceptConcurrentCreatesCountConsistent(t *testing.T) {
	tb := New()
	const workers = 32
	const perWorker = 500
	var seq atomic.Int64
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < perWorker; i++ {
				id := int(seq.Add(1)) - 1
				m := Mapping{
					Inside:  fmt.Sprintf("10.0.0.1:%d", 10000+id),
					Outside: fmt.Sprintf("1.1.1.1:%d", 30000+id),
					Expire:  1 << 30,
				}
				if err := tb.Add(m); err != nil {
					t.Errorf("并发新建失败 id=%d：%v", id, err)
					return
				}
			}
		}()
	}
	wg.Wait()

	want := workers * perWorker
	if got := tb.Len(); got != want {
		t.Fatalf("并发新建后 Len 应为 %d，实际 %d", want, got)
	}
	if st := tb.Stats(); st.Adds != want || st.Conflicts != 0 || st.Entries != want {
		t.Fatalf("并发计数不一致：%+v", st)
	}

	// 16 个观测者各读 200 次，所有观测必须一致且等于真值。
	var readers sync.WaitGroup
	for r := 0; r < 16; r++ {
		readers.Add(1)
		go func() {
			defer readers.Done()
			for i := 0; i < 200; i++ {
				if got := tb.Len(); got != want {
					t.Errorf("观测到的表项数 %d 与真实 %d 不一致", got, want)
					return
				}
			}
		}()
	}
	readers.Wait()
}

// TestAcceptBoundaryFullMemoryAndNoDegradation 打满 MaxEntries 边界：
// 内存增量 ≤16MiB、溢出返回 ErrFull、满表冲突/查询保持 O(1) 不退化。
func TestAcceptBoundaryFullMemoryAndNoDegradation(t *testing.T) {
	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)

	tb := New()
	for id := 0; id < MaxEntries; id++ {
		if err := tb.Add(Mapping{Inside: ep(id, true), Outside: ep(id, false), Expire: 1 << 30}); err != nil {
			t.Fatalf("打满过程中 id=%d Add 失败：%v", id, err)
		}
	}

	runtime.GC()
	var after runtime.MemStats
	runtime.ReadMemStats(&after)
	usedHeap := int64(after.HeapAlloc) - int64(before.HeapAlloc)
	const memLimit = int64(16 * 1024 * 1024)
	t.Logf("打满 %d 条：HeapAlloc 增量 %d 字节（%.2f MiB），MemoryBytes 估算 %d 字节（%.2f MiB）",
		tb.Len(), usedHeap, float64(usedHeap)/1024/1024, tb.MemoryBytes(), float64(tb.MemoryBytes())/1024/1024)
	if usedHeap > memLimit {
		t.Fatalf("打满后 Table 堆增量 %d 字节超过 16MiB 上限", usedHeap)
	}
	if tb.Len() != MaxEntries {
		t.Fatalf("边界表项数应为 %d，实际 %d", MaxEntries, tb.Len())
	}

	// 打满后再申请全新外部端点：明确容量不足，且不写入。
	err := tb.Add(Mapping{Inside: "10.255.255.255:65000", Outside: "8.8.8.8:53", Expire: 1})
	if err != model.ErrFull {
		t.Fatalf("表满时新流应返回 model.ErrFull，实际：%v", err)
	}
	if tb.Len() != MaxEntries {
		t.Fatalf("ErrFull 不应改变表项数，Len=%d", tb.Len())
	}

	// 满表冲突路径：1000 次针对已占用外部端点的冲突，必须全部计数、快速返回。
	occupiedOutside := ep(0, false)
	const storm = 1000
	start := time.Now()
	for i := 0; i < storm; i++ {
		err := tb.Add(Mapping{
			Inside:  fmt.Sprintf("10.250.%d.%d:%d", i>>8, i&0xff, 50000+i%1000),
			Outside: occupiedOutside,
			Expire:  1,
		})
		if err != model.ErrConflict {
			t.Fatalf("满表冲突第 %d 次应返回 ErrConflict，实际：%v", i, err)
		}
	}
	d := time.Since(start)
	t.Logf("满表 %d 条下 %d 次冲突耗时 %v（平均 %v）", MaxEntries, storm, d, d/storm)
	if tb.Conflicts() != storm {
		t.Fatalf("满表冲突计数应为 %d，实际 %d", storm, tb.Conflicts())
	}
	if tb.Len() != MaxEntries {
		t.Fatalf("冲突风暴后表项数应保持 %d，实际 %d", MaxEntries, tb.Len())
	}
	// O(n) 全表扫描实现会在满表上退化为 O(N*storm)；宽松上限 2s 足以拦截回归，
	// 正常 O(1) 实现通常在数毫秒内完成（race 下也远低于此）。
	if d > 2*time.Second {
		t.Fatalf("满表冲突耗时 %v 超过 2s，边界上发生退化（疑似全表扫描）", d)
	}

	// 满表查询：全部表项都能 O(1) 命中且外部地址正确。
	qStart := time.Now()
	for id := 0; id < MaxEntries; id++ {
		got, ok := tb.Lookup(ep(id, true), 1)
		if !ok || got != ep(id, false) {
			t.Fatalf("满表查询 id=%d 错误：got=%q ok=%v", id, got, ok)
		}
	}
	qd := time.Since(qStart)
	t.Logf("满表 %d 次查询耗时 %v（平均 %v）", MaxEntries, qd, qd/MaxEntries)
}

// TestAcceptConcurrentChurnUnderRace 并发增/查/老化混合负载，配合
// `go test -race` 验证锁与索引维护在长跑 churn 下无数据竞争、无索引漂移。
func TestAcceptConcurrentChurnUnderRace(t *testing.T) {
	tb := New()
	const perWriter = 2000
	var seq atomic.Int64
	var wg sync.WaitGroup

	// 4 个写者：不断新建互不相同的长窗口表项。
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < perWriter; i++ {
				id := int(seq.Add(1)) - 1
				if err := tb.Add(Mapping{
					Inside:  fmt.Sprintf("10.64.%d.%d:%d", id>>8, id&0xff, 1000+id%50000),
					Outside: fmt.Sprintf("172.31.%d.%d:%d", id>>8, id&0xff, 1000+id%50000),
					Expire:  1 << 30,
				}); err != nil {
					t.Errorf("churn Add 失败：%v", err)
					return
				}
			}
		}()
	}

	// 1 个老化者：now 远小于所有 Expire，不应回收任何表项，只并发遍历加锁。
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 200; i++ {
			if n := tb.Age(1000); n != 0 {
				t.Errorf("长窗口表项不应被老化，n=%d", n)
				return
			}
		}
	}()

	// 4 个读者：并发 Len/Conflicts/Stats，不断言中间值，只要求不 panic/不 race。
	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 2000; i++ {
				_ = tb.Len()
				_ = tb.Conflicts()
				_ = tb.Stats()
			}
		}()
	}
	wg.Wait()

	want := 4 * perWriter
	if tb.Len() != want {
		t.Fatalf("churn 结束后 Len 应为 %d，实际 %d", want, tb.Len())
	}
}

func BenchmarkLookupHit(b *testing.B) {
	tb := New()
	if err := tb.Add(Mapping{Inside: "10.0.0.1:80", Outside: "1.1.1.1:9000", Expire: 1 << 30}); err != nil {
		b.Fatal(err)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, ok := tb.Lookup("10.0.0.1:80", 1); !ok {
			b.Fatal("lookup miss")
		}
	}
}

func BenchmarkAddRefresh(b *testing.B) {
	tb := New()
	m := Mapping{Inside: "10.0.0.1:80", Outside: "1.1.1.1:9000", Expire: 1 << 30}
	if err := tb.Add(m); err != nil {
		b.Fatal(err)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := tb.Add(m); err != nil { // 同一 Inside 幂等续期，O(1)
			b.Fatal(err)
		}
	}
}
