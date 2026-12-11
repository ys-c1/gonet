package reuseport

import (
	"errors"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"gonet/internal/model"
)

// flowsFrom 生成一批来自同一源地址、源端口各不相同的连接。
// 这正是题面场景：客户端反复建连，源端口由临时端口分配器递增。
func flowsFrom(n, basePort int) []Flow {
	out := make([]Flow, n)
	for i := range out {
		out[i] = Flow{
			SrcIP:   "10.1.2.3",
			SrcPort: basePort + i,
			DstIP:   "10.9.9.9",
			DstPort: 443,
			Proto:   6,
		}
	}
	return out
}

// spread 返回把 10 条连接分给 3 个监听者时的分布与占用监听者数。
func spread(t *testing.T, fns []Flow) []int {
	t.Helper()
	tab, err := NewTable(1024, []string{"L0", "L1", "L2"})
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range fns {
		if _, err := tab.Admit(f); err != nil {
			t.Fatalf("Admit 失败：%v", err)
		}
	}
	c := tab.Counts()
	if sum := sumInts(c); sum != len(fns) {
		t.Fatalf("计数之和 %d 应为 %d：%v", sum, len(fns), c)
	}
	return c
}

func sumInts(c []int) int {
	s := 0
	for _, x := range c {
		s += x
	}
	return s
}

func usedListeners(c []int) int {
	n := 0
	for _, x := range c {
		if x > 0 {
			n++
		}
	}
	return n
}

// TestSameSourceSpreadsAcrossListeners 复现事故：同一源地址的 10 条连接
// 必须落到所有 3 个监听者上，且分布均衡——不是全落到同一个、其余空闲。
func TestSameSourceSpreadsAcrossListeners(t *testing.T) {
	c := spread(t, flowsFrom(10, 32768))
	if used := usedListeners(c); used != 3 {
		t.Fatalf("同一源地址的 10 条连接应覆盖全部 3 个监听者，实际覆盖 %d 个：%v", used, c)
	}
	if skew := Skew(c); skew > 1 {
		t.Fatalf("分布应均衡（极差 ≤1），实际 %v", c)
	}
	t.Logf("同一源地址 10 条连接 -> %v", c)
}

// TestSameSourceDoesNotAllHitOne 用多种源端口基值复验，排除"恰好某一批散开"。
func TestSameSourceDoesNotAllHitOne(t *testing.T) {
	for base := 10000; base < 10064; base += 7 {
		c := spread(t, flowsFrom(10, base))
		if usedListeners(c) < 2 {
			t.Fatalf("base=%d 的 10 条连接只覆盖 %d 个监听者：%v", base, usedListeners(c), c)
		}
	}
}

// TestFullTupleChangesOwnership 改变四元组任一分量都会改变散列（不是只看源地址）。
func TestFullTupleChangesOwnership(t *testing.T) {
	base := Flow{SrcIP: "10.1.2.3", SrcPort: 40000, DstIP: "10.9.9.9", DstPort: 443, Proto: 6}
	variants := []Flow{
		{SrcIP: "10.1.2.4", SrcPort: base.SrcPort, DstIP: base.DstIP, DstPort: base.DstPort, Proto: base.Proto},
		{SrcIP: base.SrcIP, SrcPort: base.SrcPort + 1, DstIP: base.DstIP, DstPort: base.DstPort, Proto: base.Proto},
		{SrcIP: base.SrcIP, SrcPort: base.SrcPort, DstIP: "10.9.9.10", DstPort: base.DstPort, Proto: base.Proto},
		{SrcIP: base.SrcIP, SrcPort: base.SrcPort, DstIP: base.DstIP, DstPort: 8443, Proto: base.Proto},
		{SrcIP: base.SrcIP, SrcPort: base.SrcPort, DstIP: base.DstIP, DstPort: base.DstPort, Proto: 17},
	}
	seen := map[uint64]string{Hash(base): "base"}
	for i, v := range variants {
		h := Hash(v)
		if h == Hash(base) {
			t.Fatalf("变体 %d 与原值散列相同：只看了一部分四元组", i)
		}
		if prev, dup := seen[h]; dup {
			t.Fatalf("变体 %d 与 %s 散列碰撞", i, prev)
		}
		seen[h] = fmt.Sprint(i)
	}
	if Hash(base) != Hash(base) {
		t.Fatal("同一输入散列不稳定")
	}
}

// TestMemberChangeMigrationUnderTwo 验收：3→4 个监听者时迁移不超过 2 条。
func TestMemberChangeMigrationUnderTwo(t *testing.T) {
	tab, err := NewTable(1024, []string{"L0", "L1", "L2"})
	if err != nil {
		t.Fatal(err)
	}
	flows := flowsFrom(10, 32768)
	before := make(map[Flow]string, len(flows))
	for _, f := range flows {
		id, err := tab.Admit(f)
		if err != nil {
			t.Fatal(err)
		}
		before[f] = id
	}

	moved, err := tab.SetMembers([]string{"L0", "L1", "L2", "L3"})
	if err != nil {
		t.Fatal(err)
	}
	if moved > 2 {
		t.Fatalf("加入一个监听者迁移了 %d 条，超过 2 条", moved)
	}

	// 逐条核对：确实迁走的连接不超过 2 条，且每条都在新分布下。
	actual := 0
	total := 0
	for _, f := range flows {
		id, ok := tab.Owner(f)
		if !ok {
			t.Fatalf("迁移后连接丢了：%+v", f)
		}
		total++
		if id != before[f] {
			actual++
		}
	}
	if total != len(flows) {
		t.Fatalf("迁移后连接数 %d 应为 %d", total, len(flows))
	}
	if actual != moved {
		t.Fatalf("逐条统计迁移 %d，SetMembers 报告 %d", actual, moved)
	}
	if actual > 2 {
		t.Fatalf("逐条统计迁移 %d 超过 2", actual)
	}
	if skew := Skew(tab.Counts()); skew > 1 {
		t.Fatalf("迁移后分布不均衡：%v", tab.Counts())
	}
	if got := tab.Counts(); got[0] != 3 || got[1] != 3 {
		// 前 10 条连接在新分布里应回到 3/3/2/2 的份额（余数给前两位）。
		t.Fatalf("3→4 后份额应为 [3 3 2 2]：%v", got)
	}
	t.Logf("3→4 监听者：前 %v 后 %v，迁移 %d 条", []int{4, 3, 3}, tab.Counts(), moved)
}

// TestMigrationLowerBound 迁移数等于理论下界：只搬离场者的连接，
// 以及为均衡必须挤出的最少连接。
func TestMigrationLowerBound(t *testing.T) {
	rng := newLCG(7)
	for iter := 0; iter < 300; iter++ {
		n := 1 + rng.intn(120)
		ms := 1 + rng.intn(8)
		members := make([]string, ms)
		for i := range members {
			members[i] = fmt.Sprintf("L%d", i)
		}
		tab, err := NewTable(1024, members)
		if err != nil {
			t.Fatal(err)
		}
		flows := make([]Flow, n)
		for i := range flows {
			flows[i] = Flow{SrcIP: fmt.Sprintf("10.0.%d.%d", rng.intn(4), rng.intn(256)), SrcPort: 1024 + i,
				DstIP: "10.9.9.9", DstPort: 443, Proto: 6}
		}
		before := make(map[Flow]string, n)
		for _, f := range flows {
			id, err := tab.Admit(f)
			if err != nil {
				t.Fatal(err)
			}
			before[f] = id
		}

		// 随机加入或移除一个成员。
		var next []string
		if ms == 1 || rng.intn(2) == 0 {
			next = append(append([]string(nil), members...), fmt.Sprintf("N%d", iter))
		} else {
			victim := rng.intn(ms)
			for i, id := range members {
				if i != victim {
					next = append(next, id)
				}
			}
		}
		moved, err := tab.SetMembers(next)
		if err != nil {
			t.Fatalf("n=%d m=%d: %v", n, ms, err)
		}
		membersAfter, counts, total := tab.Snapshot()
		if total != n || sumInts(counts) != n {
			t.Fatalf("迁移后连接数不对：total=%d sum=%d n=%d", total, sumInts(counts), n)
		}
		if s := Skew(counts); s > 1 {
			t.Fatalf("迁移后偏差 %d 超过 1：%v", s, counts)
		}

		// 逐条核对迁移数与报告值一致。
		actual := 0
		afterCounts := make(map[string]int, len(membersAfter))
		for i, id := range membersAfter {
			afterCounts[id] = counts[i]
		}
		for _, f := range flows {
			id, ok := tab.Owner(f)
			if !ok {
				t.Fatalf("连接丢了")
			}
			if id != before[f] {
				actual++
			}
		}
		if actual != moved {
			t.Fatalf("逐条 %d 与报告 %d 不一致（n=%d before=%v after=%v）", actual, moved, n, before, afterCounts)
		}

		// 下界按成员身份算：每个成员名下减少的连接数即为必须迁出的量。
		// 离场成员全部计，在场成员只计超出新份额的部分。
		beforeCounts := make(map[string]int, len(members))
		for _, id := range before {
			beforeCounts[id]++
		}
		lb := 0
		for id, c := range beforeCounts {
			if afterCounts[id] < c {
				lb += c - afterCounts[id]
			}
		}
		if moved != lb {
			t.Fatalf("迁移 %d 不等于下界 %d（n=%d members=%v→%v before=%v after=%v moved=%d）",
				moved, lb, n, members, membersAfter, beforeCounts, afterCounts, moved)
		}
	}
}

// TestReorderNoMigration 成员集合不变、只是列表顺序变化时零迁移。
// 目标份额按成员身份而非下标分配，重排不应触发任何搬动。
func TestReorderNoMigration(t *testing.T) {
	tab, err := NewTable(1024, []string{"L0", "L1", "L2"})
	if err != nil {
		t.Fatal(err)
	}
	flows := flowsFrom(10, 32768)
	owners := make(map[Flow]string, len(flows))
	for _, f := range flows {
		id, err := tab.Admit(f)
		if err != nil {
			t.Fatal(err)
		}
		owners[f] = id
	}
	reorders := [][]string{
		{"L2", "L1", "L0"},
		{"L1", "L2", "L0"},
		{"L0", "L2", "L1"},
		{"L2", "L0", "L1"},
		{"L1", "L0", "L2"},
	}
	for _, ms := range reorders {
		moved, err := tab.SetMembers(ms)
		if err != nil {
			t.Fatal(err)
		}
		if moved != 0 {
			t.Fatalf("重排为 %v 迁移了 %d 条，应为 0", ms, moved)
		}
		for _, f := range flows {
			if id, _ := tab.Owner(f); id != owners[f] {
				t.Fatalf("重排为 %v 后归属漂移：%+v %s→%s", ms, f, owners[f], id)
			}
		}
		// 分布按成员 ID 对齐后必须不变。
		dist := tab.Distribution()
		if dist["L0"] != 4 || dist["L1"] != 3 || dist["L2"] != 3 {
			t.Fatalf("重排为 %v 后分布变了：%v", ms, dist)
		}
	}
}

// TestMemberAddRemoveRoundTrip 加入再移除同一监听者后，各监听者计数回到
// 加入前的分布，不累积漂移；也验证"成员数变化这一边界上不退化"。
func TestMemberAddRemoveRoundTrip(t *testing.T) {
	tab, err := NewTable(1024, []string{"L0", "L1", "L2"})
	if err != nil {
		t.Fatal(err)
	}
	flows := flowsFrom(10, 32768)
	for _, f := range flows {
		if _, err := tab.Admit(f); err != nil {
			t.Fatal(err)
		}
	}
	base := tab.Counts()
	baseOwners := make(map[Flow]string, len(flows))
	for _, f := range flows {
		id, _ := tab.Owner(f)
		baseOwners[f] = id
	}

	for round := 0; round < 50; round++ {
		in, err := tab.SetMembers([]string{"L0", "L1", "L2", "L3"})
		if err != nil {
			t.Fatal(err)
		}
		if s := Skew(tab.Counts()); s > 1 {
			t.Fatalf("第 %d 轮加入后偏差 %d", round, s)
		}
		out, err := tab.SetMembers([]string{"L0", "L1", "L2"})
		if err != nil {
			t.Fatal(err)
		}
		got := tab.Counts()
		if !equalInts(got, base) {
			t.Fatalf("第 %d 轮加入再移除后分布漂移：%v vs %v", round, got, base)
		}
		if in != out {
			t.Fatalf("第 %d 轮进出迁移数不对称：进 %d 出 %d", round, in, out)
		}
		for _, f := range flows {
			if id, _ := tab.Owner(f); id != baseOwners[f] {
				t.Fatalf("第 %d 轮归属漂移：%+v %s→%s", round, f, baseOwners[f], id)
			}
		}
	}
}

// TestListenerCountBoundary 监听者数量在 1↔2↔3 边界上抖动：始终均衡、
// 不丢连接、迁移数不超过下界，且单监听者时全部归它。
func TestListenerCountBoundary(t *testing.T) {
	tab, err := NewTable(1024, []string{"L0"})
	if err != nil {
		t.Fatal(err)
	}
	flows := flowsFrom(10, 32768)
	for _, f := range flows {
		if _, err := tab.Admit(f); err != nil {
			t.Fatal(err)
		}
	}
	if c := tab.Counts(); len(c) != 1 || c[0] != 10 {
		t.Fatalf("单监听者应独占 10 条：%v", c)
	}

	for round := 0; round < 100; round++ {
		for _, ms := range [][]string{
			{"L0", "L1"},
			{"L0", "L1", "L2"},
			{"L0", "L1", "L2", "L3"},
			{"L0", "L1", "L2"},
			{"L0", "L1"},
			{"L0"},
		} {
			if _, err := tab.SetMembers(ms); err != nil {
				t.Fatalf("第 %d 轮 %v：%v", round, ms, err)
			}
			c := tab.Counts()
			if sumInts(c) != 10 {
				t.Fatalf("第 %d 轮 %v 丢连接：%v", round, ms, c)
			}
			if Skew(c) > 1 {
				t.Fatalf("第 %d 轮 %v 分布退化：%v", round, ms, c)
			}
			if len(ms) == 1 && c[0] != 10 {
				t.Fatalf("单监听者应独占：%v", c)
			}
		}
	}
}

// TestDuplicateFlowKeepsOwner 同一四元组重复建连（重传/同端口重连）保持归属。
func TestDuplicateFlowKeepsOwner(t *testing.T) {
	tab, err := NewTable(8, []string{"L0", "L1", "L2"})
	if err != nil {
		t.Fatal(err)
	}
	f := Flow{SrcIP: "10.1.2.3", SrcPort: 32768, DstIP: "10.9.9.9", DstPort: 443, Proto: 6}
	first, err := tab.Admit(f)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 1000; i++ {
		id, err := tab.Admit(f)
		if err != nil {
			t.Fatalf("第 %d 次重复建连失败：%v", i, err)
		}
		if id != first {
			t.Fatalf("重复建连归属漂移：%s → %s", first, id)
		}
	}
	if tab.Len() != 1 {
		t.Fatalf("重复建连不应占新条目：Len=%d", tab.Len())
	}
	st := tab.Stats()
	if st.Existing != 1000 || st.Admitted != 1 {
		t.Fatalf("计数不对：%+v", st)
	}
}

// TestFailureRateBelowOnePercent 验收：新建失败率低于 0.01%。
// 表容量足够时不丢任何连接；容量不足时计数如实反映，且失败率可量化。
func TestFailureRateBelowOnePercent(t *testing.T) {
	tab, err := NewTable(DefaultCapacity, []string{"L0", "L1", "L2"})
	if err != nil {
		t.Fatal(err)
	}
	flows := flowsFrom(50000, 20000)
	for _, f := range flows {
		if _, err := tab.Admit(f); err != nil {
			t.Fatalf("容量充足时不应失败：%v", err)
		}
	}
	st := tab.Stats()
	if st.FailureRate() != 0 {
		t.Fatalf("容量充足时失败率应为 0：%v (%+v)", st.FailureRate(), st)
	}
	if st.Rejected != 0 || st.Admitted != int64(len(flows)) {
		t.Fatalf("计数不对：%+v", st)
	}

	// 小表验证满载边界：失败必须被计数，不得静默丢弃。
	small, err := NewTable(4, []string{"L0", "L1"})
	if err != nil {
		t.Fatal(err)
	}
	ok := 0
	for _, f := range flowsFrom(8, 20000) {
		if _, err := small.Admit(f); err == nil {
			ok++
		} else if !errors.Is(err, model.ErrFull) {
			t.Fatalf("表满应返回 ErrFull，实际 %v", err)
		}
	}
	st = small.Stats()
	if ok != 4 || st.Rejected != 4 || st.AdmitCalls != 8 {
		t.Fatalf("满载计数不对：ok=%d %+v", ok, st)
	}
	if st.FailureRate() != 0.5 {
		t.Fatalf("满载失败率应为 0.5：%v", st.FailureRate())
	}
}

// TestConcurrentAdmitDistribution 验收：并发建连观测到的分布与串行一致。
//
// 有界负载分配会随入表顺序在并列候选间做取舍，因此逐条归属不保证与串行
// 顺序完全相同；验收口径是"分布一致"：各监听者连接数相同、极差 ≤1、
// 且每条连接都能查到归属。
func TestConcurrentAdmitDistribution(t *testing.T) {
	// 串行基准。
	serial, err := NewTable(4096, []string{"L0", "L1", "L2"})
	if err != nil {
		t.Fatal(err)
	}
	flows := flowsFrom(3000, 1024)
	for _, f := range flows {
		if _, err := serial.Admit(f); err != nil {
			t.Fatal(err)
		}
	}
	wantCounts := serial.Counts()

	// 并发：8 个 goroutine 各处理一段，同一批连接。
	conc, err := NewTable(4096, []string{"L0", "L1", "L2"})
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	var bad int64
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := w; i < len(flows); i += 8 {
				if _, err := conc.Admit(flows[i]); err != nil {
					atomic.AddInt64(&bad, 1)
				}
			}
		}(w)
	}
	wg.Wait()
	if bad != 0 {
		t.Fatalf("%d 次并发 Admit 失败", bad)
	}
	for _, f := range flows {
		if _, ok := conc.Owner(f); !ok {
			t.Fatalf("并发表中连接丢失：%+v", f)
		}
	}
	if !equalInts(conc.Counts(), wantCounts) {
		t.Fatalf("并发分布与串行不一致：%v vs %v", conc.Counts(), wantCounts)
	}
	if s := Skew(conc.Counts()); s > 1 {
		t.Fatalf("并发后分布退化：%v", conc.Counts())
	}
	st := conc.Stats()
	if st.Admitted != int64(len(flows)) {
		t.Fatalf("并发计数不对：%+v", st)
	}

	// 归属对同一条连接是稳定的：并发场景里重复 Admit 不会改变归属。
	owners := make(map[Flow]string, len(flows))
	for _, f := range flows {
		id, _ := conc.Owner(f)
		owners[f] = id
	}
	for _, f := range flows {
		if id, _ := conc.Admit(f); id != owners[f] {
			t.Fatalf("重复 Admit 改变归属：%+v %s→%s", f, owners[f], id)
		}
	}
}

// TestConcurrentSetMembers 并发成员变更：计数始终自洽，连接不丢不重。
func TestConcurrentSetMembers(t *testing.T) {
	const extra = 2000
	tab, err := NewTable(4096, []string{"L0", "L1", "L2"})
	if err != nil {
		t.Fatal(err)
	}
	flows := flowsFrom(2000, 1024)
	for _, f := range flows {
		if _, err := tab.Admit(f); err != nil {
			t.Fatal(err)
		}
	}

	var wg sync.WaitGroup
	var bad int64
	var added int64
	stop := make(chan struct{})
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			sets := [][]string{
				{"L0", "L1", "L2"},
				{"L0", "L1", "L2", "L3"},
				{"L0", "L1"},
				{"L0", "L1", "L2", "L3", "L4"},
			}
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				if _, err := tab.SetMembers(sets[(w+i)%len(sets)]); err != nil {
					atomic.AddInt64(&bad, 1)
					return
				}
				// 同一把锁下的快照必须自洽；总数与当时已入表条数一致即可。
				_, c, total := tab.Snapshot()
				if sumInts(c) != total || Skew(c) > 1 {
					atomic.AddInt64(&bad, 1)
					return
				}
			}
		}(w)
	}
	// 同时持续建连，与成员变更交错。
	for i := 0; i < extra; i++ {
		f := Flow{SrcIP: "10.5.5.5", SrcPort: 30000 + i, DstIP: "10.9.9.9", DstPort: 443, Proto: 6}
		if _, err := tab.Admit(f); err != nil {
			t.Fatalf("并发期间建连失败：%v", err)
		}
		atomic.AddInt64(&added, 1)
		if i%100 == 0 {
			time.Sleep(time.Millisecond)
		}
	}
	close(stop)
	wg.Wait()
	if bad != 0 {
		t.Fatalf("并发成员变更出现 %d 次不自洽", bad)
	}
	_, c, total := tab.Snapshot()
	if total != len(flows)+extra || sumInts(c) != total || Skew(c) > 1 {
		t.Fatalf("终态不自洽：total=%d counts=%v", total, c)
	}
	for _, f := range flows {
		if _, ok := tab.Owner(f); !ok {
			t.Fatalf("并发成员变更后连接丢失：%+v", f)
		}
	}
	if want := int64(len(flows) + extra); tab.Stats().Admitted != want {
		t.Fatalf("Admitted=%d 应为 %d", tab.Stats().Admitted, want)
	}
}

// TestReleaseFreesEntries 连接关闭后表项回收，长期运行不会把表撑满。
func TestReleaseFreesEntries(t *testing.T) {
	tab, err := NewTable(16, []string{"L0", "L1", "L2"})
	if err != nil {
		t.Fatal(err)
	}
	flows := flowsFrom(16, 1000)
	for _, f := range flows {
		if _, err := tab.Admit(f); err != nil {
			t.Fatal(err)
		}
	}
	if tab.Len() != 16 {
		t.Fatalf("应装满 16 条：%d", tab.Len())
	}
	// 表满时新连接被拒。
	if _, err := tab.Admit(Flow{SrcIP: "10.1.2.3", SrcPort: 9999, DstIP: "10.9.9.9", DstPort: 443, Proto: 6}); !errors.Is(err, model.ErrFull) {
		t.Fatalf("满载应返回 ErrFull：%v", err)
	}

	// 关闭一半连接：表项回收、计数回落、容量重新可用。
	for _, f := range flows[:8] {
		if !tab.Release(f) {
			t.Fatalf("Release 未找到连接：%+v", f)
		}
	}
	if tab.Len() != 8 {
		t.Fatalf("释放后应剩 8 条：%d", tab.Len())
	}
	_, counts, total := tab.Snapshot()
	if total != 8 || sumInts(counts) != 8 {
		t.Fatalf("释放后计数不自洽：total=%d counts=%v", total, counts)
	}
	for i := 0; i < 8; i++ {
		f := Flow{SrcIP: "10.1.2.3", SrcPort: 20000 + i, DstIP: "10.9.9.9", DstPort: 443, Proto: 6}
		if _, err := tab.Admit(f); err != nil {
			t.Fatalf("释放后新连接不应失败：%v", err)
		}
	}
	if tab.Len() != 16 {
		t.Fatalf("应重新装满 16 条：%d", tab.Len())
	}
	// 重复 Release 是幂等的：第二次返回 false 且计数不变。
	if tab.Release(flows[0]) {
		t.Fatal("已释放的连接再次 Release 应返回 false")
	}
	if st := tab.Stats(); st.Released != 8 {
		t.Fatalf("Released 应为 8：%+v", st)
	}
	if s := Skew(tab.Counts()); s > 1 {
		t.Fatalf("释放/新建后分布应保持均衡：%v", tab.Counts())
	}
}

// TestMemoryBudget 验收：内存 32MB 以内。
func TestMemoryBudget(t *testing.T) {
	if testing.Short() {
		t.Skip("内存测试在 -short 下跳过")
	}
	if got := EstimatedBytes(MaxCapacity); got > MaxMemoryBytes {
		t.Fatalf("满容量估算 %d 字节超过预算 %d", got, MaxMemoryBytes)
	}
	if _, err := NewTable(MaxCapacity+1, []string{"L0"}); !errors.Is(err, model.ErrBadOption) {
		t.Fatalf("超容量应报 ErrBadOption：%v", err)
	}

	// 实测：建满 DefaultCapacity 条连接后的堆总占用。
	// map 在 make 时就按容量预留桶，因此"空表"已经占去大部分内存；
	// 测量要在建表前取基线，才能得到真实总量而不是增量假象。
	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)
	tab, err := NewTable(DefaultCapacity, []string{"L0", "L1", "L2", "L3", "L4", "L5", "L6", "L7"})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < DefaultCapacity; i++ {
		f := Flow{SrcIP: "10.0.0.1", SrcPort: i, DstIP: "10.9.9.9", DstPort: 443, Proto: 6}
		if _, err := tab.Admit(f); err != nil {
			t.Fatalf("第 %d 条入表失败：%v", i, err)
		}
	}
	runtime.GC()
	var after runtime.MemStats
	runtime.ReadMemStats(&after)
	total := int64(after.HeapAlloc) - int64(before.HeapAlloc)
	if total > MaxMemoryBytes {
		t.Fatalf("填满 %d 条后堆占用 %d 字节超过 32MiB", DefaultCapacity, total)
	}
	if tab.Len() != DefaultCapacity {
		t.Fatalf("应装满 %d 条：%d", DefaultCapacity, tab.Len())
	}
	perEntry := float64(total) / float64(DefaultCapacity)
	if perEntry > float64(entryBytes) {
		t.Fatalf("实测每条约 %.1f 字节，超过声明的 %d 字节", perEntry, entryBytes)
	}
	t.Logf("填满 %d 条连接：堆 %.2f MiB（%.1f B/条，声明上界 %d B/条）",
		DefaultCapacity, float64(total)/(1<<20), perEntry, entryBytes)
}

// TestBadOptions 非法入参。
func TestBadOptions(t *testing.T) {
	if _, err := NewTable(0, []string{"L0"}); !errors.Is(err, model.ErrBadOption) {
		t.Fatalf("零容量应报错：%v", err)
	}
	if _, err := NewTable(8, nil); !errors.Is(err, model.ErrBadOption) {
		t.Fatalf("无监听者应报错：%v", err)
	}
	if _, err := NewTable(8, []string{"L0", "L0"}); !errors.Is(err, model.ErrBadOption) {
		t.Fatalf("重复监听者应报错：%v", err)
	}
	if _, err := NewTable(8, []string{""}); !errors.Is(err, model.ErrBadOption) {
		t.Fatalf("空监听者 ID 应报错：%v", err)
	}
	tab, _ := NewTable(8, []string{"L0", "L1"})
	if _, err := tab.SetMembers(nil); !errors.Is(err, model.ErrBadOption) {
		t.Fatalf("清空监听者应报错：%v", err)
	}
	if _, err := tab.SetMembers([]string{"L0", "L0"}); !errors.Is(err, model.ErrBadOption) {
		t.Fatalf("重复监听者应报错：%v", err)
	}
	if _, err := Balance(1, 0); !errors.Is(err, model.ErrBadOption) {
		t.Fatalf("零监听者应报错：%v", err)
	}
	if _, err := Balance(-1, 3); !errors.Is(err, model.ErrBadOption) {
		t.Fatalf("负连接数应报错：%v", err)
	}
}

// TestRouteStateless 无状态路由：成员不变时稳定，成员变化只影响该成员的连接。
func TestRouteStateless(t *testing.T) {
	tab, err := NewTable(16, []string{"L0", "L1", "L2"})
	if err != nil {
		t.Fatal(err)
	}
	flows := flowsFrom(20000, 1024)
	before := make([]string, len(flows))
	for i, f := range flows {
		id, ok := tab.Route(f)
		if !ok {
			t.Fatal("Route 应返回监听者")
		}
		before[i] = id
	}
	// 成员不变：归属必须完全一致、且不占表项。
	for i, f := range flows {
		if id, _ := tab.Route(f); id != before[i] {
			t.Fatalf("成员不变时归属漂移：%+v", f)
		}
	}
	if tab.Len() != 0 {
		t.Fatalf("Route 不应占表项：Len=%d", tab.Len())
	}

	// 加入 L3：只有原本散列到 L3 的连接迁移。
	if _, err := tab.SetMembers([]string{"L0", "L1", "L2", "L3"}); err != nil {
		t.Fatal(err)
	}
	toNew := 0
	moved := 0
	for i, f := range flows {
		id, _ := tab.Route(f)
		if id == "L3" {
			toNew++
		}
		if id != before[i] {
			moved++
			if id != "L3" {
				t.Fatalf("加入 L3 后连接迁到了别的老成员：%+v %s→%s", f, before[i], id)
			}
		}
	}
	if moved != toNew {
		t.Fatalf("迁移 %d 应恰好等于散列到新成员的连接数 %d", moved, toNew)
	}
	// 20000 条、4 个成员，新成员应拿到接近 1/4。
	if toNew < 4000 || toNew > 6000 {
		t.Fatalf("散列分布明显偏斜：L3 拿到 %d/20000", toNew)
	}
}

// TestCountsConsistentWithDistribution 计数快照与分布快照一致。
func TestCountsConsistentWithDistribution(t *testing.T) {
	tab, err := NewTable(64, []string{"L0", "L1", "L2"})
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range flowsFrom(20, 100) {
		if _, err := tab.Admit(f); err != nil {
			t.Fatal(err)
		}
	}
	counts := tab.Counts()
	dist := tab.Distribution()
	members := tab.Members()
	if len(counts) != len(members) || len(dist) != len(members) {
		t.Fatalf("快照长度不一致：%v %v %v", counts, dist, members)
	}
	for i, id := range members {
		if dist[id] != counts[i] {
			t.Fatalf("分布与计数不一致：%s %d vs %d", id, dist[id], counts[i])
		}
		if n, ok := tab.Count(id); !ok || n != counts[i] {
			t.Fatalf("Count(%s) 不一致：%d %v", id, n, ok)
		}
	}
	if _, ok := tab.Count("nope"); ok {
		t.Fatal("非成员 Count 应返回 false")
	}
}

func equalInts(a, b []int) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// lcg 是确定性伪随机源，避免依赖 math/rand 的全局状态。
type lcg struct{ s uint64 }

func newLCG(seed uint64) *lcg { return &lcg{s: seed*6364136223846793005 + 1442695040888963407} }

func (r *lcg) next() uint64 {
	r.s = r.s*6364136223846793005 + 1442695040888963407
	return r.s >> 33
}

func (r *lcg) intn(n int) int { return int(r.next() % uint64(n)) }
