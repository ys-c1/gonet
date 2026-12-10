package partition

import (
	"math/rand"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"gonet/internal/model"
)

// ownersOf 由计数表构造一个「每个成员持有连续区间」的初始归属，
// 区间内成员 ID 与 members 下标一致。
func ownersOf(counts []int, members []int) []int {
	out := make([]int, 0, len(members)*2)
	for i, c := range counts {
		for k := 0; k < c; k++ {
			out = append(out, members[i])
		}
	}
	return out
}

// checkInvariants 校验归属表的通用不变量。
func checkInvariants(t *testing.T, n int, owners, members []int, moved int) {
	t.Helper()
	if len(owners) != n {
		t.Fatalf("归属表长度 %d，应为 %d", len(owners), n)
	}
	counts, extra := Counts(owners, members)
	if extra != 0 {
		t.Fatalf("有 %d 个分区不属于任何当前成员", extra)
	}
	sum := 0
	for _, c := range counts {
		sum += c
	}
	if sum != n {
		t.Fatalf("计数之和 %d，应为 %d", sum, n)
	}
	if s := Skew(counts); s > 1 {
		t.Fatalf("分布偏差 %d 超过 1：%v", s, counts)
	}
	if moved < 0 || moved > n {
		t.Fatalf("搬迁数 %d 越界", moved)
	}
}

// TestRebalanceScenario 复现题面：10 分区 3 消费者，4/3/3 的分布，
// 再均衡只搬 「4/3/3 → 4/4/2」式的失衡，且搬迁数不超过 3。
func TestRebalanceScenario(t *testing.T) {
	const n = 10
	members := []int{0, 1, 2}
	// 当前：0 号 4 个，1、2 号各 3 个。
	before := ownersOf([]int{4, 3, 3}, members)
	if got := Skew([]int{4, 3, 3}); got != 1 {
		t.Fatalf("初始偏差应为 1：%d", got)
	}

	// 2 号离场：10 个分区分给 2 个成员，目标 5/5。
	after, moved, err := Rebalance(n, before, []int{0, 1})
	if err != nil {
		t.Fatal(err)
	}
	checkInvariants(t, n, after, []int{0, 1}, moved)
	counts, _ := Counts(after, []int{0, 1})
	if counts[0] != 5 || counts[1] != 5 {
		t.Fatalf("2 成员应为 5/5：%v", counts)
	}
	// 原 2 号的 3 个分区必须迁出，且只迁这些：搬迁 = 3 ≤ 3。
	if moved != 3 {
		t.Fatalf("搬迁应为 3：%d", moved)
	}
	if got := Skew(counts); got != 0 {
		t.Fatalf("2 成员偏差应为 0：%d", got)
	}

	// 3 成员：10 = 4+3+3 或 3+3+4 都合法，偏差 ≤ 1。
	after3, _, err := Rebalance(n, before, members)
	if err != nil {
		t.Fatal(err)
	}
	checkInvariants(t, n, after3, members, 0)
	if s := Skew(mustCounts(t, after3, members)); s > 1 {
		t.Fatalf("原本就均衡的 4/3/3 再均衡后偏差仍应 ≤1：%d", s)
	}
}

func mustCounts(t *testing.T, owners, members []int) []int {
	t.Helper()
	c, extra := Counts(owners, members)
	if extra != 0 {
		t.Fatalf("额外分区 %d", extra)
	}
	return c
}

// TestRebalanceMinimalMoves 验证搬迁数等于理论下界。
//
// 下界：对每个成员 max(0, 当前持有 - 目标份额) 之和。任何合法方案都至少要搬这么多。
func TestRebalanceMinimalMoves(t *testing.T) {
	rng := rand.New(rand.NewSource(7))
	for iter := 0; iter < 500; iter++ {
		n := rng.Intn(200)
		m := rng.Intn(12) + 1
		members := make([]int, m)
		for i := range members {
			members[i] = i * 3 // 稀疏 ID
		}
		before := make([]int, n)
		for i := range before {
			switch rng.Intn(10) {
			case 0:
				before[i] = -1 // 未分配
			case 1:
				before[i] = 10_000 + i // 已离场成员
			default:
				before[i] = members[rng.Intn(m)]
			}
		}
		after, moved, err := Rebalance(n, before, members)
		if err != nil {
			t.Fatalf("n=%d m=%d: %v", n, m, err)
		}
		checkInvariants(t, n, after, members, moved)

		counts := mustCounts(t, after, members)
		cur, _ := Counts(before, members)
		// 搬迁数的精确下界：已分配的旧分区里，能原地保留的至多
		// Σ min(cur[i], target[i])。所以 moved = (已分配数) - Σmin。
		unassigned := 0
		for _, o := range before {
			if o == -1 {
				unassigned++
			}
		}
		lb := (n - unassigned)
		for i := range members {
			if cur[i] < counts[i] {
				lb -= cur[i]
			} else {
				lb -= counts[i]
			}
		}
		if moved < lb {
			t.Fatalf("n=%d m=%d 搬迁 %d 少于下界 %d（before=%v after=%v）",
				n, m, moved, lb, cur, counts)
		}
		// 本实现的结构保证搬迁恰好等于下界：超出份额的和迁出成员的分区。
		if moved != lb {
			t.Fatalf("n=%d m=%d 搬迁 %d 应等于下界 %d（cur=%v after=%v）",
				n, m, moved, lb, cur, counts)
		}
	}
}

// TestRebalanceDeterministic 同一输入多次运行结果一致；
// 且与成员列表的 map 迭代顺序无关（本实现不使用 map 迭代）。
func TestRebalanceDeterministic(t *testing.T) {
	before := ownersOf([]int{4, 3, 3}, []int{0, 1, 2})
	for i := 0; i < 50; i++ {
		a, mv, err := Rebalance(10, before, []int{0, 1, 2})
		if err != nil {
			t.Fatal(err)
		}
		b, mv2, _ := Rebalance(10, before, []int{0, 1, 2})
		if mv != mv2 {
			t.Fatalf("搬迁数不稳定：%d vs %d", mv, mv2)
		}
		for k := range a {
			if a[k] != b[k] {
				t.Fatalf("第 %d 次归属不稳定：%d vs %d", i, a[k], b[k])
			}
		}
	}
}

// TestRebalanceRoundTrip 加入成员再移除、移除再加入，归属复原且不累积搬迁。
// 这是「成员数变化边界上长期运行不异常」的核心性质。
func TestRebalanceRoundTrip(t *testing.T) {
	const n = 10
	members := []int{0, 1, 2}
	base := ownersOf([]int{4, 3, 3}, members)

	for _, newID := range []int{3, 42, 999} {
		joined, movedIn, err := Rebalance(n, base, append(append([]int(nil), members...), newID))
		if err != nil {
			t.Fatal(err)
		}
		// 4 成员：10 = 3+3+2+2，偏差 1。
		checkInvariants(t, n, joined, append(members, newID), movedIn)
		// 回到原成员列表，应完全复原。
		back, movedBack, err := Rebalance(n, joined, members)
		if err != nil {
			t.Fatal(err)
		}
		checkInvariants(t, n, back, members, movedBack)
		if movedBack != movedIn {
			t.Fatalf("进出对称搬迁数应相等：进 %d 出 %d", movedIn, movedBack)
		}
		for i := range base {
			if back[i] != base[i] {
				t.Fatalf("加入再移除后归属未复原：分区 %d %d→%d", i, base[i], back[i])
			}
		}

		// 先移除一个老成员再加入同 ID 的新成员，等价于换人：
		// 新成员接手原成员的份额，应完全复原。
		without, convOut, err := Rebalance(n, base, []int{0, 1})
		if err != nil {
			t.Fatal(err)
		}
		checkInvariants(t, n, without, []int{0, 1}, convOut)
		again, convIn, err := Rebalance(n, without, members)
		if err != nil {
			t.Fatal(err)
		}
		checkInvariants(t, n, again, members, convIn)
		for i := range base {
			if again[i] != base[i] {
				t.Fatalf("移除再补位后归属未复原：分区 %d %d→%d", i, base[i], again[i])
			}
		}
	}
}

// TestRebalanceBadOptions 非法入参。
func TestRebalanceBadOptions(t *testing.T) {
	cases := []struct {
		name    string
		n       int
		before  []int
		members []int
	}{
		{"负分区数", -1, nil, []int{0}},
		{"无成员", 3, []int{-1, -1, -1}, nil},
		{"长度不符", 3, []int{0, 1}, []int{0, 1}},
		{"重复成员", 2, []int{0, 1}, []int{0, 0}},
		{"负成员", 2, []int{0, 1}, []int{0, -1}},
		{"归属越界", 2, []int{0, -2}, []int{0}},
		{"超上限", MaxPartitions + 1, make([]int, MaxPartitions+1), []int{0}},
	}
	for _, c := range cases {
		if _, _, err := Rebalance(c.n, c.before, c.members); err != model.ErrBadOption {
			t.Fatalf("%s：应返回 ErrBadOption，得到 %v", c.name, err)
		}
	}
}

// TestRebalanceLargeMemory 大量分区下内存不超 64MiB。
func TestRebalanceLargeMemory(t *testing.T) {
	if testing.Short() {
		t.Skip("大表内存测试在 -short 下跳过")
	}
	const n = 512 << 10 // 512K 分区，int 归属表约 4MiB，新旧两份 8MiB
	members := []int{0, 1, 2, 3, 4, 5, 6, 7}
	before := make([]int, n)
	for i := range before {
		before[i] = members[i%len(members)]
	}
	runtime.GC()
	var m0 runtime.MemStats
	runtime.ReadMemStats(&m0)
	start := time.Now()
	after, moved, err := Rebalance(n, before, []int{0, 1, 2, 3, 4, 5, 6, 7, 8})
	if err != nil {
		t.Fatal(err)
	}
	runtime.GC()
	var m1 runtime.MemStats
	runtime.ReadMemStats(&m1)
	if used := int64(m1.HeapAlloc) - int64(m0.HeapAlloc); used > 64<<20 {
		t.Fatalf("再均衡增量堆 %d 字节超过 64MiB", used)
	}
	checkInvariants(t, n, after, []int{0, 1, 2, 3, 4, 5, 6, 7, 8}, moved)
	// 8→9 成员，9 个新人只有 1/9 的份额，搬迁数不应超过份额上限。
	if moved > n/8 {
		t.Fatalf("搬迁 %d 超过失衡下界", moved)
	}
	t.Logf("512K 分区再均衡耗时 %v，搬迁 %d", time.Since(start), moved)
}

// TestRebalanceLatency p99 ≤ 20ms。
//
// 用可复现的合成负载测每次规划的墙钟分位数。题面 200ms 的耗时来自
// 逐分区到共享队列排队；这里量纯计算路径，并留出充足余量。
func TestRebalanceLatency(t *testing.T) {
	if testing.Short() {
		t.Skip("延迟测试在 -short 下跳过")
	}
	const n = 64 << 10
	const rounds = 200
	rng := rand.New(rand.NewSource(99))
	members := []int{0, 1, 2}
	before := ownersOf([]int{n / 3, n / 3, n - 2*(n/3)}, members)

	samples := make([]time.Duration, 0, rounds)
	for r := 0; r < rounds; r++ {
		// 每轮随机地在 2~4 个成员之间变化，模拟上下线抖动。
		m := 2 + rng.Intn(3)
		ms := make([]int, m)
		for i := range ms {
			ms[i] = i
		}
		t0 := time.Now()
		after, _, err := Rebalance(n, before, ms)
		if err != nil {
			t.Fatal(err)
		}
		samples = append(samples, time.Since(t0))
		before = after
	}
	sort.Slice(samples, func(i, j int) bool { return samples[i] < samples[j] })
	p99 := samples[(len(samples)*99)/100]
	if p99 > 20*time.Millisecond {
		t.Fatalf("再均衡 p99 %v 超过 20ms", p99)
	}
	t.Logf("n=%d 轮次=%d p50=%v p99=%v max=%v",
		n, rounds, samples[len(samples)/2], p99, samples[len(samples)-1])
}

// TestCoordinatorConcurrent 并发上下线时计数正确。
//
// 多组 goroutine 反复 Add/Remove，所有返回的计数快照都必须自洽，
// 累计计数的账要能对上；最后成员集合与归属必须完好。
func TestCoordinatorConcurrent(t *testing.T) {
	const n = 100
	c, err := NewCoordinator(n, 3)
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	var badSnapshots, adds, removes int64
	stop := time.Now().Add(2 * time.Second)
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func(seed int64) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(seed))
			for time.Now().Before(stop) {
				if rng.Intn(2) == 0 {
					counts, moved, err := c.Add()
					if err != nil {
						atomic.AddInt64(&badSnapshots, 1)
						continue
					}
					atomic.AddInt64(&adds, 1)
					if !selfConsistent(counts, n) || moved > n {
						atomic.AddInt64(&badSnapshots, 1)
					}
					continue
				}
				ms := c.Members()
				if len(ms) <= 1 {
					continue
				}
				victim := ms[rng.Intn(len(ms))]
				counts, moved, err := c.Remove(victim)
				if err == model.ErrNotFound || err == model.ErrConflict {
					continue // 竞争下被别的 goroutine 先移除了，合法
				}
				if err != nil {
					atomic.AddInt64(&badSnapshots, 1)
					continue
				}
				atomic.AddInt64(&removes, 1)
				if !selfConsistent(counts, n) || moved > n {
					atomic.AddInt64(&badSnapshots, 1)
				}
			}
		}(int64(w + 1))
	}
	wg.Wait()

	counts, extra := c.Counts()
	st := c.Stats()
	if badSnapshots != 0 {
		t.Fatalf("有 %d 次返回的快照不自洽", badSnapshots)
	}
	if extra != 0 || !selfConsistent(counts, n) {
		t.Fatalf("终态计数不自洽：counts=%v extra=%d", counts, extra)
	}
	if st.Adds+3 != int64(len(c.Members()))+st.Removes {
		t.Fatalf("成员数账对不上：3+adds(%d)-removes(%d) != %d",
			st.Adds, st.Removes, len(c.Members()))
	}
	t.Logf("并发 2s：adds=%d removes=%d rebalances=%d moved=%d 终态成员=%d counts=%v",
		st.Adds, st.Removes, st.Rebalances, st.Moved, len(c.Members()), counts)
}

func selfConsistent(counts []int, n int) bool {
	sum := 0
	for _, c := range counts {
		sum += c
	}
	return sum == n && Skew(counts) <= 1
}

// TestCoordinatorBoundarySoak 成员数在边界（1↔2↔3）上长期抖动，不异常、不漂移。
func TestCoordinatorBoundarySoak(t *testing.T) {
	if testing.Short() {
		t.Skip("边界长跑在 -short 下跳过")
	}
	const n = 10
	c, err := NewCoordinator(n, 3)
	if err != nil {
		t.Fatal(err)
	}
	// 1. 反复把成员数拉到 1 再拉回 3，计数与偏差必须始终合法。
	for round := 0; round < 200; round++ {
		for len(c.Members()) > 1 {
			ms := c.Members()
			counts, mv, err := c.Remove(ms[len(ms)-1])
			if err != nil {
				t.Fatalf("round %d 移除失败：%v", round, err)
			}
			if !selfConsistent(counts, n) || mv > n {
				t.Fatalf("round %d 移除非自洽：%v moved=%d", round, counts, mv)
			}
		}
		if counts, _ := c.Counts(); len(counts) == 1 && counts[0] != n {
			t.Fatalf("单成员应独占全部分区：%v", counts)
		}
		for len(c.Members()) < 3 {
			counts, mv, err := c.Add()
			if err != nil {
				t.Fatalf("round %d 加入失败：%v", round, err)
			}
			if !selfConsistent(counts, n) || mv > n {
				t.Fatalf("round %d 加入非自洽：%v moved=%d", round, counts, mv)
			}
		}
	}
	// 2. 只有成员集合回到原样、且 ID 未复用时，归属不可能复原（ID 一直在增长）；
	//    这里验证的是结构不变量和计数守恒，而不是逐 ID 复原。
	counts, extra := c.Counts()
	if extra != 0 || !selfConsistent(counts, n) {
		t.Fatalf("长跑后不自洽：%v extra=%d", counts, extra)
	}
	st := c.Stats()
	if int64(3)+st.Adds-st.Removes != int64(len(c.Members())) {
		t.Fatalf("成员数账对不上：3+%d-%d != %d", st.Adds, st.Removes, len(c.Members()))
	}
}

// TestCoordinatorDuplicateRemove 移除不存在成员报 ErrNotFound，移除最后一个报 ErrConflict。
func TestCoordinatorDuplicateRemove(t *testing.T) {
	c, _ := NewCoordinator(5, 2)
	if _, _, err := c.Remove(99); err != model.ErrNotFound {
		t.Fatalf("不存在应 ErrNotFound：%v", err)
	}
	if _, _, err := c.Remove(0); err != nil {
		t.Fatal(err)
	}
	if _, _, err := c.Remove(1); err != model.ErrConflict {
		t.Fatalf("最后一个成员应拒绝移除：%v", err)
	}
	if got := c.Members(); len(got) != 1 || got[0] != 1 {
		t.Fatalf("剩余成员应为 [1]：%v", got)
	}
}

// TestCoordinatorEmpty 0 分区与 0 成员起步。
func TestCoordinatorEmpty(t *testing.T) {
	c, err := NewCoordinator(0, 0)
	if err != nil {
		t.Fatal(err)
	}
	if got := c.Owners(); len(got) != 0 {
		t.Fatalf("0 分区应为空表：%v", got)
	}
	if _, _, err := c.Add(); err != nil {
		t.Fatal(err)
	}
	if counts, _ := c.Counts(); len(counts) != 1 || counts[0] != 0 {
		t.Fatalf("1 成员应持有 0 个：%v", counts)
	}
}

// TestAssignOwnersMatchesAssign 首次分配的结果与旧 Assign 的计数一致。
func TestAssignOwnersMatchesAssign(t *testing.T) {
	for _, n := range []int{0, 1, 5, 10, 99, 1000} {
		for m := 1; m <= 12; m++ {
			members := make([]int, m)
			for i := range members {
				members[i] = i
			}
			owners, err := AssignOwners(n, members)
			if err != nil {
				t.Fatalf("n=%d m=%d: %v", n, m, err)
			}
			got, extra := Counts(owners, members)
			if extra != 0 {
				t.Fatalf("n=%d m=%d 有未归属分区", n, m)
			}
			want, _ := Assign(n, m)
			if s := Skew(got); s > 1 || s != Skew(want) {
				t.Fatalf("n=%d m=%d 偏差 %d，Assign 偏差 %d", n, m, s, Skew(want))
			}
			for i := range want {
				if got[i] != want[i] {
					t.Fatalf("n=%d m=%d 计数不同：%v vs %v", n, m, got, want)
				}
			}
		}
	}
}
