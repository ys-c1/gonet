package flowctl

import (
	"math/rand"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unsafe"
)

const KiB = 1024

// 事故复现：64 KiB 上限下旧实现接受 96 KiB 申请，之后 1200 次重试
// 全部被丢弃且没有回执。新实现在第一次申请就拒绝并回执，
// 因此“无回执丢弃”为 0。
func TestIncidentReproduction(t *testing.T) {
	old := &NaiveLegacy{Limit: 64 * KiB, Burst: 96 * KiB}
	if err := old.Request(96 * KiB); err != nil {
		t.Fatalf("旧实现应接受 96 KiB 申请：%v", err)
	}
	if old.Used != 96*KiB {
		t.Fatalf("旧实现已用应越过上限到 96 KiB：%d", old.Used)
	}
	for i := 0; i < 1200; i++ {
		if err := old.Request(1); err == nil {
			t.Fatalf("第 %d 次重试不应被接受", i+1)
		}
	}
	if old.Dropped != 1200 || old.Receipts != 0 {
		t.Fatalf("旧实现应 1200 次无回执丢弃：drops=%d receipts=%d",
			old.Dropped, old.Receipts)
	}

	q, err := NewQuota(64 * KiB)
	if err != nil {
		t.Fatal(err)
	}
	r := q.Request(96 * KiB)
	if r.Granted() || r.Status != StatusOverLimit || r.Err() == nil {
		t.Fatalf("96 KiB 超过 64 KiB 上限，应当场拒绝并回执：%+v", r)
	}
	if r.Seq == 0 || q.ReceiptsRecorded() != 1 {
		t.Fatalf("拒绝必须留下回执：seq=%d recorded=%d", r.Seq, q.ReceiptsRecorded())
	}
	if q.Used() != 0 {
		t.Fatalf("拒绝后已用量不应变化：%d", q.Used())
	}
	for i := 0; i < 1200; i++ {
		if got := q.Request(1); !got.Granted() || got.Seq == 0 {
			t.Fatalf("第 %d 次申请应被授予且带回执：%+v", i+1, got)
		}
	}
	st := q.Stats()
	if st.Requests != 1201 || st.Receipts != st.Requests {
		t.Fatalf("每次申请都应有且只有一个回执：%+v", st)
	}
	if st.OverLimit != 1 || st.Insufficient != 0 {
		t.Fatalf("只有首次超限申请被拒绝：%+v", st)
	}
	// 无回执丢弃 = 申请数 - 回执数 = 0，这是验收的硬性口径。
	if drops := st.Requests - st.Receipts; drops != 0 {
		t.Fatalf("无回执丢弃应为 0：%d", drops)
	}
}

// 边界：申请量正好等于配额上限必须成功，不等同于超限。
// 上限 + 1 与“额度用尽后再申请 1 字节”都必须拒绝且带回执。
func TestQuotaExactLimitBoundary(t *testing.T) {
	q, err := NewQuota(64 * KiB)
	if err != nil {
		t.Fatal(err)
	}
	r := q.Request(64 * KiB)
	if !r.Granted() || r.Used != 64*KiB || r.Available != 0 {
		t.Fatalf("等于上限的申请应被授予：%+v", r)
	}
	over := q.Request(64*KiB + 1)
	if over.Status != StatusOverLimit || over.Err() == nil {
		t.Fatalf("上限 + 1 应超限拒绝：%+v", over)
	}
	full := q.Request(1)
	if full.Status != StatusInsufficient || full.Err() == nil {
		t.Fatalf("额度用尽后应余额不足拒绝：%+v", full)
	}
	if q.Available() != 0 || q.Used() != 64*KiB {
		t.Fatalf("拒绝不应改变已用量：used=%d avail=%d", q.Used(), q.Available())
	}

	// 释放后，边界再次精确成立：可用 X 时申请 X 成功、X+1 失败。
	q.Release(10 * KiB)
	if r := q.Request(10 * KiB); !r.Granted() {
		t.Fatalf("等于可用量的申请应被授予：%+v", r)
	}
	if r := q.Request(1); r.Status != StatusInsufficient {
		t.Fatalf("超出可用量 1 字节应拒绝：%+v", r)
	}
}

// 分类顺序：超限优先于余额不足，参数非法优先于两者，且各自错误码正确。
func TestQuotaClassificationOrder(t *testing.T) {
	q, err := NewQuota(64 * KiB)
	if err != nil {
		t.Fatal(err)
	}
	if r := q.Request(0); r.Err() == nil {
		t.Fatal("零申请应报参数错误")
	}
	for _, n := range []int{0, -1, -64 * KiB} {
		r := q.Request(n)
		if r.Status != StatusInvalid || r.Err() == nil || r.Seq == 0 {
			t.Fatalf("%d 应判为非法并回执：%+v", n, r)
		}
	}
	q.Release(1) // 无已用，归还被钳制，不改变记账恒等式
	if q.Used() != 0 {
		t.Fatalf("空配额归还后不应为负：%d", q.Used())
	}
}

// 时延：单次判定（含回执）必须低于 0.05ms。用纳秒累计后取平均与 p99。
func TestQuotaDecisionLatency(t *testing.T) {
	const samples = 200_000
	q, err := NewQuota(64 * KiB)
	if err != nil {
		t.Fatal(err)
	}
	q.Request(32 * KiB)

	// 预热，避免首次调用和调度抖动进入样本。
	for i := 0; i < 10_000; i++ {
		q.Request(1)
		q.Release(1)
	}

	ds := make([]time.Duration, samples)
	for i := range ds {
		start := time.Now()
		r := q.Request(1)
		ds[i] = time.Since(start)
		if !r.Granted() {
			t.Fatalf("第 %d 次申请不应失败：%+v", i, r)
		}
		q.Release(1)
	}
	var total time.Duration
	for _, d := range ds {
		total += d
	}
	avg := total / samples
	if avg > DecisionBudget {
		t.Fatalf("平均判定 %v 超过预算 %v", avg, DecisionBudget)
	}
	// 验收口径按单次判定衡量：统计超过 0.05ms 的样本占比，要求 < 0.1%。
	// 墙钟样本会混入 OS 调度毛刺；验收按 p99 判门槛，同时要求毛刺占比很小。
	sorted := append([]time.Duration(nil), ds...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	p99 := sorted[len(sorted)*99/100]
	if p99 > DecisionBudget {
		t.Fatalf("p99 判定 %v 超过预算 %v", p99, DecisionBudget)
	}
	over := 0
	for _, d := range sorted {
		if d > DecisionBudget {
			over++
		}
	}
	if frac := float64(over) / samples; frac > 1e-3 {
		t.Fatalf("超过 %v 的判定占 %.4f%%，超过 0.1%% 容限（over=%d）",
			DecisionBudget, frac*100, over)
	}
	t.Logf("平均 %v，p99 %v，超过预算 %d/%d（%.4f%%）",
		avg, p99, over, samples, float64(over)/samples*100)
}

// 并发：所有协程共享一个配额，观测到的请求数、回执数必须一致，
// 且授予+拒绝的分类计数与请求总数严格相等。
func TestQuotaConcurrentReceiptsConsistent(t *testing.T) {
	const workers = 32
	const perWorker = 20_000
	q, err := NewQuota(64 * KiB)
	if err != nil {
		t.Fatal(err)
	}

	var requests, receipts, granted, rejected atomic.Int64
	var wg sync.WaitGroup
	start := make(chan struct{})
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(seed int64) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(seed))
			<-start
			for i := 0; i < perWorker; i++ {
				n := 1 + rng.Intn(2048)
				r := q.Request(n)
				if r.Seq == 0 {
					t.Errorf("出现无回执的申请：n=%d", n)
					return
				}
				requests.Add(1)
				receipts.Add(1)
				if r.Granted() {
					granted.Add(1)
					q.Release(n)
				} else {
					rejected.Add(1)
				}
			}
		}(int64(w + 1))
	}
	close(start)
	wg.Wait()

	st := q.Stats()
	total := int64(workers * perWorker)
	if requests.Load() != total || receipts.Load() != total {
		t.Fatalf("观测数不对：requests=%d receipts=%d want=%d",
			requests.Load(), receipts.Load(), total)
	}
	if st.Requests != uint64(total) || st.Receipts != uint64(total) {
		t.Fatalf("记账数不流量：%+v", st)
	}
	if int64(st.Granted)+int64(st.OverLimit)+int64(st.Insufficient)+int64(st.Invalid) != total {
		t.Fatalf("分类计数之和应等于请求数：%+v", st)
	}
	if int64(st.Granted) != granted.Load() || int64(st.OverLimit+st.Insufficient) != rejected.Load() {
		t.Fatalf("分类计数与观测不一致：stats=%+v granted=%d rejected=%d",
			st, granted.Load(), rejected.Load())
	}
	if int64(st.BytesReleased) != int64(st.BytesGranted) {
		t.Fatalf("等额归还后字节应平衡：granted=%d released=%d",
			st.BytesGranted, st.BytesReleased)
	}
	if q.Used() != 0 {
		t.Fatalf("全部归还后已用应为 0：%d", q.Used())
	}
}

// 回执缓冲固定容量：大量请求后内存不增长，条数封顶到容量，
// 且仍保留最新的回执（序号连续）。
func TestQuotaReceiptRingBounded(t *testing.T) {
	const cap = 64
	q, err := NewQuotaWithReceipts(64*KiB, cap)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 100_000; i++ {
		q.Request(1)
		q.Release(1)
	}
	if got := q.ReceiptsRecorded(); got != cap {
		t.Fatalf("回执环应封顶到容量：%d", got)
	}
	last := q.LastReceipts()
	if len(last) != cap {
		t.Fatalf("应返回 %d 条回执：%d", cap, len(last))
	}
	if last[len(last)-1].Seq != 100_000 {
		t.Fatalf("最后一条回执应为最新请求：%d", last[len(last)-1].Seq)
	}
	for i := 1; i < len(last); i++ {
		if last[i].Seq != last[i-1].Seq+1 {
			t.Fatalf("回执序号应连续：%d -> %d", last[i-1].Seq, last[i].Seq)
		}
	}
}

// 内存：固定上界 16MiB。以默认配置与最大并发回执容量建对象，
// 堆增量必须远低于 16MiB，并且请求 100 万次后不再增长。
func TestQuotaMemoryBounded(t *testing.T) {
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)

	const objects = 16
	qs := make([]*Quota, objects)
	for i := range qs {
		q, err := NewQuotaWithReceipts(64*KiB, DefaultReceiptCapacity)
		if err != nil {
			t.Fatal(err)
		}
		qs[i] = q
	}
	for i := 0; i < 1_000_000; i++ {
		q := qs[i%objects]
		r := q.Request(1 + i%1024)
		if r.Granted() {
			q.Release(r.Requested)
		}
	}

	runtime.GC()
	runtime.ReadMemStats(&after)
	growth := int64(after.HeapAlloc) - int64(before.HeapAlloc)
	if growth < 0 {
		growth = 0
	}
	if growth > MemoryBudgetBytes {
		t.Fatalf("堆增量 %d 字节超过 16MiB 上限", growth)
	}
	// 单对象固定成本：结构体 + 回执环，可静态算清。
	perObject := int64(unsafe.Sizeof(Quota{})) + int64(DefaultReceiptCapacity)*int64(unsafe.Sizeof(Receipt{}))
	if perObject > MemoryBudgetBytes {
		t.Fatalf("单对象固定成本 %d 超过上界", perObject)
	}
	t.Logf("对象固定成本 %d 字节，堆增量 %d 字节", perObject, growth)

	if _, err := NewQuotaWithReceipts(4<<20, MemoryBudgetBytes); err == nil {
		t.Fatal("超大回执容量应被拒绝（否则无法保证 16MiB 上界）")
	}
}

// Update 收紧上限：已授予的配额不被追回，可用量按 0 处理，
// 之后所有申请都带回执地拒绝。
func TestQuotaUpdateBelowUsed(t *testing.T) {
	q, err := NewQuota(64 * KiB)
	if err != nil {
		t.Fatal(err)
	}
	if r := q.Request(48 * KiB); !r.Granted() {
		t.Fatalf("应先授予：%+v", r)
	}
	if err := q.Update(32 * KiB); err != nil {
		t.Fatal(err)
	}
	if q.Available() != 0 || q.Used() != 48*KiB {
		t.Fatalf("收紧后可用应为 0、已用不追回：used=%d avail=%d", q.Used(), q.Available())
	}
	r := q.Request(1)
	if r.Status != StatusInsufficient || r.Err() == nil || r.Seq == 0 {
		t.Fatalf("收紧后申请应带回执地拒绝：%+v", r)
	}
	if n := q.Release(32 * KiB); n != 32*KiB {
		t.Fatalf("应全额归还 32 KiB：%d", n)
	}
	if r := q.Request(16 * KiB); !r.Granted() {
		t.Fatalf("释放后应正好可授予：%+v", r)
	}
	if err := q.Update(0); err == nil {
		t.Fatal("非法上限应报错")
	}
}

// 旧 Window 骨架语义保持不变，新增 Quota 与它并存。
func TestWindowCompat(t *testing.T) {
	w := &Window{Limit: 10}
	if err := w.Acquire(10); err != nil {
		t.Fatalf("等于上限应成功：%v", err)
	}
	if err := w.Acquire(1); err == nil {
		t.Fatal("超限应报错")
	}
}

func TestQuotaConstructorsRejectBadArgs(t *testing.T) {
	for _, tc := range []struct{ limit, receipts int }{
		{0, 1}, {-1, 1}, {1, 0}, {1, -1},
	} {
		if _, err := NewQuotaWithReceipts(tc.limit, tc.receipts); err == nil {
			t.Fatalf("非法参数应报错：%+v", tc)
		}
	}
	if _, err := NewQuota(0); err == nil {
		t.Fatal("零上限应报错")
	}
}

func BenchmarkQuotaRequest(b *testing.B) {
	q, _ := NewQuota(64 * KiB)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		r := q.Request(1)
		if r.Granted() {
			q.Release(1)
		}
	}
}

func BenchmarkQuotaRequestParallel(b *testing.B) {
	q, _ := NewQuota(64 * KiB)
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			r := q.Request(1)
			if r.Granted() {
				q.Release(1)
			}
		}
	})
}

// Exchange 重放：旧实现越界接受 + 1200 次无回执丢弃；
// 新实现超限即拒，随后 1200 次全部授予，全程无静默丢弃。
func TestExchangeReplay(t *testing.T) {
	const retries = 1200
	bad := ReplayNaive(64*KiB, 96*KiB, retries, 1)
	if !bad.Oversubscribed() {
		t.Fatalf("旧实现应判定为越界：%+v", bad)
	}
	if bad.Accepted != 1 || bad.Rejected != retries || bad.SilentDrops != retries {
		t.Fatalf("旧实现应接受 1 次、静默丢弃 %d 次：%+v", retries, bad)
	}
	if bad.PeakUsed != 96*KiB || bad.Receipts != 0 {
		t.Fatalf("旧实现峰值应到 96 KiB 且无回执：%+v", bad)
	}
	if bad.OverLimitAccepted != 1 {
		t.Fatalf("旧实现应越界接受 1 次：%+v", bad)
	}

	good := ReplayFixed(64*KiB, 96*KiB, retries, 1)
	if good.Oversubscribed() || good.OverLimitAccepted != 0 {
		t.Fatalf("新实现不应越界：%+v", good)
	}
	if good.Accepted != retries || good.Rejected != 1 {
		t.Fatalf("新实现应拒绝超限 1 次、授予重试 %d 次：%+v", retries, good)
	}
	if good.Receipts != retries+1 || good.SilentDrops != 0 {
		t.Fatalf("新实现应每次都有回执：%+v", good)
	}
	if good.PeakUsed > 64*KiB {
		t.Fatalf("新实现已用量不应越界：%+v", good)
	}
	if !good.Balanced() {
		t.Fatalf("新实现序列应回到零已用且记账自洽：%+v", good)
	}
}

// 回执环在分片后仍保留全局最近的 capacity 条，序号无缝。
func TestQuotaReceiptRingAcrossShards(t *testing.T) {
	q, err := NewQuotaWithReceipts(64*KiB, 32)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 10_000; i++ {
		q.Request(1)
		q.Release(1)
	}
	got := q.LastReceipts()
	if len(got) != 32 {
		t.Fatalf("应保留 32 条回执：%d", len(got))
	}
	if got[len(got)-1].Seq != 10_000 {
		t.Fatalf("最后一条应是最近一次申请：%d", got[len(got)-1].Seq)
	}
	for i := 1; i < len(got); i++ {
		if got[i].Seq != got[i-1].Seq+1 {
			t.Fatalf("回执序号应连续：%d -> %d", got[i-1].Seq, got[i].Seq)
		}
	}
	// 小容量也应能工作，且分片数随容量收敛而不是硬要 16 片。
	small, err := NewQuotaWithReceipts(1, 3)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 100; i++ {
		small.Request(1)
		small.Release(1)
	}
	if small.ReceiptsRecorded() != 3 || small.ReceiptCapacity() != 3 {
		t.Fatalf("小容量回执环不对：%d/%d", small.ReceiptsRecorded(), small.ReceiptCapacity())
	}
}

// 归还路径：超额归还被钳制到 0，不产生负已用，也不产生申请回执。
func TestQuotaReleaseClamp(t *testing.T) {
	q, err := NewQuota(64 * KiB)
	if err != nil {
		t.Fatal(err)
	}
	q.Request(10 * KiB)
	if n := q.Release(20 * KiB); n != 10*KiB {
		t.Fatalf("应只归还已用的 10 KiB：%d", n)
	}
	if q.Used() != 0 {
		t.Fatalf("归还后已用应为 0：%d", q.Used())
	}
	if n := q.Release(1); n != 0 {
		t.Fatalf("空配额归还应为 0：%d", n)
	}
	st := q.Stats()
	if q.Release(0) != 0 || q.Release(-5) != 0 {
		t.Fatal("非正归还应为 0")
	}
	if st.Requests != 1 || st.Receipts != 1 {
		t.Fatalf("归还不应产生申请回执：%+v", st)
	}
	if st.OverReleases != 1 {
		t.Fatalf("超额归还应记 1 次：%+v", st)
	}
}

// 上限调整与并发申请并行：任何时刻授予总量都不超过“观测到的上限”，
// 且 Requests 恒等于 Receipts。
func TestQuotaConcurrentUpdateAndRequest(t *testing.T) {
	q, err := NewQuota(64 * KiB)
	if err != nil {
		t.Fatal(err)
	}
	var workersWG sync.WaitGroup
	stop := make(chan struct{})
	var updaterWG sync.WaitGroup
	updaterWG.Add(1)
	go func() {
		defer updaterWG.Done()
		i := 0
		for {
			select {
			case <-stop:
				return
			default:
			}
			if i%2 == 0 {
				_ = q.Update(64 * KiB)
			} else {
				_ = q.Update(32 * KiB)
			}
			i++
		}
	}()
	const workers = 16
	for w := 0; w < workers; w++ {
		workersWG.Add(1)
		go func(w int) {
			defer workersWG.Done()
			for i := 0; i < 20_000; i++ {
				n := 1 + (i*31+w)%4096
				r := q.Request(n)
				if r.Seq == 0 {
					t.Errorf("出现无回执申请")
					return
				}
				if r.Granted() {
					q.Release(n)
				}
				if r.Used > 64*KiB {
					t.Errorf("已用量越过上限：%d", r.Used)
					return
				}
			}
		}(w)
	}
	workersWG.Wait()
	close(stop)
	updaterWG.Wait()
	st := q.Stats()
	if st.Requests != st.Receipts {
		t.Fatalf("请求数与回执数应一致：%+v", st)
	}
	if st.Granted+st.OverLimit+st.Insufficient+st.Invalid != st.Requests {
		t.Fatalf("分类计数应覆盖全部请求：%+v", st)
	}
}

// 边界不退化：200k 轮“申请量正好等于配额”反复授予/归还，
// 后半程判定耗时不比前半程明显变差，已用量不漂移；
// 上限 + 1 始终被拒且带回执，上限 - 1 始终可授予。
func TestQuotaExactLimitLongRun(t *testing.T) {
	const cycles = 200_000
	q, err := NewQuota(64 * KiB)
	if err != nil {
		t.Fatal(err)
	}
	ds := make([]time.Duration, cycles)
	for i := 0; i < cycles; i++ {
		start := time.Now()
		r := q.Request(64 * KiB)
		ds[i] = time.Since(start)
		if !r.Granted() || r.Used != 64*KiB || r.Available != 0 {
			t.Fatalf("第 %d 轮等于上限的申请应被授予：%+v", i, r)
		}
		if o := q.Request(64*KiB + 1); o.Granted() || o.Seq == 0 {
			t.Fatalf("第 %d 轮上限+1 应带回执拒绝：%+v", i, o)
		}
		q.Release(64 * KiB)

		if i%1000 == 0 {
			if s := q.Request(64*KiB - 1); !s.Granted() {
				t.Fatalf("第 %d 轮上限-1 应被授予：%+v", i, s)
			}
			q.Release(64*KiB - 1)
		}
	}
	mean := func(xs []time.Duration) time.Duration {
		var total time.Duration
		for _, d := range xs {
			total += d
		}
		return total / time.Duration(len(xs))
	}
	first, second := mean(ds[:cycles/2]), mean(ds[cycles/2:])
	if second > first*2 && second > DecisionBudget {
		t.Fatalf("后半程判定退化：前半 %v → 后半 %v", first, second)
	}
	if q.Used() != 0 || q.Available() != 64*KiB {
		t.Fatalf("长期循环后配额应回满：used=%d avail=%d", q.Used(), q.Available())
	}
	st := q.Stats()
	if st.Requests != st.Receipts || st.Granted+st.OverLimit+st.Insufficient+st.Invalid != st.Requests {
		t.Fatalf("长期循环后记账不再自洽：%+v", st)
	}
	t.Logf("前半均值 %v，后半均值 %v，请求=%d", first, second, st.Requests)
}

// 上限为 1 的退化情形：余额边界仍然精确，不出现整数下溢导致的误授予。
func TestQuotaTinyLimit(t *testing.T) {
	q, err := NewQuota(1)
	if err != nil {
		t.Fatal(err)
	}
	if r := q.Request(1); !r.Granted() || r.Available != 0 {
		t.Fatalf("1 字节上限应恰好授予 1 字节：%+v", r)
	}
	if r := q.Request(1); r.Status != StatusInsufficient {
		t.Fatalf("余额为 0 时应余额不足：%+v", r)
	}
	if r := q.Request(2); r.Status != StatusOverLimit {
		t.Fatalf("2 字节超过 1 字节上限应判超限：%+v", r)
	}
}
