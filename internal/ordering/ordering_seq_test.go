package ordering

import (
	"math"
	"math/rand"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"gonet/internal/model"
)

// raceEnabled 由 -race 构建设置，用于跳过对时序敏感的用例。
var raceEnabled bool

// deliverRecorder 收集交付流并校验分区内严格递增。
type deliverRecorder struct {
	mu    sync.Mutex
	last  map[int]int64
	order []int64
	viol  int
	seqs  map[int][]int64
}

func newRecorder() *deliverRecorder {
	return &deliverRecorder{last: map[int]int64{}, seqs: map[int][]int64{}}
}

func (d *deliverRecorder) record(e Event) {
	d.mu.Lock()
	defer d.mu.Unlock()
	seq := int64(e.Seq)
	if prev, ok := d.last[e.Partition]; ok && seq <= prev {
		d.viol++
	}
	d.last[e.Partition] = seq
	d.order = append(d.order, seq)
	d.seqs[e.Partition] = append(d.seqs[e.Partition], seq)
}

// TestIncidentOutOfOrderReplay 复现题面事故：单分区 1200 次乱序到达，
// 检测器必须统计出 1200 次；Sequencer 交付流必须严格有序、0 次乱序、不丢不重。
func TestIncidentOutOfOrderReplay(t *testing.T) {
	const n = 2000
	// 构造恰好 1200 次相邻乱序到达：300 组、每组 5 条按降序到达
	// （每组 4 次相邻降序），组与组之间升序，尾部 [1501..2000] 递增。
	arrivals := make([]Event, 0, n)
	for g := 0; g < 300; g++ {
		for k := 4; k >= 0; k-- {
			arrivals = append(arrivals, Event{Seq: g*5 + k + 1, Partition: 0})
		}
	}
	for seq := 1501; seq <= n; seq++ {
		arrivals = append(arrivals, Event{Seq: seq, Partition: 0})
	}
	if got := OutOfOrder(arrivals); got != 1200 {
		t.Fatalf("检测器应统计 1200 次乱序，实际 %d", got)
	}

	sq, err := NewSequencer(Config{})
	if err != nil {
		t.Fatal(err)
	}
	rec := newRecorder()
	for _, e := range arrivals {
		evs, err := sq.Push(e)
		if err != nil && err != ErrStale {
			t.Fatalf("Push(%d): %v", e.Seq, err)
		}
		for _, d := range evs {
			rec.record(d)
		}
	}
	if rec.viol != 0 {
		t.Fatalf("交付流出现 %d 次乱序", rec.viol)
	}
	if len(rec.order) != n {
		t.Fatalf("应交付 %d 条，实际 %d", n, len(rec.order))
	}
	for i, seq := range rec.order {
		if seq != int64(i+1) {
			t.Fatalf("第 %d 条交付序号为 %d", i, seq)
		}
	}
	st := sq.Stats()
	if st.Delivered != n || st.Buffered != 0 || st.Rejected != 0 || st.Stale != 0 {
		t.Fatalf("计数不对：%+v", st)
	}
	// 乱序到达（以“大于期望序号”方式到达）的条数：前 1496 条里只有每组
	// 首条（5g+5）是紧接上一组末条 5g 的连续序号，其余都在缺口后滞留。
	if st.OutOfOrderArrivals != 300*4 {
		t.Fatalf("早到缓冲计数应为 1200：%d", st.OutOfOrderArrivals)
	}
	if st.Pushes != st.Delivered+st.Buffered+st.Stale+st.Rejected {
		t.Fatalf("计数不守恒：%+v", st)
	}
}

// TestGapBlocksThenFlushesInOrder 缺口存在时后续事件必须滞留，
// 缺口补齐后在同一次 Push 内一次性按序释放，不需要定时器或轮询。
func TestGapBlocksThenFlushesInOrder(t *testing.T) {
	sq, _ := NewSequencer(Config{})
	rec := newRecorder()
	push := func(seq int) {
		evs, err := sq.Push(Event{Seq: seq, Partition: 7})
		if err != nil && err != ErrStale {
			t.Fatalf("Push(%d): %v", seq, err)
		}
		for _, e := range evs {
			rec.record(e)
		}
	}
	push(1)
	for seq := 3; seq <= 50; seq++ {
		push(seq)
		if got := sq.Pending(7); got != seq-2 {
			t.Fatalf("缺口 2 未补齐前应滞留 %d 条，实际 %d", seq-2, got)
		}
		if len(rec.order) != 1 {
			t.Fatalf("缺口未补齐不应交付新事件：%v", rec.order)
		}
	}
	evs, err := sq.Push(Event{Seq: 2, Partition: 7})
	if err != nil {
		t.Fatal(err)
	}
	if len(evs) != 49 {
		t.Fatalf("补齐缺口应一次释放 49 条，实际 %d", len(evs))
	}
	if evs[0].Seq != 2 || evs[len(evs)-1].Seq != 50 {
		t.Fatalf("释放批次边界不对：%v", evs)
	}
	if sq.Pending(7) != 0 {
		t.Fatalf("补齐后缓冲应为空：%d", sq.Pending(7))
	}
	if next, ok := sq.Next(7); !ok || next != 51 {
		t.Fatalf("下一个期望序号应为 51：%d %v", next, ok)
	}
}

// TestStaleAndDuplicate 过期序号与缓冲内重复序号被忽略且不改变状态。
func TestStaleAndDuplicate(t *testing.T) {
	sq, _ := NewSequencer(Config{})
	if _, err := sq.Push(Event{Seq: 1, Partition: 0}); err != nil {
		t.Fatal(err)
	}
	if _, err := sq.Push(Event{Seq: 1, Partition: 0}); err != ErrStale {
		t.Fatalf("重复序号应 ErrStale：%v", err)
	}
	if _, err := sq.Push(Event{Seq: 3, Partition: 0}); err != nil {
		t.Fatal(err)
	}
	if _, err := sq.Push(Event{Seq: 3, Partition: 0}); err != ErrStale {
		t.Fatalf("缓冲内重复应 ErrStale：%v", err)
	}
	if _, err := sq.Push(Event{Seq: 2, Partition: 0}); err != nil {
		t.Fatal(err)
	}
	if got := sq.Pending(0); got != 0 {
		t.Fatalf("缓冲应清空：%d", got)
	}
	st := sq.Stats()
	if st.Stale != 2 || st.Delivered != 3 || st.OutOfOrderArrivals != 1 || st.Rejected != 0 {
		t.Fatalf("计数不对：%+v", st)
	}
}

// TestBoundedBufferAndBackpressure 分区缓冲有硬上限：超限返回 ErrFull
// 且不丢已接受事件；缺口补齐、缓冲释放后同一条事件可被重新接受。
func TestBoundedBufferAndBackpressure(t *testing.T) {
	const limit = 8
	sq, err := NewSequencer(Config{MaxPendingPerPartition: limit})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sq.Push(Event{Seq: 1, Partition: 0}); err != nil {
		t.Fatal(err)
	}
	for seq := 3; seq <= 3+limit-1; seq++ {
		if _, err := sq.Push(Event{Seq: seq, Partition: 0}); err != nil {
			t.Fatalf("上限内应接受 seq=%d: %v", seq, err)
		}
	}
	over := Event{Seq: 20, Partition: 0}
	if _, err := sq.Push(over); err != model.ErrFull {
		t.Fatalf("超限应 ErrFull：%v", err)
	}
	if sq.Pending(0) != limit {
		t.Fatalf("超限拒绝不应改变缓冲：%d", sq.Pending(0))
	}
	// 补齐缺口，缓冲全部释放。
	if _, err := sq.Push(Event{Seq: 2, Partition: 0}); err != nil {
		t.Fatal(err)
	}
	if sq.Pending(0) != 0 {
		t.Fatalf("释放后缓冲应为空：%d", sq.Pending(0))
	}
	if _, err := sq.Push(over); err != nil {
		t.Fatalf("释放后同一事件应被重新接受：%v", err)
	}
	st := sq.Stats()
	if st.Rejected != 1 {
		t.Fatalf("拒绝计数应为 1：%+v", st)
	}
}

// TestGlobalByteBudget sequencer 自有缓冲不越过 64MiB，也接受更小预算。
func TestGlobalByteBudget(t *testing.T) {
	if _, err := NewSequencer(Config{MaxBufferBytes: MaxBufferBytes + 1}); err != model.ErrBadOption {
		t.Fatalf("超过 64MiB 应 ErrBadOption：%v", err)
	}
	sq, err := NewSequencer(Config{MaxBufferBytes: partitionCost + 16*eventBufferCost, MaxPendingPerPartition: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sq.Push(Event{Seq: 1, Partition: 0}); err != nil {
		t.Fatal(err)
	}
	accepted := 0
	for seq := 3; seq < 1000; seq++ {
		_, err := sq.Push(Event{Seq: seq, Partition: 0})
		if err == model.ErrFull {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		accepted++
	}
	if accepted == 0 {
		t.Fatal("预算内应接受若干事件")
	}
	if got := sq.BufferedBytes(); got > partitionCost+16*eventBufferCost {
		t.Fatalf("缓冲越过字节预算：%d", got)
	}
	// 分区元数据也计入预算：新分区的创建同样受限。
	if _, err := sq.Push(Event{Seq: 1, Partition: 4096}); err != model.ErrFull {
		t.Fatalf("预算耗尽时新分区应 ErrFull：%v", err)
	}
}

// TestPartitionMetadataBudget StartAt 预占的分区元数据预算必须在建分区时复用，
// 不能重复记账，否则预算被无声放大。
func TestPartitionMetadataBudget(t *testing.T) {
	sq, err := NewSequencer(Config{MaxBufferBytes: partitionCost})
	if err != nil {
		t.Fatal(err)
	}
	if err := sq.StartAt(0, 0); err != nil {
		t.Fatalf("首个 StartAt 应成功：%v", err)
	}
	if _, err := sq.Push(Event{Seq: 0, Partition: 0}); err != nil {
		t.Fatalf("预占后的分区应可创建：%v", err)
	}
	if got := sq.BufferedBytes(); got != partitionCost {
		t.Fatalf("元数据应只计一次：%d != %d", got, partitionCost)
	}
}

// TestMaxPartitions 分区表有界，不能靠新分区号无限增长内存。
func TestMaxPartitions(t *testing.T) {
	sq, err := NewSequencer(Config{MaxPartitions: 2})
	if err != nil {
		t.Fatal(err)
	}
	for p := 0; p < 2; p++ {
		if _, err := sq.Push(Event{Seq: 1, Partition: p}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := sq.Push(Event{Seq: 1, Partition: 2}); err != model.ErrFull {
		t.Fatalf("超过分区上限应 ErrFull：%v", err)
	}
	if _, err := sq.Push(Event{Seq: 2, Partition: 1}); err != nil {
		t.Fatalf("已有分区不受上限影响：%v", err)
	}
}

// TestStartAtAndValidation StartAt 指定非默认起始序号，非法参数与重复初始化的错误。
func TestStartAtAndValidation(t *testing.T) {
	sq, _ := NewSequencer(Config{})
	if _, err := sq.Push(Event{Seq: 0, Partition: 0}); err != ErrStale {
		t.Fatalf("默认从 1 起，seq=0 应 ErrStale：%v", err)
	}
	if err := sq.StartAt(0, 0); err != model.ErrConflict {
		t.Fatalf("分区已创建后 StartAt 应 ErrConflict：%v", err)
	}
	if err := sq.StartAt(5, 100); err != nil {
		t.Fatal(err)
	}
	evs, err := sq.Push(Event{Seq: 100, Partition: 5})
	if err != nil || len(evs) != 1 {
		t.Fatalf("StartAt 后的首个序号应交付：%v %v", evs, err)
	}
	if next, ok := sq.Next(5); !ok || next != 101 {
		t.Fatalf("Next 应为 101：%d %v", next, ok)
	}
	if next, ok := sq.Next(99); ok || next != DefaultStartSeq {
		t.Fatalf("未出现分区应返回默认起始且 ok=false：%d %v", next, ok)
	}
	if _, err := sq.Push(Event{Seq: -1, Partition: 1}); err != model.ErrBadOption {
		t.Fatalf("负序号应 ErrBadOption：%v", err)
	}
	if _, err := sq.Push(Event{Seq: 1, Partition: -1}); err != model.ErrBadOption {
		t.Fatalf("负分区应 ErrBadOption：%v", err)
	}
	if _, err := NewSequencer(Config{MaxBufferBytes: -1}); err != model.ErrBadOption {
		t.Fatalf("负预算应 ErrBadOption：%v", err)
	}
	if err := sq.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := sq.Push(Event{Seq: 102, Partition: 5}); err != model.ErrClosed {
		t.Fatalf("关闭后应 ErrClosed：%v", err)
	}
}

// TestSeqBoundaryLongRun 序号跨 int32 边界、逼近 int64 上界长期运行不退化：
// 不回绕、不重复、不溢出，耗尽后拒绝而不是从头再来。
func TestSeqBoundaryLongRun(t *testing.T) {
	sq, _ := NewSequencer(Config{})
	rec := newRecorder()
	// 从 int32 边界前一段开始，连续推进越过边界。
	start := int64(1) << 31
	start -= 1000
	if err := sq.StartAt(0, int(start)); err != nil {
		t.Fatal(err)
	}
	for i := int64(0); i < 20000; i++ {
		seq := start + i
		evs, err := sq.Push(Event{Seq: int(seq), Partition: 0})
		if err != nil {
			t.Fatalf("seq=%d: %v", seq, err)
		}
		for _, e := range evs {
			rec.record(e)
		}
	}
	if rec.viol != 0 || len(rec.order) != 20000 {
		t.Fatalf("跨 int32 边界交付异常：viol=%d n=%d", rec.viol, len(rec.order))
	}
	if rec.order[len(rec.order)-1] != start+19999 {
		t.Fatalf("末条序号不对：%d", rec.order[len(rec.order)-1])
	}

	// int64 上界附近：可交付到 MaxInt64，耗尽后拒绝全部输入。
	sq2, _ := NewSequencer(Config{})
	const tail = 5
	// 用 StartAt 的 int 参数表示上界附近，避免 int64→int 溢出。
	if err := sq2.StartAt(3, int(math.MaxInt64-tail+1)); err != nil {
		t.Fatal(err)
	}
	delivered := 0
	for seq := int64(math.MaxInt64 - tail + 1); ; seq++ {
		evs, err := sq2.Push(Event{Seq: int(seq), Partition: 3})
		if err != nil {
			t.Fatalf("上界内 seq=%d: %v", seq, err)
		}
		delivered += len(evs)
		if seq == math.MaxInt64 {
			break
		}
	}
	if delivered != tail {
		t.Fatalf("应交付 %d 条，实际 %d", tail, delivered)
	}
	if next, ok := sq2.Next(3); ok {
		t.Fatalf("序号耗尽后 Next 应返回 ok=false，got %d", next)
	}
	if _, err := sq2.Push(Event{Seq: math.MaxInt64, Partition: 3}); err != ErrStale {
		t.Fatalf("耗尽后应 ErrStale（不回绕）：%v", err)
	}
	st := sq2.Stats()
	if st.Delivered != tail || st.Buffered != 0 {
		t.Fatalf("上界计数不对：%+v", st)
	}
}

// TestConcurrentPartitionsCounts 跨分区并发：计数精确守恒，每分区交付流严格有序。
func TestConcurrentPartitionsCounts(t *testing.T) {
	const (
		partitions = 16
		perPart    = 4096
	)
	sq, err := NewSequencer(Config{MaxPendingPerPartition: perPart})
	if err != nil {
		t.Fatal(err)
	}
	rec := newRecorder()

	var wg sync.WaitGroup
	for p := 0; p < partitions; p++ {
		wg.Add(1)
		go func(p int) {
			defer wg.Done()
			// 每个分区由一个 goroutine 按打乱后的顺序投递，模拟乱序到达。
			order := rand.Perm(perPart)
			for _, k := range order {
				evs, err := sq.Push(Event{Seq: k + 1, Partition: p})
				if err != nil && err != ErrStale {
					t.Errorf("partition %d seq %d: %v", p, k+1, err)
					return
				}
				for _, e := range evs {
					rec.record(e)
				}
			}
		}(p)
	}
	wg.Wait()

	if rec.viol != 0 {
		t.Fatalf("并发交付出现 %d 次分区内乱序", rec.viol)
	}
	for p := 0; p < partitions; p++ {
		seqs := rec.seqs[p]
		if len(seqs) != perPart {
			t.Fatalf("分区 %d 应交付 %d 条，实际 %d", p, perPart, len(seqs))
		}
		for i, s := range seqs {
			if s != int64(i+1) {
				t.Fatalf("分区 %d 第 %d 条序号 %d", p, i, s)
			}
		}
	}
	st := sq.Stats()
	if st.Delivered != partitions*perPart || st.Buffered != 0 || st.Stale != 0 || st.Rejected != 0 {
		t.Fatalf("并发计数不守恒：%+v", st)
	}
	if st.Pushes != st.Delivered+st.Buffered+st.Stale+st.Rejected {
		t.Fatalf("Pushes 不守恒：%+v", st)
	}
}

// TestConcurrentSamePartitionPushAndDeliver 同分区多生产者 + 回调交付：
// 回调顺序必须严格递增，计数精确，不重不漏。
func TestConcurrentSamePartitionPushAndDeliver(t *testing.T) {
	const (
		producers = 8
		perProd   = 2048
	)
	sq, _ := NewSequencer(Config{MaxPendingPerPartition: producers * perProd})
	var last atomic.Int64
	var viol atomic.Int64
	var delivered atomic.Int64
	var wg sync.WaitGroup
	for w := 0; w < producers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(w) + 1))
			seqs := rng.Perm(producers * perProd)
			for _, k := range seqs {
				n, err := sq.PushAndDeliver(Event{Seq: k + 1, Partition: 2}, func(e Event) {
					cur := int64(e.Seq)
					if cur <= last.Load() {
						viol.Add(1)
					}
					last.Store(cur)
					delivered.Add(1)
				})
				if err != nil && err != ErrStale {
					t.Errorf("PushAndDeliver: %v", err)
					return
				}
				_ = n
			}
		}(w)
	}
	wg.Wait()
	if viol.Load() != 0 {
		t.Fatalf("回调交付出现 %d 次乱序", viol.Load())
	}
	if delivered.Load() != producers*perProd {
		t.Fatalf("应交付 %d 条，实际 %d", producers*perProd, delivered.Load())
	}
	st := sq.Stats()
	if st.Delivered != producers*perProd || st.Buffered != 0 {
		t.Fatalf("统计不对：%+v", st)
	}
}

// TestDeliveryLatency 乱序到达下的补齐延迟：常见批处理规模 p99 不超过 10ms，
// 且缺口补齐立即释放，不随已滞留条数增长。
func TestDeliveryLatency(t *testing.T) {
	if raceEnabled {
		t.Skip("race 模式下计时无意义")
	}
	const (
		perRound = 1000
		rounds   = 200
		worst    = 10 * time.Millisecond
	)
	sq, _ := NewSequencer(Config{MaxPendingPerPartition: 2 * perRound})
	ds := make([]time.Duration, 0, rounds)
	for r := 0; r < rounds; r++ {
		base := r*perRound + 1
		// 先投递除首条以外的全部事件，再补首条，测量一次补齐接管的耗时。
		for k := 1; k < perRound; k++ {
			if _, err := sq.Push(Event{Seq: base + k, Partition: 0}); err != nil {
				t.Fatalf("round %d seq %d: %v", r, base+k, err)
			}
		}
		t0 := time.Now()
		evs, err := sq.Push(Event{Seq: base, Partition: 0})
		if err != nil {
			t.Fatal(err)
		}
		ds = append(ds, time.Since(t0))
		if len(evs) != perRound {
			t.Fatalf("应一次释放 %d 条，实际 %d", perRound, len(evs))
		}
	}
	sortDurations(ds)
	p99 := ds[len(ds)*99/100]
	if p99 > worst {
		t.Fatalf("补齐 p99=%v 超过 %v", p99, worst)
	}
	t.Logf("补齐 p99=%v max=%v", p99, ds[len(ds)-1])
}

// TestMemoryBounded 大量滞留事件时 sequencer 自有内存受预算约束，
// 稳态堆增长有界，不随投递次数线性增长。
func TestMemoryBounded(t *testing.T) {
	const budget = int64(4 << 20)
	sq, err := NewSequencer(Config{MaxBufferBytes: budget, MaxPendingPerPartition: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	var m0, m1 runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&m0)

	// 制造持续滞留：每轮投递一段缺口的后续序号，然后补齐并清空。
	// 预算可能容纳不下整段，未接受的事件在补缺口后重试。
	var nextByPart [4]int
	for i := range nextByPart {
		nextByPart[i] = 1
	}
	for round := 0; round < 200; round++ {
		p := round % 4
		next := nextByPart[p]
		accepted := make([]int, 0, 512)
		for k := 1; k < 512; k++ {
			seq := next + k
			if _, err := sq.Push(Event{Seq: seq, Partition: p}); err != nil {
				if err == model.ErrFull {
					break
				}
				t.Fatalf("%v", err)
			}
			accepted = append(accepted, seq)
		}
		if _, err := sq.Push(Event{Seq: next, Partition: p}); err != nil {
			t.Fatalf("补缺口：%v", err)
		}
		for _, seq := range accepted {
			// 缺口已补齐，若该事件已被那次补齐连带交付，重放会得到 ErrStale。
			if _, err := sq.Push(Event{Seq: seq, Partition: p}); err != nil && err != ErrStale {
				t.Fatalf("补缺口后重试 seq=%d: %v", seq, err)
			}
		}
		nextByPart[p] = next + 512
		if got := sq.BufferedBytes(); got > budget {
			t.Fatalf("缓冲越过预算：%d > %d", got, budget)
		}
	}
	runtime.GC()
	runtime.ReadMemStats(&m1)
	growth := int64(m1.HeapAlloc) - int64(m0.HeapAlloc)
	if growth < 0 {
		growth = 0
	}
	if growth > 32<<20 {
		t.Fatalf("堆增长 %d 字节，内存不受控", growth)
	}
	if sq.BufferedBytes() > budget {
		t.Fatalf("预算被突破：%d", sq.BufferedBytes())
	}
}

// TestGapsLargeSeqNoDegradation Gaps 不随序号数值大小退化。
func TestGapsLargeSeqNoDegradation(t *testing.T) {
	evs := []Event{
		{Seq: 1, Partition: 0},
		{Seq: math.MaxInt32, Partition: 0},
		{Seq: math.MaxInt64, Partition: 0},
	}
	// [1, MaxInt] 内出现过 {1, MaxInt32, MaxInt64} 共 3 个不同序号。
	want := math.MaxInt64 - 3
	if got := Gaps(evs, 0); got != want {
		t.Fatalf("缺失数应为 %d，实际 %d", want, got)
	}
	start := time.Now()
	for i := 0; i < 2000; i++ {
		Gaps(evs, 0)
	}
	if d := time.Since(start); d > time.Second {
		t.Fatalf("Gaps 明显退化：%v", d)
	}
}

// TestOutOfOrderRepeatedSeqUnchanged 原语未被破坏：重复相同序号不算乱序。
func TestOutOfOrderRepeatedSeqUnchanged(t *testing.T) {
	// 口径为相邻到达的逆序对：5->5 不降、5->4 降 1 次、4->4 不降。
	evs := []Event{{Seq: 5, Partition: 0}, {Seq: 5, Partition: 0}, {Seq: 4, Partition: 0}, {Seq: 4, Partition: 0}}
	if got := OutOfOrder(evs); got != 1 {
		t.Fatalf("应统计 1 次乱序：%d", got)
	}
	if !PerPartitionOK([]Event{{Seq: 9, Partition: 0}, {Seq: 10, Partition: 0}, {Seq: 1, Partition: 1}}) {
		t.Fatal("严格递增应判为有序")
	}
}

// sortDurations 排序时长切片。
func sortDurations(ds []time.Duration) {
	for i := 1; i < len(ds); i++ {
		for j := i; j > 0 && ds[j] < ds[j-1]; j-- {
			ds[j], ds[j-1] = ds[j-1], ds[j]
		}
	}
}
