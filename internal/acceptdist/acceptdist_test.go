package acceptdist

import (
	"sync"
	"testing"
	"time"

	"gonet/internal/model"
)

// 验收口径 1：分摊极差不超过 1（事故现场是 10）。
func TestDispatch_SkewWithinOne(t *testing.T) {
	d, err := NewDispatcher(4)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 10; i++ {
		if _, err := d.Dispatch(i); err != nil {
			t.Fatal(err)
		}
	}
	queued := d.Queued()
	if got := d.Skew(); got > 1 {
		t.Fatalf("极差 %d 超过 1，分布 %v", got, queued)
	}
	want := []int{3, 3, 2, 2}
	for i := range want {
		if queued[i] != want[i] {
			t.Fatalf("期望 %v，实际 %v", want, queued)
		}
	}
}

// 验收口径 2：单连接处理 15ms 以内，且 p99 不能出现 300ms 级排队。
// 健康态（队列浅）p99 必须回到 2ms 基线。
func TestDispatch_LatencyBudget(t *testing.T) {
	d, _ := NewDispatcher(4)
	samples := make([]time.Duration, 0, 400)
	for i := 0; i < 400; i++ {
		w, err := d.Dispatch(i)
		if err != nil {
			t.Fatal(err)
		}
		lat := QueueLatency(d.Depth(w) - 1)
		if lat > LatencyBudget {
			t.Fatalf("连接 %d 时延 %v 超预算 %v", i, lat, LatencyBudget)
		}
		samples = append(samples, lat)
		if i%4 == 3 { // worker 同步消费，队列始终很浅
			for c := 0; c < 4; c++ {
				if _, err := d.Complete(c); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	if got := P99(samples); got > LatencyBudget {
		t.Fatalf("p99=%v 超预算 %v", got, LatencyBudget)
	}
	if got := P99(samples); got > 2*ServiceTime {
		t.Fatalf("p99=%v 未回到健康基线（<=%v）", got, 2*ServiceTime)
	}

	// 事故复现：粘连策略下 10 条全压 worker 0，第 10 条排队时延 22ms，
	// 队列继续堆积即可解释 p99 漂到 300ms。
	stickySamples := make([]time.Duration, 0, 10)
	for i := 0; i < 10; i++ {
		w := StickyPick(i, 4)
		stickySamples = append(stickySamples, ServiceTime*time.Duration(i+1))
		if w != 0 {
			t.Fatalf("粘连策略坍缩到 worker 0，实际落到 %d", w)
		}
	}
	if got := stickySamples[len(stickySamples)-1]; got <= LatencyBudget {
		t.Fatalf("粘连队列尾时延应超预算，实际 %v", got)
	}
}

// 验收口径 3：每线程处理量偏差低于 10%。
func TestDispatch_HandledDeviation(t *testing.T) {
	d, _ := NewDispatcher(4)
	const total = 400
	for i := 0; i < total; i++ {
		if _, err := d.Dispatch(i); err != nil {
			t.Fatal(err)
		}
	}
	// 全部消费完，Handled 每线程应恰好 100。
	for {
		n := 0
		for w := 0; w < 4; w++ {
			if _, err := d.Complete(w); err == nil {
				n++
			}
		}
		if n == 0 {
			break
		}
	}
	handled := d.Handled()
	if got := deviation(handled); got >= 0.10 {
		t.Fatalf("处理量偏差 %.2f%% 超 10%%，分布 %v", got*100, handled)
	}
}

// 验收口径 4：内存 32MB 以内——有界队列背压，而不是无界堆积。
func TestDispatch_MemoryBounded(t *testing.T) {
	d, _ := NewDispatcher(4)
	rejected := 0
	for i := 0; i < QueuePerWorker*4+100; i++ {
		if _, err := d.Dispatch(i); err == model.ErrFull {
			rejected++
		} else if err != nil {
			t.Fatal(err)
		}
	}
	if rejected != 100 {
		t.Fatalf("应背压拒绝 100 条，实际 %d", rejected)
	}
	if got := d.MemBytes(); got > MaxMemoryBytes {
		t.Fatalf("占用 %d 字节超红线 %d", got, MaxMemoryBytes)
	}
	queued := d.Queued()
	for w, n := range queued {
		if n != QueuePerWorker {
			t.Fatalf("worker %d 队列应为上限 %d，实际 %d", w, QueuePerWorker, n)
		}
	}
}

// 验收口径 5：并发接入观测到的分摊数一致（无丢失、无重复、无偏斜）。
func TestDispatch_Concurrent(t *testing.T) {
	d, _ := NewDispatcher(4)
	const goroutines, perG = 50, 20
	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for j := 0; j < perG; j++ {
				id := g*perG + j
				if _, err := d.Dispatch(id); err != nil {
					t.Errorf("dispatch %d: %v", id, err)
					return
				}
			}
		}(g)
	}
	wg.Wait()

	queued := d.Queued()
	sum := 0
	for _, n := range queued {
		sum += n
	}
	if sum != goroutines*perG {
		t.Fatalf("连接丢失：期望 %d，实际在途 %d", goroutines*perG, sum)
	}
	if got := d.Skew(); got > 1 {
		t.Fatalf("并发下极差 %d 超 1，分布 %v", got, queued)
	}

	// 全局唯一校验：全部消费后 ID 不重复。
	seen := make(map[int]struct{}, goroutines*perG)
	for {
		n := 0
		for w := 0; w < 4; w++ {
			id, err := d.Complete(w)
			if err == nil {
				n++
				if _, dup := seen[id]; dup {
					t.Fatalf("连接 %d 被重复派发", id)
				}
				seen[id] = struct{}{}
			}
		}
		if n == 0 {
			break
		}
	}
	if len(seen) != goroutines*perG {
		t.Fatalf("消费到 %d 条，期望 %d", len(seen), goroutines*perG)
	}
}

// 验收口径 6：线程数 1→4 边界不退化——扩容即重平衡，新连接优先填新 worker。
func TestDispatch_ScaleOneToFour(t *testing.T) {
	d, _ := NewDispatcher(1)
	for i := 0; i < 10; i++ {
		if _, err := d.Dispatch(i); err != nil {
			t.Fatal(err)
		}
	}
	if got := d.Queued(); got[0] != 10 {
		t.Fatalf("扩容前 10 条应全在 worker 0：%v", got)
	}
	if err := d.Scale(4); err != nil {
		t.Fatal(err)
	}
	if d.Workers() != 4 {
		t.Fatalf("worker 数应为 4")
	}
	if got := d.Skew(); got > 1 {
		t.Fatalf("扩容后极差 %d 超 1，分布 %v", got, d.Queued())
	}
	if sum := sumInts(d.Queued()); sum != 10 {
		t.Fatalf("重平衡丢连接：剩余 %d", sum)
	}
	// 扩容后来新连接，必须能分到新 worker，不再粘着 worker 0。
	for i := 10; i < 20; i++ {
		if _, err := d.Dispatch(i); err != nil {
			t.Fatal(err)
		}
	}
	if got := d.Skew(); got > 1 {
		t.Fatalf("扩容后新连接极差 %d 超 1，分布 %v", got, d.Queued())
	}

	// 缩容/重复扩容应报错。
	if err := d.Scale(2); err != model.ErrBadOption {
		t.Fatalf("缩容应报 ErrBadOption，实际 %v", err)
	}
}

// 参数与空队列边界。
func TestDispatch_EdgeCases(t *testing.T) {
	if _, err := NewDispatcher(0); err != model.ErrBadOption {
		t.Fatalf("零 worker 应报错，实际 %v", err)
	}
	d, _ := NewDispatcher(2)
	if _, err := d.Complete(0); err != model.ErrNotFound {
		t.Fatalf("空队列 Complete 应报 ErrNotFound，实际 %v", err)
	}
	if _, err := d.Complete(9); err != model.ErrNotFound {
		t.Fatalf("越界 worker 应报 ErrNotFound，实际 %v", err)
	}
	if got := P99(nil); got != 0 {
		t.Fatalf("空样本 p99 应为 0，实际 %v", got)
	}
}

// 保留原有静态规划函数的行为。
func TestPlan(t *testing.T) {
	p, err := Plan(10, 4)
	if err != nil {
		t.Fatal(err)
	}
	if len(p) != 4 || p[0] < p[3] || p[0]-p[3] > 1 {
		t.Fatalf("分配不均：%v", p)
	}
	if n := Balancing([]int{10, 0}); n != 5 {
		t.Fatalf("应搬 5 个：%d", n)
	}
	if _, err := Plan(1, 0); err == nil {
		t.Fatal("零 worker 应报错")
	}
}

func sumInts(c []int) int {
	n := 0
	for _, x := range c {
		n += x
	}
	return n
}
