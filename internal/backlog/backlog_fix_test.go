package backlog

import (
	"math/rand"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// TestRingWrapFIFO 验证环形缓冲回绕后仍按入队顺序弹出。
func TestRingWrapFIFO(t *testing.T) {
	q, err := New(4, false)
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []int{10, 20, 30, 40} {
		if !q.Push(id) {
			t.Fatalf("容量内 Push(%d) 应接受", id)
		}
	}
	// 弹出两个，腾出槽位后继续写入，强制下标回绕。
	if id, ok := q.Pop(); !ok || id != 10 {
		t.Fatalf("首个应为 10：%d %v", id, ok)
	}
	if id, ok := q.Pop(); !ok || id != 20 {
		t.Fatalf("第二个应为 20：%d %v", id, ok)
	}
	for _, id := range []int{50, 60} {
		if !q.Push(id) {
			t.Fatalf("回绕后 Push(%d) 应接受", id)
		}
	}
	want := []int{30, 40, 50, 60}
	for _, w := range want {
		id, ok := q.Pop()
		if !ok || id != w {
			t.Fatalf("FIFO 顺序错误：got %d ok=%v want %d", id, ok, w)
		}
	}
	if _, ok := q.Pop(); ok {
		t.Fatal("空队列 Pop 应返回 false")
	}
	st := q.Stats()
	if st.Pushes != 6 || st.Accepted != 6 || st.Popped != 6 || st.Length != 0 || st.Dropped != 0 {
		t.Fatalf("计数不一致：%+v", st)
	}
}

// TestRejectPolicyCounters 验证拒绝新连接策略下的全部计数口径。
func TestRejectPolicyCounters(t *testing.T) {
	q, _ := New(3, false)
	if !q.Push(1) || !q.Push(2) || !q.Push(3) {
		t.Fatal("前三个应接受")
	}
	if q.Push(4) || q.Push(5) {
		t.Fatal("满队列后应拒绝新握手")
	}
	if q.Rejected() != 2 {
		t.Fatalf("Rejected=%d want 2", q.Rejected())
	}
	st := q.Stats()
	if st.Capacity != 3 || st.Length != 3 || st.Pushes != 5 ||
		st.Accepted != 3 || st.Dropped != 2 || st.RejectedNew != 2 || st.EvictedOld != 0 {
		t.Fatalf("统计快照错误：%+v", st)
	}
	for i := 1; i <= 3; i++ {
		if id, ok := q.Pop(); !ok || id != i {
			t.Fatalf("应按序弹出 %d：%d %v", i, id, ok)
		}
	}
	st = q.Stats()
	if st.Popped != 3 || st.Length != 0 {
		t.Fatalf("弹出后计数错误：%+v", st)
	}
}

// TestDropOldestCounters 验证丢最旧策略：被挤出的连接单独计数，新连接仍算接受。
func TestDropOldestCounters(t *testing.T) {
	q, _ := New(2, true)
	q.Push(1)
	q.Push(2)
	if !q.Push(3) {
		t.Fatal("DropOldest 下 Push 应始终返回 true")
	}
	if !q.Push(4) {
		t.Fatal("DropOldest 下 Push 应始终返回 true")
	}
	// 队列逻辑顺序应为 [3,4]。
	if id, _ := q.Pop(); id != 3 {
		t.Fatalf("应留下较新的 3：%d", id)
	}
	if id, _ := q.Pop(); id != 4 {
		t.Fatalf("应留下 4：%d", id)
	}
	st := q.Stats()
	if st.Pushes != 4 || st.Accepted != 4 || st.Popped != 2 ||
		st.EvictedOld != 2 || st.RejectedNew != 0 || st.Dropped != 2 || st.Length != 0 {
		t.Fatalf("DropOldest 计数错误：%+v", st)
	}
	if q.Rejected() != 2 {
		t.Fatalf("兼容口径 Rejected 应为满边界事件数 2：%d", q.Rejected())
	}
}

// TestConcurrentPushCounts 是“并发建连时计数正确”的核心用例：
// 32 个 goroutine 共 16 万次 Push、无消费者，满队列后的拒绝数必须与快照完全一致。
func TestConcurrentPushCounts(t *testing.T) {
	q, err := New(DefaultCapacity, false)
	if err != nil {
		t.Fatal(err)
	}
	const workers = 32
	const perWorker = 5000
	const total = workers * perWorker

	var wg sync.WaitGroup
	var nextID atomic.Int64
	var observedAccepted, observedRejected atomic.Int64

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				id := int(nextID.Add(1))
				if id > total {
					return
				}
				if q.Push(id) {
					observedAccepted.Add(1)
				} else {
					observedRejected.Add(1)
				}
			}
		}()
	}
	wg.Wait()

	st := q.Stats()
	if st.Pushes != int64(total) {
		t.Fatalf("Pushes=%d want %d", st.Pushes, total)
	}
	if st.Accepted != DefaultCapacity {
		t.Fatalf("无消费者时 Accepted 应恰为容量 %d，got %d", DefaultCapacity, st.Accepted)
	}
	wantDropped := int64(total - DefaultCapacity)
	if st.RejectedNew != wantDropped || st.Dropped != wantDropped {
		t.Fatalf("丢弃计数错误：%+v want dropped=%d", st, wantDropped)
	}
	if q.Rejected() != int(wantDropped) {
		t.Fatalf("Rejected()=%d want %d", q.Rejected(), wantDropped)
	}
	if q.Len() != DefaultCapacity {
		t.Fatalf("Len=%d want %d", q.Len(), DefaultCapacity)
	}
	if observedAccepted.Load() != DefaultCapacity || observedRejected.Load() != wantDropped {
		t.Fatalf("调用方观测计数不一致：accepted=%d rejected=%d",
			observedAccepted.Load(), observedRejected.Load())
	}
}

// TestConcurrentMixedDrain 让多个生产者并发突发、单个消费者持续 accept 并排空，
// 两种策略下都校验计数恒等式与调用方观测值。
func TestConcurrentMixedDrain(t *testing.T) {
	cases := []struct {
		name     string
		dropOld  bool
		capacity int
	}{
		{name: "reject-new", dropOld: false, capacity: 64},
		{name: "drop-oldest", dropOld: true, capacity: 64},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			q, _ := New(tc.capacity, tc.dropOld)
			const producers = 16
			const perProducer = 2000
			const total = producers * perProducer

			var producersDone atomic.Bool
			var served atomic.Int64
			consumerExited := make(chan struct{})
			go func() {
				defer close(consumerExited)
				for {
					if _, ok := q.Pop(); ok {
						served.Add(1)
						continue
					}
					if producersDone.Load() {
						return
					}
					runtime.Gosched()
				}
			}()

			var wg sync.WaitGroup
			var nextID atomic.Int64
			var observedRejected atomic.Int64
			for p := 0; p < producers; p++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for {
						id := int(nextID.Add(1))
						if id > total {
							return
						}
						if !q.Push(id) {
							observedRejected.Add(1)
						}
					}
				}()
			}
			wg.Wait()
			producersDone.Store(true)
			<-consumerExited

			st := q.Stats()
			if st.Pushes != int64(total) {
				t.Fatalf("Pushes=%d want %d", st.Pushes, total)
			}
			if st.Length != 0 {
				t.Fatalf("排空后 Length=%d，应为 0", st.Length)
			}
			if served.Load() != st.Popped {
				t.Fatalf("消费者弹出数 %d 与 Stats.Popped %d 不一致", served.Load(), st.Popped)
			}
			if q.Rejected() != int(st.Dropped) {
				t.Fatalf("Rejected()=%d 与 Stats.Dropped=%d 不一致", q.Rejected(), st.Dropped)
			}

			if tc.dropOld {
				if st.Accepted != int64(total) || st.RejectedNew != 0 {
					t.Fatalf("DropOldest 下每次 Push 都应接受：%+v", st)
				}
				if st.Dropped != st.EvictedOld || observedRejected.Load() != 0 {
					t.Fatalf("DropOldest 丢弃口径错误：%+v observedRej=%d", st, observedRejected.Load())
				}
				if st.Popped+st.EvictedOld != st.Accepted {
					t.Fatalf("记账恒等式失败：Popped+Evicted=%d Accepted=%d", st.Popped+st.EvictedOld, st.Accepted)
				}
			} else {
				if observedRejected.Load() != st.RejectedNew {
					t.Fatalf("调用方观测拒绝 %d 与统计 %d 不一致", observedRejected.Load(), st.RejectedNew)
				}
				if st.Dropped != st.RejectedNew {
					t.Fatalf("RejectNew 下 Dropped 应等于 RejectedNew：%+v", st)
				}
				if st.Accepted+st.RejectedNew != st.Pushes {
					t.Fatalf("记账恒等式失败：Accepted+Rejected=%d Pushes=%d", st.Accepted+st.RejectedNew, st.Pushes)
				}
				if st.Popped != st.Accepted {
					t.Fatalf("完全排空后 Popped 应等于 Accepted：%d vs %d", st.Popped, st.Accepted)
				}
			}
		})
	}
}

// TestFullBoundaryCycles 以真实上限 128 在“填满—满边界溢出—排空”上循环数千轮，
// 校验 FIFO、计数累计以及环形底层数组永不扩容（内存有界）。
func TestFullBoundaryCycles(t *testing.T) {
	const cycles = 2000
	const overflowPerCycle = 8

	q, _ := New(DefaultCapacity, true)
	nextID := 0
	for c := 0; c < cycles; c++ {
		for i := 0; i < DefaultCapacity; i++ {
			nextID++
			if !q.Push(nextID) {
				t.Fatalf("cycle %d 填满阶段 Push 被拒", c)
			}
		}
		for i := 0; i < overflowPerCycle; i++ {
			nextID++
			if !q.Push(nextID) {
				t.Fatalf("cycle %d DropOldest 溢出 Push 不应返回 false", c)
			}
		}
		// 挤掉最旧的 overflowPerCycle 个后，队列里应是最近的 DefaultCapacity 个 ID。
		wantFirst := nextID - DefaultCapacity + 1
		for i := 0; i < DefaultCapacity; i++ {
			id, ok := q.Pop()
			if !ok || id != wantFirst+i {
				t.Fatalf("cycle %d 位置 %d：got id=%d ok=%v want %d", c, i, id, ok, wantFirst+i)
			}
		}
		if q.Len() != 0 {
			t.Fatalf("cycle %d 排空后 Len=%d", c, q.Len())
		}
	}

	st := q.Stats()
	wantPushes := int64(cycles * (DefaultCapacity + overflowPerCycle))
	wantEvicted := int64(cycles * overflowPerCycle)
	wantPopped := int64(cycles * DefaultCapacity)
	if st.Pushes != wantPushes || st.EvictedOld != wantEvicted || st.Popped != wantPopped ||
		st.Dropped != wantEvicted || st.Accepted != wantPushes {
		t.Fatalf("长期边界循环计数错误：%+v want pushes=%d evict=%d pop=%d", st, wantPushes, wantEvicted, wantPopped)
	}
	if cap(q.buf) != DefaultCapacity {
		t.Fatalf("环形底层数组容量=%d，应固定为 %d（不得扩容）", cap(q.buf), DefaultCapacity)
	}
	if q.MemoryBytes() > 16<<20 {
		t.Fatalf("队列固定内存 %d 超过 16MB", q.MemoryBytes())
	}
}

// TestRejectBoundaryCycles 在拒绝策略下反复打满并拒绝，校验累计拒绝数。
func TestRejectBoundaryCycles(t *testing.T) {
	const cycles = 5000
	q, _ := New(16, false)
	for c := 0; c < cycles; c++ {
		for i := 0; i < 16; i++ {
			q.Push(c*100 + i)
		}
		if q.Push(777) {
			t.Fatalf("cycle %d 满队列 Push 应被拒绝", c)
		}
		if q.Rejected() != c+1 {
			t.Fatalf("cycle %d 累计 Rejected=%d want %d", c, q.Rejected(), c+1)
		}
		for i := 0; i < 16; i++ {
			if _, ok := q.Pop(); !ok {
				t.Fatalf("cycle %d Pop 失败", c)
			}
		}
	}
	st := q.Stats()
	if st.Dropped != cycles || st.RejectedNew != cycles || st.Popped != cycles*16 {
		t.Fatalf("拒绝边界循环计数错误：%+v", st)
	}
	if cap(q.buf) != 16 {
		t.Fatalf("底层数组被扩容：cap=%d", cap(q.buf))
	}
}

// TestAccountingIdentityRandom 用固定种子的随机操作序列反复核对记账恒等式。
func TestAccountingIdentityRandom(t *testing.T) {
	rng := rand.New(rand.NewSource(20261211))
	for _, dropOld := range []bool{false, true} {
		q, _ := New(8, dropOld)
		for step := 0; step < 200000; step++ {
			if rng.Intn(100) < 60 {
				q.Push(rng.Intn(1_000_000))
			} else {
				q.Pop()
			}
			if step%97 == 0 {
				st := q.Stats()
				if st.Length != q.Len() {
					t.Fatalf("dropOld=%v step=%d Length 不一致", dropOld, step)
				}
				if q.Rejected() != int(st.Dropped) {
					t.Fatalf("dropOld=%v step=%d Rejected 与 Dropped 不一致", dropOld, step)
				}
				if !dropOld {
					if st.Pushes != st.Accepted+st.RejectedNew {
						t.Fatalf("step=%d Push 恒等式失败：%+v", step, st)
					}
					if int64(st.Length) != st.Accepted-st.Popped {
						t.Fatalf("step=%d 长度恒等式失败：%+v", step, st)
					}
				} else {
					if st.Pushes != st.Accepted {
						t.Fatalf("DropOldest 下 Push 应全部接受：step=%d %+v", step, st)
					}
					if int64(st.Length) != st.Accepted-st.Popped-st.EvictedOld {
						t.Fatalf("step=%d DropOld 长度恒等式失败：%+v", step, st)
					}
				}
			}
		}
	}
}

// TestLatencyAccounting 验证等待时延样本与 20ms SLO 计数。
func TestLatencyAccounting(t *testing.T) {
	q, _ := New(4, false)
	q.Push(1)
	time.Sleep(2 * time.Millisecond)
	id, ok := q.Pop()
	if !ok || id != 1 {
		t.Fatalf("Pop 错误：%d %v", id, ok)
	}
	l := q.Latency()
	if l.Samples != 1 {
		t.Fatalf("Samples=%d want 1", l.Samples)
	}
	if l.Max < time.Millisecond {
		t.Fatalf("等待最大值 %v 异常偏小（sleep 2ms）", l.Max)
	}
	if l.OverSLO != 0 || q.Stats().OverSLO != 0 {
		t.Fatalf("2ms 等待不应计入超 SLO：%+v", l)
	}

	// 紧循环突发：队列内等待应远小于 20ms。
	q2, _ := New(DefaultCapacity, false)
	for i := 0; i < 2000; i++ {
		q2.Push(i)
		if i%2 == 0 {
			q2.Pop()
		}
	}
	for q2.Len() > 0 {
		q2.Pop()
	}
	l2 := q2.Latency()
	if l2.OverSLO != 0 {
		t.Fatalf("紧循环 2000 次操作出现 %d 个超过 20ms 的等待，max=%v p99=%v", l2.OverSLO, l2.Max, l2.P99)
	}
}
