package connpool

import (
	"context"
	"errors"
	"math/rand"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"gonet/internal/model"
)

// waitQueued 等待排队人数到达 n，超时即失败。
func waitQueued(t *testing.T, p *Pool, n int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if p.Stats().Queued == n {
			return
		}
		runtime.Gosched()
		time.Sleep(100 * time.Microsecond)
	}
	t.Fatalf("等待排队人数 %d 超时，当前 %d", n, p.Stats().Queued)
}

// TestAcquireHandoffFIFO 验证名额耗尽后归还直接把连接移交给队首，按 FIFO 顺序。
func TestAcquireHandoffFIFO(t *testing.T) {
	p, err := New(1)
	if err != nil {
		t.Fatal(err)
	}
	id, err := p.Get()
	if err != nil {
		t.Fatal(err)
	}

	got := make(chan int, 2)
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		v, err := p.AcquireTimeout(time.Second)
		if err != nil {
			got <- -1
			return
		}
		got <- v
	}()
	waitQueued(t, p, 1)
	go func() {
		defer wg.Done()
		v, err := p.AcquireTimeout(time.Second)
		if err != nil {
			got <- -1
			return
		}
		got <- v
	}()
	waitQueued(t, p, 2)

	p.Put(id) // 交给第一个等待者
	first := <-got
	if first != id {
		t.Fatalf("第一个等待者应拿到 %d，实际 %d", id, first)
	}
	waitQueued(t, p, 1)

	p.Put(first) // 第一个等待者归还后交给第二个
	second := <-got
	if second != id {
		t.Fatalf("第二个等待者应拿到 %d，实际 %d", id, second)
	}
	wg.Wait()
	p.Put(second)

	st := p.Stats()
	if st.WaitServed != 2 || st.Acquired != 3 { // 1 次初始 Get + 2 次移交
		t.Fatalf("移交计数不对：%+v", st)
	}
	if st.Reused != 2 {
		t.Fatalf("两次移交都应算复用：%+v", st)
	}
	if st.Created != 1 || st.InUse != 0 || st.Idle != 1 {
		t.Fatalf("连接计数不对：%+v", st)
	}
	if !st.Consistent() {
		t.Fatalf("快照不自洽：%+v", st)
	}
}

// TestAcquireTimeoutCleansQueue 验证超时的等待者会从队列中摘除，不留残影。
func TestAcquireTimeoutCleansQueue(t *testing.T) {
	p, _ := New(1)
	id, _ := p.Get()

	start := time.Now()
	if _, err := p.AcquireTimeout(20 * time.Millisecond); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("应超时：%v", err)
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("超时保护失效，耗时 %v", d)
	}
	if _, err := p.AcquireTimeout(0); err != model.ErrFull {
		t.Fatalf("零超时应退化为非阻塞取用并返回 ErrFull：%v", err)
	}
	st := p.Stats()
	if st.Queued != 0 || st.Failed != 1 || st.Rejects != 1 || st.Acquired != 1 || st.AcquireWaitTotal == 0 {
		t.Fatalf("超时记账不对：%+v", st)
	}
	if !st.Consistent() {
		t.Fatalf("快照不自洽：%+v", st)
	}

	p.Put(id)
	st = p.Stats()
	if st.Idle != 1 || st.InUse != 0 || st.Discarded != 0 {
		t.Fatalf("归还后状态不对：%+v", st)
	}
}

// TestCloseWakesWaiters 关闭时等待者立即返回 ErrClosed，空闲连接全部废弃。
func TestCloseWakesWaiters(t *testing.T) {
	p, _ := New(1)
	id, _ := p.Get()

	done := make(chan error, 1)
	go func() {
		_, err := p.Acquire(context.Background())
		done <- err
	}()
	waitQueued(t, p, 1)

	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if !errors.Is(err, model.ErrClosed) {
			t.Fatalf("等待者应收到 ErrClosed：%v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("关闭未唤醒等待者")
	}
	if _, err := p.Get(); !errors.Is(err, model.ErrClosed) {
		t.Fatalf("关闭后取用应报 ErrClosed：%v", err)
	}
	if _, err := p.AcquireTimeout(time.Millisecond); !errors.Is(err, model.ErrClosed) {
		t.Fatalf("关闭后阻塞取用应报 ErrClosed：%v", err)
	}
	p.Put(id) // 关闭后归还即废弃
	if err := p.Close(); err != nil {
		t.Fatalf("重复关闭应无副作用：%v", err)
	}
	st := p.Stats()
	if st.Live != 0 || st.InUse != 0 || st.Idle != 0 || st.Discarded != 1 || st.Queued != 0 {
		t.Fatalf("关闭后记账不对：%+v", st)
	}
	if !st.Consistent() {
		t.Fatalf("快照不自洽：%+v", st)
	}
}

// TestDiscardServesWaiter 废弃一条连接释放名额后，排队者立刻拿到顶替的新连接。
func TestDiscardServesWaiter(t *testing.T) {
	p, _ := New(2)
	a, _ := p.Get()
	b, _ := p.Get()

	res := make(chan int, 1)
	go func() {
		v, err := p.AcquireTimeout(time.Second)
		if err != nil {
			res <- -1
			return
		}
		res <- v
	}()
	waitQueued(t, p, 1)

	if !p.Discard(a) {
		t.Fatal("废弃在用连接应成功")
	}
	v := <-res
	if v <= 0 || v == a || v == b {
		t.Fatalf("排队者应拿到新连接，实际 %d（a=%d b=%d）", v, a, b)
	}
	if p.Discard(9999) {
		t.Fatal("废弃不存在的连接应返回 false")
	}
	st := p.Stats()
	if st.Created != 3 || st.Discarded != 1 || st.Live != 2 || st.InUse != 2 || st.Queued != 0 {
		t.Fatalf("废弃记账不对：%+v", st)
	}
	if st.WaitServed != 1 || st.Reused != 0 {
		t.Fatalf("顶替的新连接不应算复用：%+v", st)
	}
	if !st.Consistent() {
		t.Fatalf("快照不自洽：%+v", st)
	}
	p.Put(b)
	p.Put(v)
}

// TestPutValidation 未知连接与重复归还不产生多余空闲项，也不会让名额账目失真。
func TestPutValidation(t *testing.T) {
	p, _ := New(4)
	p.Put(999)
	if st := p.Stats(); st.Idle != 0 || st.InUse != 0 || st.Live != 0 {
		t.Fatalf("归还未建立的连接不应入池：%+v", st)
	}

	a, err := p.Get()
	if err != nil {
		t.Fatal(err)
	}
	p.Put(a)
	p.Put(a) // 重复归还忽略
	p.Put(a)
	st := p.Stats()
	if st.Idle != 1 || st.InUse != 0 || st.Created != 1 || st.Acquired != 1 {
		t.Fatalf("重复归还记账不对：%+v", st)
	}
	if !st.Consistent() {
		t.Fatalf("快照不自洽：%+v", st)
	}

	b, err := p.Get()
	if err != nil || b != a {
		t.Fatalf("应复用同一条连接：%d %v", b, err)
	}
	if st := p.Stats(); st.Reused != 1 || st.Acquired != 2 {
		t.Fatalf("复用计数不对：%+v", st)
	}
}

// TestIdleCap 空闲上限生效：超出部分归还即废弃，名额随之下调。
func TestIdleCap(t *testing.T) {
	p, err := NewWithIdleCap(10, 3)
	if err != nil {
		t.Fatal(err)
	}
	ids := make([]int, 0, 10)
	for i := 0; i < 10; i++ {
		id, err := p.Get()
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}
	for _, id := range ids {
		p.Put(id)
	}
	st := p.Stats()
	if st.Idle != 3 || st.Live != 3 || st.Discarded != 7 || st.InUse != 0 {
		t.Fatalf("空闲上限未生效：%+v", st)
	}
	if !st.Consistent() {
		t.Fatalf("快照不自洽：%+v", st)
	}

	id, err := p.Get()
	if err != nil || id != ids[9] {
		t.Fatalf("应优先复用最近归还的连接：%d %v", id, err)
	}
	p.Put(id)
	if err := p.SetMaxIdle(0); err != model.ErrBadOption {
		t.Fatalf("零空闲上限应报错：%v", err)
	}
	if err := p.SetMaxIdle(1); err != nil {
		t.Fatal(err)
	}
	st = p.Stats()
	if st.Idle != 1 || st.Live != 1 || st.Discarded != 9 {
		t.Fatalf("收紧空闲上限后应废弃多余连接：%+v", st)
	}
	if !st.Consistent() {
		t.Fatalf("快照不自洽：%+v", st)
	}

	if _, err := NewWithIdleCap(0, 1); err != model.ErrBadOption {
		t.Fatal("零名额应报错")
	}
	q, err := NewWithIdleCap(5, 0)
	if err != nil {
		t.Fatal(err)
	}
	if st := q.Stats(); st.MaxIdle != 5 {
		t.Fatalf("非正空闲上限应回落到名额：%+v", st)
	}
}

// TestConcurrentQuotaAndReuseConsistency 并发取用：在用数不超名额、同一连接不会被
// 同时交给两个人、观测到的复用数与池内计数逐项一致。
func TestConcurrentQuotaAndReuseConsistency(t *testing.T) {
	const max, workers, iters = 32, 96, 300
	p, err := New(max)
	if err != nil {
		t.Fatal(err)
	}

	// id 不会超过 max（本测试无废弃），多留一点余量防止越界。
	held := make([]atomic.Int32, max+2)
	uses := make([]atomic.Int32, max+2)
	var (
		dups     atomic.Int64
		badID    atomic.Int64
		acq      atomic.Int64
		reused   atomic.Int64
		violated atomic.Int64
		samples  atomic.Int64
		stop     atomic.Bool
		wg       sync.WaitGroup
	)

	samplerDone := make(chan struct{})
	go func() {
		defer close(samplerDone)
		for !stop.Load() {
			st := p.Stats()
			samples.Add(1)
			if !st.Consistent() || st.Live > max || st.Idle > max || st.Queued > workers {
				violated.Add(1)
			}
			time.Sleep(200 * time.Microsecond)
		}
	}()

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(seed int64) {
			defer wg.Done()
			r := rand.New(rand.NewSource(seed))
			for i := 0; i < iters; i++ {
				id, err := p.AcquireTimeout(2 * time.Second)
				if err != nil {
					t.Errorf("取用失败：%v", err)
					return
				}
				if id <= 0 || id >= len(held) {
					badID.Add(1)
					return
				}
				if !held[id].CompareAndSwap(0, 1) {
					dups.Add(1)
				}
				acq.Add(1)
				if uses[id].Add(1) > 1 {
					reused.Add(1)
				}
				time.Sleep(time.Duration(10+r.Intn(30)) * time.Microsecond)
				held[id].Store(0)
				p.Put(id)
			}
		}(int64(w + 1))
	}
	wg.Wait()
	stop.Store(true)
	<-samplerDone

	st := p.Stats()
	if badID.Load() != 0 {
		t.Fatalf("出现越界连接 id：%d", badID.Load())
	}
	if dups.Load() != 0 {
		t.Fatalf("同一连接被并发交给多个取用方 %d 次", dups.Load())
	}
	if violated.Load() != 0 {
		t.Fatalf("%d 次快照违反名额/记账恒等式（样本 %d）", violated.Load(), samples.Load())
	}
	if st.Created != max {
		t.Fatalf("无废弃时应恰好建立 %d 条连接，实际 %d", max, st.Created)
	}
	if int64(st.Acquired) != acq.Load() || int64(st.Reused) != reused.Load() {
		t.Fatalf("观测计数与池内计数不一致：池 %+v，观测 acq=%d reused=%d",
			st, acq.Load(), reused.Load())
	}
	if st.Reused != st.Acquired-st.Created {
		t.Fatalf("复用数应等于取用数减新建数：%+v", st)
	}
	if st.ReuseRatio() < 0.8 {
		t.Fatalf("复用率应不低于 0.8：%.3f", st.ReuseRatio())
	}
	if st.InUse != 0 || st.Idle != max || st.Live != max {
		t.Fatalf("收尾状态不对：%+v", st)
	}
	if !st.Consistent() {
		t.Fatalf("快照不自洽：%+v", st)
	}
}

// TestConcurrentMixedOperations 混合取用/归还/废弃/伪造归还的压力测试，
// 重点验证并发快照始终自洽、生命周期内不超名额、无死锁。建议配合 -race 运行。
func TestConcurrentMixedOperations(t *testing.T) {
	const max, workers, iters = 64, 64, 300
	p, err := New(max)
	if err != nil {
		t.Fatal(err)
	}

	var (
		violated atomic.Int64
		samples  atomic.Int64
		stop     atomic.Bool
		wg       sync.WaitGroup
	)
	samplerDone := make(chan struct{})
	go func() {
		defer close(samplerDone)
		for !stop.Load() {
			st := p.Stats()
			samples.Add(1)
			if !st.Consistent() || st.Live > max {
				violated.Add(1)
			}
			time.Sleep(200 * time.Microsecond)
		}
	}()

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(seed int64) {
			defer wg.Done()
			r := rand.New(rand.NewSource(seed))
			for i := 0; i < iters; i++ {
				switch r.Intn(10) {
				case 0:
					// 直接非阻塞取用，满则放弃，模拟旁路探测。
					if id, err := p.Get(); err == nil {
						p.Put(id)
					}
				case 1:
					// 伪造/重复归还。
					p.Put(-1)
					p.Put(1 << 30)
				default:
					id, err := p.AcquireTimeout(2 * time.Second)
					if err != nil {
						t.Errorf("取用失败：%v", err)
						return
					}
					time.Sleep(time.Duration(r.Intn(40)) * time.Microsecond)
					if r.Intn(20) == 0 {
						if !p.Discard(id) {
							t.Errorf("废弃在用连接失败：%d", id)
						}
						continue
					}
					p.Put(id)
				}
			}
		}(int64(w + 11))
	}
	wg.Wait()
	stop.Store(true)
	<-samplerDone

	if violated.Load() != 0 {
		t.Fatalf("%d/%d 次快照违反恒等式", violated.Load(), samples.Load())
	}
	st := p.Stats()
	if st.InUse != 0 || st.Queued != 0 {
		t.Fatalf("收尾仍有占用：%+v", st)
	}
	if st.Live != st.Created-st.Discarded || st.Live > max || !st.Consistent() {
		t.Fatalf("收尾记账不对：%+v", st)
	}
	// 池子仍可用：取出全部空闲连接再归还。
	for i := 0; i < st.Idle; i++ {
		id, err := p.Get()
		if err != nil {
			t.Fatalf("收尾取用失败：%v", err)
		}
		p.Put(id)
	}
}

// TestGetDoesNotLeakOnExhaustion 名额耗尽时 Get 不发放连接、不改变存活数，只记账。
func TestGetDoesNotLeakOnExhaustion(t *testing.T) {
	p, _ := New(3)
	ids := make([]int, 0, 3)
	for i := 0; i < 3; i++ {
		id, err := p.Get()
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}
	for i := 0; i < 100; i++ {
		if _, err := p.Get(); err != model.ErrFull {
			t.Fatalf("第 %d 次应报 ErrFull：%v", i, err)
		}
		if _, err := p.AcquireTimeout(0); err != model.ErrFull {
			t.Fatalf("零超时应报 ErrFull：%v", err)
		}
	}
	st := p.Stats()
	if st.Live != 3 || st.InUse != 3 || st.Rejects != 200 || st.Created != 3 {
		t.Fatalf("名额耗尽路径记账不对：%+v", st)
	}
	if p.Waits() != 200 {
		t.Fatalf("Waits 应与拒绝数一致：%d", p.Waits())
	}
	if p.InUse() != 3 || p.Idle() != 0 {
		t.Fatalf("InUse/Idle 不一致：%d %d", p.InUse(), p.Idle())
	}
}
