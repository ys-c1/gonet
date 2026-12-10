package poller

import (
	"context"
	"encoding/binary"
	"sync"
	"testing"
	"time"
)

// startLoop 启动 Dispatcher.Run，返回 ctx/cancel、结束通道与清理函数。
func startLoop(t *testing.T, d *Dispatcher) (context.Context, context.CancelFunc, <-chan error) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- d.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
		}
		d.Close()
	})
	return ctx, cancel, done
}

func waitUntil(t *testing.T, timeout time.Duration, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if fn() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatal("等待条件超时")
}

// TestDispatcherBurstDrainAll 一次就绪通知携带突发多帧，drain-to-EAGAIN
// 必须全部派发（这是 ET 不丢事件的核心回归）。
func TestDispatcherBurstDrainAll(t *testing.T) {
	const n = 2000
	conns := map[int]*SimConn{7: NewSimConn(7)}
	var mu sync.Mutex
	var got []int
	d := NewDispatcher(NewChanWaiter(), simReadFunc(conns),
		WithHandler(func(fd int, _ uint64, p []byte) {
			if fd != 7 {
				t.Errorf("fd=%d", fd)
			}
			mu.Lock()
			got = append(got, int(binary.BigEndian.Uint64(p[:8])))
			mu.Unlock()
		}),
		WithStats(NewStats()),
	)
	waiter := d.waiter.(*ChanWaiter)
	startLoop(t, d)

	// 一次性把 2000 帧全部灌入内核队列并只发一次唤醒（模拟 ET 单次边沿）。
	for i := 0; i < n; i++ {
		p := make([]byte, 64)
		binary.BigEndian.PutUint64(p[:8], uint64(i))
		conns[7].Inject(EncodeFrame(p), mark{seq: i})
	}
	waiter.Notify(7)

	waitUntil(t, 5*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(got) == n
	})
	mu.Lock()
	defer mu.Unlock()
	if len(got) != n {
		t.Fatalf("交付 %d 帧 want %d", len(got), n)
	}
	for i, v := range got {
		if v != i {
			t.Fatalf("顺序错误：got[%d]=%d want %d", i, v, i)
		}
	}
	snap := d.Stats().Snapshot()
	if snap.Frames != n || snap.Dispatched != n {
		t.Fatalf("计数错误 frames=%d dispatched=%d", snap.Frames, snap.Dispatched)
	}
	if snap.WouldBlock == 0 {
		t.Fatal("drain 应当以 EAGAIN 结束至少一次")
	}
	if snap.Errors != 0 {
		t.Fatalf("不应有错误：%d", snap.Errors)
	}
	if conns[7].PendingBytes() != 0 {
		t.Fatalf("队列未排空，残留 %d 字节", conns[7].PendingBytes())
	}
}

// TestDispatcherChunkedHalfPackets 逐小块喂入并逐次唤醒，覆盖跨 Read 半包。
func TestDispatcherChunkedHalfPackets(t *testing.T) {
	const n = 300
	conns := map[int]*SimConn{1: NewSimConn(1)}
	rec := newFrameRecorder()
	d := NewDispatcher(NewChanWaiter(), simReadFunc(conns),
		WithHandler(func(_ int, _ uint64, p []byte) { rec.Record(p) }),
		WithStats(NewStats()),
	)
	waiter := d.waiter.(*ChanWaiter)
	startLoop(t, d)

	var stream []byte
	for i := 0; i < n; i++ {
		p := make([]byte, 32+(i%200))
		binary.BigEndian.PutUint64(p[:8], uint64(i))
		stream = AppendFrame(stream, p)
	}
	// 按 1..7 字节随机-ish 固定切分，每块注入后通知。
	chunk := 1
	for off := 0; off < len(stream); {
		if chunk > 7 {
			chunk = 1
		}
		end := off + chunk
		if end > len(stream) {
			end = len(stream)
		}
		conns[1].Inject(stream[off:end], mark{seq: -1})
		waiter.Notify(1)
		off = end
		chunk++
	}
	waitUntil(t, 5*time.Second, func() bool {
		c, u, b := rec.Snapshot()
		return c == n && u == n && b == 0
	})
	c, u, b := rec.Snapshot()
	if c != n || u != n || b != 0 {
		t.Fatalf("recorder count=%d unique=%d bad=%d", c, u, b)
	}
}

// TestDispatcherConcurrentDifferentFDs 多个 goroutine 并发 drain 不同 FD，
// 8 个 worker 派发，atomic 计数必须恒等（-race 下验证）。
func TestDispatcherConcurrentDifferentFDs(t *testing.T) {
	const nFD = 16
	const perFD = 200
	conns := make(map[int]*SimConn, nFD)
	for fd := 0; fd < nFD; fd++ {
		conns[fd] = NewSimConn(fd)
	}
	rec := newFrameRecorder()
	d := NewDispatcher(NewChanWaiter(), simReadFunc(conns),
		WithWorkers(8),
		WithHandler(func(_ int, _ uint64, p []byte) { rec.Record(p) }),
		WithStats(NewStats()),
	)
	var wg sync.WaitGroup
	for fd := 0; fd < nFD; fd++ {
		wg.Add(1)
		go func(fd int) {
			defer wg.Done()
			for i := 0; i < perFD; i++ {
				seq := fd*perFD + i
				p := make([]byte, 48)
				binary.BigEndian.PutUint64(p[:8], uint64(seq))
				conns[fd].Inject(EncodeFrame(p), mark{seq: seq})
				if err := d.DrainFD(fd); err != nil {
					t.Errorf("fd=%d drain: %v", fd, err)
					return
				}
			}
		}(fd)
	}
	wg.Wait()
	d.WaitIdle()
	snap := d.Stats().Snapshot()
	c, u, b := rec.Snapshot()
	total := nFD * perFD
	if c != total || u != total || b != 0 {
		t.Fatalf("登记 count=%d unique=%d bad=%d want %d/%d/0", c, u, b, total, total)
	}
	if snap.Frames != uint64(total) || snap.Dispatched != uint64(total) || snap.WorkerJobs != uint64(total) {
		t.Fatalf("计数不恒等 frames=%d dispatched=%d jobs=%d total=%d", snap.Frames, snap.Dispatched, snap.WorkerJobs, total)
	}
	if snap.Errors != 0 || snap.BufferRejects != 0 {
		t.Fatalf("errors=%d rejects=%d", snap.Errors, snap.BufferRejects)
	}
}

// TestChanWaiterCoalesces 同一 FD 的多次通知在 Wait 中合并为一次就绪，
// 配合 drain-to-empty 不丢数据。
func TestChanWaiterCoalesces(t *testing.T) {
	w := NewChanWaiter()
	for i := 0; i < 100; i++ {
		w.Notify(3)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	fds, err := w.Wait(ctx, time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	if len(fds) != 1 || fds[0] != 3 {
		t.Fatalf("合并后就绪集合=%v", fds)
	}
	// 集合已取空；无通知时超时返回空。
	fds, _ = w.Wait(context.Background(), 5*time.Millisecond)
	if len(fds) != 0 {
		t.Fatalf("二次 Wait 应无就绪，got %v", fds)
	}
	_ = w.Close()
}

// TestDispatcherCancelStopsRun 验证 ctx 取消能让 Run 退出。
func TestDispatcherCancelStopsRun(t *testing.T) {
	w := NewChanWaiter()
	d := NewDispatcher(w, func(int, []byte) (int, error) { return 0, ErrWouldBlock }, WithStats(NewStats()))
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- d.Run(ctx) }()
	time.Sleep(50 * time.Millisecond)
	cancel()
	select {
	case err := <-done:
		if err != context.Canceled {
			t.Fatalf("Run 返回 %v，want context.Canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run 未随 ctx 取消退出")
	}
	d.Close()
	_ = w.Close()
}

// TestStatsMemoryAccounting 验证记账峰值与释放。
func TestStatsMemoryAccounting(t *testing.T) {
	s := NewStats()
	s.AddMem(100)
	s.AddMem(300)
	if s.MemPeak() != 400 || s.MemUsed() != 400 {
		t.Fatalf("used=%d peak=%d", s.MemUsed(), s.MemPeak())
	}
	s.ReleaseMem(150)
	if s.MemUsed() != 250 || s.MemPeak() != 400 {
		t.Fatalf("release 后 used=%d peak=%d（峰值不应回退）", s.MemUsed(), s.MemPeak())
	}
	s.ReleaseMem(10_000) // 兜底不为负
	if s.MemUsed() != 0 {
		t.Fatalf("超额释放应兜底为 0，got %d", s.MemUsed())
	}
}
