//go:build linux

package poller

import (
	"context"
	"encoding/binary"
	"net"
	"sync"
	"testing"
	"time"
)

// tcpFD 从 *net.TCPConn 取出底层 fd 号（Go socket 已是非阻塞）。
// 注意：调用方必须在整个 reactor 使用该 fd 期间持有 *net.TCPConn，
// 否则其 finalizer 会关闭 fd（真实服务器用 conns map 持有连接，同理）。
func tcpFD(t *testing.T, conn *net.TCPConn) int {
	t.Helper()
	rc, err := conn.SyscallConn()
	if err != nil {
		t.Fatalf("SyscallConn: %v", err)
	}
	var fd int
	if err := rc.Control(func(f uintptr) { fd = int(f) }); err != nil {
		t.Fatalf("Control: %v", err)
	}
	return fd
}

// TestEpollETDrainOverTCP 用真实 loopback TCP + 原生 epoll(EPOLLET) 验证：
// 一次 EPOLLIN 通知后 Dispatcher 必须把内核接收缓冲 drain 到 EAGAIN，
// 突发的 2000 个帧（含一次 Write 全部粘包）全部按序交付，不依赖后续新事件。
func TestEpollETDrainOverTCP(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	accepted := make(chan *net.TCPConn, 1)
	go func() {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		accepted <- c.(*net.TCPConn)
	}()

	client, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	var server *net.TCPConn
	select {
	case server = <-accepted:
	case <-time.After(5 * time.Second):
		t.Fatal("accept 超时")
	}
	defer server.Close() // 持有 server 连接，防止 finalizer 关闭底层 fd

	ep, err := NewEpoll()
	if err != nil {
		t.Fatalf("NewEpoll: %v", err)
	}
	defer ep.Close()
	fd := tcpFD(t, server)
	if err := ep.Add(fd, true); err != nil { // EPOLLET
		t.Fatalf("epoll Add ET: %v", err)
	}

	const n = 2000
	var mu sync.Mutex
	var got []int
	d := NewDispatcher(NewEpollWaiter(ep), EpollReadFunc(),
		WithHandler(func(_ int, _ uint64, p []byte) {
			mu.Lock()
			got = append(got, int(binary.BigEndian.Uint64(p[:8])))
			mu.Unlock()
		}),
		WithStats(NewStats()),
		WithWaitTimeout(50*time.Millisecond),
	)
	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() { runDone <- d.Run(ctx) }()

	// 一次性构造并写出全部帧（TCP 可能合并成少数段，也可能分段，framer 都要处理）。
	var burst []byte
	for i := 0; i < n; i++ {
		p := make([]byte, 48)
		binary.BigEndian.PutUint64(p[:8], uint64(i))
		burst = AppendFrame(burst, p)
	}
	if _, err := client.Write(burst); err != nil {
		t.Fatalf("client write: %v", err)
	}

	waitUntil(t, 10*time.Second, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(got) == n
	})
	mu.Lock()
	for i, v := range got {
		if v != i {
			mu.Unlock()
			t.Fatalf("ET-drain 顺序错误 got[%d]=%d want %d", i, v, i)
		}
	}
	mu.Unlock()
	snap := d.Stats().Snapshot()
	if snap.Frames != n || snap.Dispatched != n || snap.Errors != 0 {
		t.Fatalf("计数 frames=%d dispatched=%d errors=%d", snap.Frames, snap.Dispatched, snap.Errors)
	}
	if snap.WouldBlock == 0 {
		t.Fatal("真实 epoll 路径应观察到 EAGAIN（drain 完成）")
	}

	// 清理顺序：停循环 -> 从 epoll 摘除 -> 关连接。
	cancel()
	select {
	case <-runDone:
	case <-time.After(2 * time.Second):
		t.Fatal("Run 未退出")
	}
	d.Close()
	_ = ep.Del(fd)
}

// TestEpollETManyClientsConcurrent 16 个并发客户端各发 250 帧，
// 单个 epoll + 单个派发循环（8 worker 处理）必须计数精确、内容齐全。
// 测试显式持有所有 server/client 连接直到收尾，模拟真实服务器的连接表。
func TestEpollETManyClientsConcurrent(t *testing.T) {
	const nClients = 16
	const perClient = 250

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	serverConns := make(chan *net.TCPConn, nClients)
	var serverHoldMu sync.Mutex
	var serverHold []*net.TCPConn
	go func() {
		for i := 0; i < nClients; i++ {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			sc := c.(*net.TCPConn)
			serverHoldMu.Lock()
			serverHold = append(serverHold, sc)
			serverHoldMu.Unlock()
			serverConns <- sc
		}
	}()

	ep, err := NewEpoll()
	if err != nil {
		t.Fatal(err)
	}
	defer ep.Close()

	rec := newFrameRecorder()
	d := NewDispatcher(NewEpollWaiter(ep), EpollReadFunc(),
		WithWorkers(8),
		WithHandler(func(_ int, _ uint64, p []byte) { rec.Record(p) }),
		WithStats(NewStats()),
		WithWaitTimeout(50*time.Millisecond),
	)
	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() { runDone <- d.Run(ctx) }()

	// 注册协程与客户端拨号并发：accept 到的 server conn 先存入 serverHold
	// 保活（防止 finalizer 关闭底层 fd），再把 fd 以 ET 加入同一个 epoll。
	// 数据先于 Add 到达也安全：epoll 对已就绪 fd 在 Add 后的下一次 Wait 即返回。
	go func() {
		for i := 0; i < nClients; i++ {
			sc := <-serverConns
			fd := tcpFD(t, sc)
			if err := ep.Add(fd, true); err != nil {
				t.Errorf("epoll Add fd=%d: %v", fd, err)
			}
		}
	}()

	var clientHoldMu sync.Mutex
	var clientHold []net.Conn
	var wg sync.WaitGroup
	for c := 0; c < nClients; c++ {
		wg.Add(1)
		go func(c int) {
			defer wg.Done()
			cl, err := net.Dial("tcp", ln.Addr().String())
			if err != nil {
				t.Errorf("dial: %v", err)
				return
			}
			clientHoldMu.Lock()
			clientHold = append(clientHold, cl)
			clientHoldMu.Unlock()
			var stream []byte
			for i := 0; i < perClient; i++ {
				seq := c*perClient + i
				p := make([]byte, 40)
				binary.BigEndian.PutUint64(p[:8], uint64(seq))
				stream = AppendFrame(stream, p)
			}
			if _, err := cl.Write(stream); err != nil {
				t.Errorf("client %d write: %v", c, err)
			}
		}(c)
	}
	wg.Wait()

	total := nClients * perClient
	waitUntil(t, 15*time.Second, func() bool {
		c, u, b := rec.Snapshot()
		return c == total && u == total && b == 0
	})
	cnt, unique, bad := rec.Snapshot()
	snap := d.Stats().Snapshot()
	if cnt != total || unique != total || bad != 0 {
		t.Fatalf("并发 TCP 帧登记 count=%d unique=%d bad=%d want %d", cnt, unique, bad, total)
	}
	if snap.Frames != uint64(total) || snap.Dispatched != uint64(total) || snap.Errors != 0 {
		t.Fatalf("计数 frames=%d dispatched=%d jobs=%d errors=%d eof=%d",
			snap.Frames, snap.Dispatched, snap.WorkerJobs, snap.Errors, snap.EOFCount)
	}
	if snap.WouldBlock == 0 {
		t.Fatal("所有连接 drain 到 EAGAIN 时应计数 WouldBlock")
	}

	cancel()
	select {
	case <-runDone:
	case <-time.After(2 * time.Second):
		t.Fatal("Run 未退出")
	}
	d.WaitIdle()
	d.Close()

	// 收尾：关闭持有的连接（ep 由 defer 关闭）。
	clientHoldMu.Lock()
	for _, cl := range clientHold {
		_ = cl.Close()
	}
	clientHoldMu.Unlock()
	serverHoldMu.Lock()
	for _, sc := range serverHold {
		_ = sc.Close()
	}
	serverHoldMu.Unlock()
}

// TestEpollRegisterModes 确认 Epoll 封装在 LT/ET 两种注册模式下系统调用路径都可用。
func TestEpollRegisterModes(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	cl, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	srv, err := ln.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer srv.Close()
	tc := srv.(*net.TCPConn)

	ep, err := NewEpoll()
	if err != nil {
		t.Fatal(err)
	}
	defer ep.Close()
	fd := tcpFD(t, tc)
	if err := ep.Add(fd, false); err != nil { // LT
		t.Fatalf("LT Add: %v", err)
	}
	if _, err := cl.Write([]byte("x")); err != nil {
		t.Fatal(err)
	}
	evs, err := ep.Wait(2000)
	if err != nil {
		t.Fatal(err)
	}
	if len(evs) == 0 {
		t.Fatal("LT epoll_wait 应返回可读事件")
	}
	if err := ep.Mod(fd, true); err != nil {
		t.Fatalf("Mod 切 ET: %v", err)
	}
}
