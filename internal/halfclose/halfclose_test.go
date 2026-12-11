package halfclose

import (
	"errors"
	"runtime"
	"sync"
	"testing"

	"gonet/internal/model"
)

func TestHalfClose(t *testing.T) {
	s, err := Shutdown(Open, true)
	if err != nil || s != WriteClosed {
		t.Fatalf("关闭写端失败：%v %v", s, err)
	}
	if !CanRead(s) || CanWrite(s) {
		t.Fatal("半关闭后应只能读")
	}
	s2, err := Shutdown(s, false)
	if err != nil || s2 != BothClosed {
		t.Fatalf("再关读端应全关：%v %v", s2, err)
	}
	if _, err := Shutdown(s2, true); err != model.ErrClosed {
		t.Fatalf("已全关应报关闭：%v", err)
	}
	if _, err := Shutdown(ReadClosed, false); err != model.ErrBadOption {
		t.Fatal("重复关闭同一方向应报错")
	}
}

// 验收：半关闭（关写端）后继续写 1200 次，必须每次明确失败，
// 静默丢弃为 0，且没有任何数据进入缓冲。
func TestWriteAfterHalfCloseRejected(t *testing.T) {
	c := NewConn(DefaultBufBytes)
	if _, err := c.Write([]byte("seed")); err != nil {
		t.Fatalf("正常写入不应失败：%v", err)
	}
	if err := c.CloseWrite(); err != nil {
		t.Fatalf("CloseWrite 失败：%v", err)
	}
	if c.State() != WriteClosed {
		t.Fatalf("状态应为 WriteClosed，实际 %s", c.State())
	}
	payload := make([]byte, 128)
	for i := 0; i < 1200; i++ {
		if _, err := c.Write(payload); !errors.Is(err, model.ErrClosed) {
			t.Fatalf("第 %d 次写应明确返回 ErrClosed，实际 %v", i, err)
		}
	}
	st := c.Stats()
	if st.RejectedWrites != 1200 {
		t.Fatalf("被拒绝写次数应为 1200，实际 %d", st.RejectedWrites)
	}
	if st.DroppedWrites != 0 {
		t.Fatalf("静默丢弃必须为 0，实际 %d", st.DroppedWrites)
	}
	if st.QueuedBytes != 4 {
		t.Fatalf("拒绝的写不得入队，缓冲应只剩 seed 的 4 字节，实际 %d", st.QueuedBytes)
	}
	if st.AcceptedWrites != 1 {
		t.Fatalf("成功写应为 1 次，实际 %d", st.AcceptedWrites)
	}
}

// 验收：双向关闭后仍发起 300 次读，必须全部失败；缓冲先排空再关，
// 模拟对端 FIN 后无残留数据的场景。
func TestReadAfterBothCloseRejected(t *testing.T) {
	c := NewConn(DefaultBufBytes)
	for i := 0; i < 10; i++ {
		if _, err := c.Write([]byte("data")); err != nil {
			t.Fatalf("预置数据失败：%v", err)
		}
	}
	for i := 0; i < 10; i++ {
		if _, err := c.Read(); err != nil {
			t.Fatalf("关闭前排空缓冲不应失败：%v", err)
		}
	}
	if err := c.Close(); err != nil {
		t.Fatalf("Close 失败：%v", err)
	}
	if c.State() != BothClosed {
		t.Fatalf("状态应为 BothClosed，实际 %s", c.State())
	}
	for i := 0; i < 300; i++ {
		if _, err := c.Read(); !errors.Is(err, model.ErrClosed) {
			t.Fatalf("第 %d 次读应明确返回 ErrClosed，实际 %v", i, err)
		}
	}
	st := c.Stats()
	if st.RejectedReads != 300 {
		t.Fatalf("被拒绝读次数应为 300，实际 %d", st.RejectedReads)
	}
	if st.DroppedWrites != 0 {
		t.Fatalf("静默丢弃必须为 0，实际 %d", st.DroppedWrites)
	}
	// 全关后写同样必须立即失败。
	if _, err := c.Write([]byte("x")); !errors.Is(err, model.ErrClosed) {
		t.Fatalf("全关后写应返回 ErrClosed，实际 %v", err)
	}
	if err := c.Close(); !errors.Is(err, model.ErrClosed) {
		t.Fatalf("重复 Close 应返回 ErrClosed，实际 %v", err)
	}
}

// 验收：状态迁移正确——四条合法迁移路径与非法迁移都要对。
func TestStateTransitions(t *testing.T) {
	cases := []struct {
		name  string
		steps []bool // true=关写端, false=关读端
		want  State
	}{
		{"写后读到全关", []bool{true, false}, BothClosed},
		{"读后写到全关", []bool{false, true}, BothClosed},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := NewConn(0)
			for _, write := range tc.steps {
				var err error
				if write {
					err = c.CloseWrite()
				} else {
					err = c.CloseRead()
				}
				if err != nil {
					t.Fatalf("迁移失败：%v", err)
				}
			}
			if c.State() != tc.want {
				t.Fatalf("最终状态应为 %s，实际 %s", tc.want, c.State())
			}
		})
	}

	// 非法迁移：同一方向重复关闭。
	c1 := NewConn(0)
	if err := c1.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	if err := c1.CloseWrite(); !errors.Is(err, model.ErrBadOption) {
		t.Fatalf("重复关写端应报 ErrBadOption，实际 %v", err)
	}
	if c1.State() != WriteClosed {
		t.Fatalf("失败迁移不得改变状态，实际 %s", c1.State())
	}

	c2 := NewConn(0)
	if err := c2.CloseRead(); err != nil {
		t.Fatal(err)
	}
	if err := c2.CloseRead(); !errors.Is(err, model.ErrBadOption) {
		t.Fatalf("重复关读端应报 ErrBadOption，实际 %v", err)
	}
	if c2.State() != ReadClosed {
		t.Fatalf("失败迁移不得改变状态，实际 %s", c2.State())
	}

	// 半关闭期间存活方向仍可用：关写后读、关读后写。
	c3 := NewConn(DefaultBufBytes)
	_ = c3.CloseWrite()
	if CanWrite(c3.State()) {
		t.Fatal("WriteClosed 后不应可写")
	}
	if !CanRead(c3.State()) {
		t.Fatal("WriteClosed 后应仍可读")
	}
	c4 := NewConn(DefaultBufBytes)
	_ = c4.CloseRead()
	if CanRead(c4.State()) {
		t.Fatal("ReadClosed 后不应可读")
	}
	if !CanWrite(c4.State()) {
		t.Fatal("ReadClosed 后应仍可写")
	}
}

// 验收：只关一个方向的边界不退化——关写端后缓冲里已有的数据
// 必须能完整读走；关读端后缓冲立即排空，写端仍可写。
func TestHalfCloseBoundaryNoRegression(t *testing.T) {
	// 关写端：已入队数据不丢，读全部成功后再读才报错。
	c := NewConn(DefaultBufBytes)
	for i := 0; i < 5; i++ {
		if _, err := c.Write([]byte{byte('a' + i)}); err != nil {
			t.Fatalf("写入失败：%v", err)
		}
	}
	if err := c.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	got := make([]byte, 0, 5)
	for i := 0; i < 5; i++ {
		b, err := c.Read()
		if err != nil {
			t.Fatalf("半关闭后已缓冲数据必须可读，第 %d 次失败：%v", i, err)
		}
		got = append(got, b...)
	}
	if string(got) != "abcde" {
		t.Fatalf("读出数据不完整或乱序：%q", got)
	}
	// 关写端只表示对端 FIN，本端读方向仍开：空缓冲是"暂无数据"，
	// 不是错误关闭；只有读端自己关闭后 Read 才报 ErrClosed。
	if _, err := c.Read(); !errors.Is(err, model.ErrNotFound) {
		t.Fatalf("WriteClosed 空缓冲应报 ErrNotFound，实际 %v", err)
	}
	if c.Stats().RejectedReads != 0 {
		t.Fatal("读方向未关时不应计入拒绝读")
	}
	if c.Stats().DroppedWrites != 0 {
		t.Fatal("半关闭路径不得产生静默丢弃")
	}

	// 关读端：缓冲排空、拒绝后续读，但写端保持可用。
	c2 := NewConn(DefaultBufBytes)
	_, _ = c2.Write([]byte("buffered"))
	if err := c2.CloseRead(); err != nil {
		t.Fatal(err)
	}
	if c2.Stats().QueuedBytes != 0 {
		t.Fatal("关读端应排空缓冲")
	}
	if _, err := c2.Read(); !errors.Is(err, model.ErrClosed) {
		t.Fatalf("关读端后读应报 ErrClosed，实际 %v", err)
	}
	if _, err := c2.Write([]byte("still-writable")); err != nil {
		t.Fatalf("关读端后写端应仍可用：%v", err)
	}
}

// 验收：并发关闭时所有 goroutine 观测到的状态数一致——状态只能沿
// 合法迁移单调推进，最终恰好 BothClosed，失败的关闭不改变状态。
func TestConcurrentCloseConsistentState(t *testing.T) {
	const goroutines = 64
	const rounds = 200
	for round := 0; round < rounds; round++ {
		c := NewConn(DefaultBufBytes)
		start := make(chan struct{})
		var wg sync.WaitGroup
		var obsMu sync.Mutex
		observed := make(map[State]int)
		var errMu sync.Mutex
		errs := map[error]int{}
		for g := 0; g < goroutines; g++ {
			wg.Add(1)
			go func(g int) {
				defer wg.Done()
				<-start
				var err error
				switch g % 3 {
				case 0:
					err = c.Close()
				case 1:
					err = c.CloseWrite()
				case 2:
					err = c.CloseRead()
				}
				s := c.State()
				obsMu.Lock()
				observed[s]++
				obsMu.Unlock()
				if err != nil {
					errMu.Lock()
					errs[err]++
					errMu.Unlock()
				}
			}(g)
		}
		close(start)
		wg.Wait()

		if c.State() != BothClosed {
			t.Fatalf("第 %d 轮：最终状态必须为 BothClosed，实际 %s", round, c.State())
		}
		for s := range observed {
			if s != Open && s != ReadClosed && s != WriteClosed && s != BothClosed {
				t.Fatalf("第 %d 轮：观测到非法状态 %s", round, s)
			}
		}
		// 每个 goroutine 都观测到了某个状态，计数总和等于 goroutine 数。
		total := 0
		for _, n := range observed {
			total += n
		}
		if total != goroutines {
			t.Fatalf("第 %d 轮：状态观测总数应为 %d，实际 %d", round, goroutines, total)
		}
		for err := range errs {
			if !errors.Is(err, model.ErrClosed) && !errors.Is(err, model.ErrBadOption) {
				t.Fatalf("第 %d 轮：并发关闭出现意外错误 %v", round, err)
			}
		}
		if c.Stats().DroppedWrites != 0 {
			t.Fatalf("第 %d 轮：并发关闭不得产生静默丢弃", round)
		}
	}
}

// 验收：内存 8MB 以内——有界缓冲下，缓冲被打满后继续写只增加计数、
// 不增长堆内存；整个连接的堆增量远低于 8MB 上限。
func TestMemoryWithinBudget(t *testing.T) {
	const bufBytes = 1 << 20 // 1MiB 缓冲
	c := NewConn(bufBytes)
	runtime.GC()
	var m0, m1 runtime.MemStats
	runtime.ReadMemStats(&m0)

	// 打满缓冲。
	chunk := make([]byte, 1024)
	full := 0
	for {
		if _, err := c.Write(chunk); err != nil {
			if !errors.Is(err, model.ErrFull) {
				t.Fatalf("容量上限应报 ErrFull：%v", err)
			}
			break
		}
		full++
	}
	// 打满后再写 2000 次，全部拒绝，不允许为拒绝的数据分配内存。
	rejected := 0
	for i := 0; i < 2000; i++ {
		if _, err := c.Write(chunk); err != nil {
			rejected++
		}
	}
	runtime.ReadMemStats(&m1)

	st := c.Stats()
	if st.QueuedBytes > bufBytes {
		t.Fatalf("缓冲超预算：%d > %d", st.QueuedBytes, bufBytes)
	}
	if rejected != 2000 || st.RejectedWrites < 2000 {
		t.Fatalf("打满后 2000 次写应全部被拒绝，rejected=%d stats=%+v", rejected, st)
	}
	if st.DroppedWrites != 0 {
		t.Fatalf("静默丢弃必须为 0，实际 %d", st.DroppedWrites)
	}
	delta := int64(m1.HeapAlloc) - int64(m0.HeapAlloc)
	if delta < 0 {
		delta = 0
	}
	const limit = int64(8 << 20)
	if delta > limit {
		t.Fatalf("堆增量 %d 字节超过 8MB 上限", delta)
	}
}

// 并发读写与关闭竞争：-race 下跑通，且任何时刻成功写入的数据要么
// 留在缓冲、要么被读走，静默丢弃始终为 0。
func TestConcurrentReadWriteClose(t *testing.T) {
	c := NewConn(DefaultBufBytes)
	var wg sync.WaitGroup
	stop := make(chan struct{})
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			p := make([]byte, 64)
			for {
				select {
				case <-stop:
					return
				default:
					_, _ = c.Write(p)
				}
			}
		}()
	}
	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					_, _ = c.Read()
				}
			}
		}()
	}
	for k := 0; k < 100; k++ {
		switch k % 3 {
		case 0:
			_ = c.Close()
		case 1:
			_ = c.CloseWrite()
		case 2:
			_ = c.CloseRead()
		}
		runtime.Gosched()
	}
	close(stop)
	wg.Wait()
	if c.State() != BothClosed {
		t.Fatalf("结束时应为 BothClosed，实际 %s", c.State())
	}
	if c.Stats().DroppedWrites != 0 {
		t.Fatal("并发竞争下不得出现静默丢弃")
	}
}
