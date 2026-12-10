package portmap

import (
	"sync"
	"sync/atomic"
	"testing"

	"gonet/internal/model"
)

// TestConcurrentSamePortExactlyOneWins 并发抢占同一端口：
// 互斥临界区保证恰好一次成功，其余全部 ErrConflict，且表中映射不被覆盖。
func TestConcurrentSamePortExactlyOneWins(t *testing.T) {
	tb := New()
	const n = 128
	start := make(chan struct{})
	var wg sync.WaitGroup
	var wins, conflicts, other atomic.Int64
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			err := tb.Add(Rule{HostPort: 8080, Container: 1000 + i, Proto: "tcp"})
			switch {
			case err == nil:
				wins.Add(1)
			case err == model.ErrConflict:
				conflicts.Add(1)
			default:
				other.Add(1)
			}
		}(i)
	}
	close(start)
	wg.Wait()

	if wins.Load() != 1 || conflicts.Load() != n-1 || other.Load() != 0 {
		t.Fatalf("并发抢占计数错误：wins=%d conflicts=%d other=%d", wins.Load(), conflicts.Load(), other.Load())
	}
	// 胜者是 1000..1127 中某一个容器端口；映射必须仍然可查且只有一条。
	got, ok := tb.Lookup("tcp", 8080)
	if !ok || got < 1000 || got >= 1000+n {
		t.Fatalf("冲突后映射异常：container=%d ok=%v", got, ok)
	}
}

// TestConcurrentDistinctPortsAndLookups 并发添加互不相同端口 + 并发查询：
// 全部成功、查询值正确，配合 -race 验证 RWMutex。
func TestConcurrentDistinctPortsAndLookups(t *testing.T) {
	tb := New()
	const workers = 16
	const per = 200
	var wg sync.WaitGroup
	var addFail atomic.Int64
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < per; i++ {
				port := w*per + i + 1
				if err := tb.Add(Rule{HostPort: port, Container: port + 10000, Proto: "tcp"}); err != nil {
					addFail.Add(1)
					return
				}
			}
		}(w)
	}
	// 读者与写者并发：已写入的端口查询必须自洽（允许读到尚未写入的未命中）。
	var readerWg sync.WaitGroup
	stop := make(chan struct{})
	var badLookup atomic.Int64
	for r := 0; r < 4; r++ {
		readerWg.Add(1)
		go func(r int) {
			defer readerWg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				// 查询区间内的端口：未写入时允许未命中；一旦命中，
				// 映射值必须始终是 port+10000（不同端口只写一次，不会被改）。
				port := 1 + (r*7)%(workers*per)
				p, ok := tb.Lookup("tcp", port)
				if ok && p != port+10000 {
					badLookup.Add(1)
					return
				}
			}
		}(r)
	}
	wg.Wait()
	close(stop)
	readerWg.Wait()

	if addFail.Load() != 0 {
		t.Fatal("并发添加出现失败")
	}
	if badLookup.Load() != 0 {
		t.Fatal("并发查询读到错误映射")
	}
	for port := 1; port <= workers*per; port++ {
		if p, ok := tb.Lookup("tcp", port); !ok || p != port+10000 {
			t.Fatalf("端口 %d 映射错误：%d %v", port, p, ok)
		}
	}
}

// TestConcurrentRemoveChurn 并发增删同一批端口，结束后状态自洽。
func TestConcurrentRemoveChurn(t *testing.T) {
	tb := New()
	const ports = 64
	for p := 1; p <= ports; p++ {
		if err := tb.Add(Rule{HostPort: p, Container: p, Proto: "udp"}); err != nil {
			t.Fatal(err)
		}
	}
	const rounds = 500
	var wg sync.WaitGroup
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < rounds; i++ {
				p := 1 + (w*rounds+i)%ports
				if err := tb.Remove("udp", p); err != nil && err != model.ErrNotFound {
					t.Errorf("Remove 意外错误：%v", err)
					return
				}
				if err := tb.Add(Rule{HostPort: p, Container: p + 1, Proto: "udp"}); err != nil && err != model.ErrConflict {
					t.Errorf("Add 意外错误：%v", err)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	// 每个端口最终都应有一条映射（要么原始的、要么 churn 中重新加回的）。
	for p := 1; p <= ports; p++ {
		if _, ok := tb.Lookup("udp", p); !ok {
			t.Fatalf("churn 后端口 %d 映射丢失", p)
		}
	}
}
