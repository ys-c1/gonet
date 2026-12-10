package nscheck

import (
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
)

// TestConcurrentProvisionDetectionConsistent 对应验收口径
// “并发启动时检测一致”：
//  1. 64 个 goroutine 栅栏后并发 Provision，全部成功且 ID 不重复；
//  2. 启动过程中持续有读者并发 Audit，每个快照都必须是隔离的；
//  3. 启动结束后 32 个 goroutine 并发审计同一稳定集合，Canonical 逐字一致。
//
// 用 `go test -race` 运行本测试可同时验证无数据竞争。
func TestConcurrentProvisionDetectionConsistent(t *testing.T) {
	const workers = 64
	const auditors = 32

	m := NewManager()
	start := make(chan struct{})
	var wg sync.WaitGroup
	var provisionFail atomic.Int64

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			<-start
			if _, err := m.Provision(fmt.Sprintf("c-%03d", w)); err != nil {
				provisionFail.Add(1)
				t.Errorf("并发 Provision c-%03d 失败：%v", w, err)
			}
		}(w)
	}

	// 启动期间的并发检测读者：任何时刻的快照都必须零共享。
	stop := make(chan struct{})
	var readerWg sync.WaitGroup
	var dirtySnapshots atomic.Int64
	var readerAudits atomic.Int64
	for r := 0; r < 4; r++ {
		readerWg.Add(1)
		go func() {
			defer readerWg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				rep := m.Audit()
				readerAudits.Add(1)
				if !rep.Isolated {
					dirtySnapshots.Add(1)
					t.Errorf("启动过程中出现非隔离快照：%s", rep.Canonical())
					return
				}
			}
		}()
	}

	close(start)
	wg.Wait()
	close(stop)
	readerWg.Wait()

	if provisionFail.Load() != 0 {
		t.Fatalf("有 %d 个并发 Provision 失败", provisionFail.Load())
	}
	if dirtySnapshots.Load() != 0 {
		t.Fatalf("启动期间出现 %d 个非隔离快照", dirtySnapshots.Load())
	}
	if m.Len() != workers {
		t.Fatalf("并发启动后 Len=%d，期望 %d", m.Len(), workers)
	}
	if st := m.Stats(); st.Provisions != workers || st.Rejections != 0 {
		t.Fatalf("计数异常：%+v", st)
	}

	// 稳定态并发审计：所有结论必须逐字一致。
	can := make(chan string, auditors)
	var auditWg sync.WaitGroup
	for r := 0; r < auditors; r++ {
		auditWg.Add(1)
		go func() {
			defer auditWg.Done()
			rep := m.Audit()
			if !rep.Isolated {
				t.Errorf("稳定态审计非隔离：%s", rep.Canonical())
			}
			can <- rep.Canonical()
		}()
	}
	auditWg.Wait()
	close(can)

	want := <-can
	for got := range can {
		if got != want {
			t.Fatalf("并发检测结果不一致：\nwant=%s\ngot =%s", want, got)
		}
	}

	// 再用纯函数对排序快照做一次独立全量校验。
	if rep := Audit(m.Snapshot()); !rep.Isolated || rep.Total != workers {
		t.Fatalf("独立审计异常：%s", rep.Canonical())
	}
	t.Logf("并发启动 %d 容器；启动期读者审计 %d 次全部干净；%d 路稳定审计结论一致",
		workers, readerAudits.Load(), auditors)
}

// TestConcurrentAuditPureFunction 纯函数 Audit 本身可被大量 goroutine
// 并发调用，结论相同且无竞争（配合 -race）。
func TestConcurrentAuditPureFunction(t *testing.T) {
	topo := incidentTopology()
	want := Audit(topo).Canonical()
	const g = 16
	const per = 200
	var wg sync.WaitGroup
	var mismatches atomic.Int64
	for i := 0; i < g; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < per; j++ {
				if Audit(topo).Canonical() != want {
					mismatches.Add(1)
					return
				}
			}
		}()
	}
	wg.Wait()
	if mismatches.Load() != 0 {
		t.Fatal("并发纯审计出现不一致结论")
	}
}
