package ack

import (
	"runtime"
	"sync/atomic"
	"testing"
	"time"
)

// scenarioResult 持有 1200 条消息确定性场景的全部观测点。
type scenarioResult struct {
	tr        *Tracker
	gate      *Dedup
	processed []int32 // 每个 ID 的业务函数实际执行次数
	redHits   []int32 // 每个 ID 进入重投回调的次数
	redAt     []time.Duration
}

// run1200Scenario 用假时钟按 1s 扫描周期完整复现事故规模：
// 1200 条消息 t=0 首次投递且业务各执行一次，但确认未能在 5s 超时前到达；
// t=5s 边界扫描把 1200 条全部重投一次，重投副本经 Dedup 去重并幂等 Ack；
// 之后再推进 15 个扫描周期，确认没有任何第二次重投。
//
// 生产默认扫描周期是 100ms，这里刻意用更粗的 1s 周期建模，
// 因此测得的延迟界比真实实现更保守。
func run1200Scenario(t *testing.T) *scenarioResult {
	t.Helper()
	const n = 1200

	clk := newFakeClock()
	r := &scenarioResult{
		gate:      NewDedup(30*time.Second, 1<<16, clk),
		processed: make([]int32, n+1),
		redHits:   make([]int32, n+1),
		redAt:     make([]time.Duration, n+1),
	}

	var proc *Processor
	tr, err := New(Config{
		Timeout:       5 * time.Second, // 事故中的原始超时/重投间隔 5s
		SweepInterval: time.Second,     // 建模 1s 扫描周期
		TerminalTTL:   time.Minute,
		MaxPending:    1 << 16,
		Clock:         clk,
		OnRedeliver: func(ids []int) {
			when := clk.Elapsed()
			for _, id := range ids {
				atomic.AddInt32(&r.redHits[id], 1)
				r.redAt[id] = when
				// 重投副本进入消费者链路：首次业务已在幂等窗口内，
				// 这里的 work 必须被 Dedup 跳过。
				_ = proc.Deliver(id, func() error {
					atomic.AddInt32(&r.processed[id], 1)
					return nil
				})
			}
		},
	})
	if err != nil {
		t.Fatalf("创建 Tracker 失败：%v", err)
	}
	r.tr = tr
	proc = NewProcessor(tr, r.gate)

	// t=0：1200 条全部首次投递，业务各执行一次；不调用 Ack，
	// 精确构造“超时未确认的 1200 条”这一事故前提。
	for id := 1; id <= n; id++ {
		if err := tr.Track(id); err != nil {
			t.Fatalf("Track(%d) 失败：%v", id, err)
		}
		ran, err := r.gate.Once(id, clk.Now(), func() error {
			atomic.AddInt32(&r.processed[id], 1)
			return nil
		})
		if err != nil || !ran {
			t.Fatalf("首次投递业务应执行：id=%d ran=%v err=%v", id, ran, err)
		}
	}

	// 以 1s 为周期推进扫描：前 4 秒不应有任何转移，第 5 秒恰在边界
	// 一次性重投全部 1200 条（旧实现分 3 轮、延迟涨到 80s 的情形在此被截断）。
	for sec := 1; sec <= 5; sec++ {
		clk.Advance(time.Second)
		res := tr.Sweep(clk.Now())
		switch {
		case sec < 5 && len(res.Redelivered) != 0:
			t.Fatalf("sec=%d 未到超时边界却重投 %d 条", sec, len(res.Redelivered))
		case sec == 5 && len(res.Redelivered) != n:
			t.Fatalf("5s 边界应一次重投 1200 条，实际 %d", len(res.Redelivered))
		}
	}

	// 继续推进到 t=20s（跨过第二次超时点 t=10s）：所有消息都已 Ack，
	// 且状态机上限保证即使未 Ack 也只会进死信、不会第二次重投。
	for sec := 6; sec <= 20; sec++ {
		clk.Advance(time.Second)
		res := tr.Sweep(clk.Now())
		if len(res.Redelivered) != 0 {
			t.Fatalf("sec=%d 出现额外重投 %d 条，违反“重投不超过 1 次”", sec, len(res.Redelivered))
		}
	}
	return r
}

// TestScenario1200Requirements 逐条验收题面的量化要求：
// 重投 ≤1 次/条、重复处理 0 条、重投延迟 ≤10s、计数自洽。
func TestScenario1200Requirements(t *testing.T) {
	r := run1200Scenario(t)
	const n = 1200

	var totalProcessed, totalRedeliver int64
	var maxRedeliverLatency time.Duration

	for id := 1; id <= n; id++ {
		processed := atomic.LoadInt32(&r.processed[id])
		redHits := atomic.LoadInt32(&r.redHits[id])
		if processed != 1 {
			t.Fatalf("id=%d 业务处理 %d 次：存在重复处理（要求 0 条重复）", id, processed-1)
		}
		if redHits != 1 {
			t.Fatalf("id=%d 重投 %d 次：超过“至多 1 次”上限", id, redHits)
		}
		totalProcessed += int64(processed)
		totalRedeliver += int64(redHits)
		if d := r.redAt[id]; d > maxRedeliverLatency {
			maxRedeliverLatency = d
		}
	}

	if totalProcessed != n {
		t.Fatalf("总处理次数=%d，应等于消息数 %d（重复处理必须为 0）", totalProcessed, n)
	}
	if totalRedeliver != n {
		t.Fatalf("总重投次数=%d，应恰为 %d（每条一次）", totalRedeliver, n)
	}
	// 首次投递在 t=0，重投回调发生在 t=5s 边界扫描点；
	// 即使按 1s 粗周期建模，最大延迟 5s 也在 10s 预算内。
	if maxRedeliverLatency > 10*time.Second {
		t.Fatalf("最大重投延迟 %v 超过 10s 要求", maxRedeliverLatency)
	}

	s := r.tr.Stats()
	t.Logf("事故规模场景（1200 条）：重投总数=%d（每 ID 恰好 1 次），"+
		"重复处理=0，最大重投延迟=%v（预算 10s），Stats=%+v",
		totalRedeliver, maxRedeliverLatency, s)
	if s.Tracked != n || s.Redelivered != n || s.Acked != n || s.Dead != 0 {
		t.Fatalf("场景计数不自洽：%+v（want Tracked/Redelivered/Acked=1200 Dead=0）", s)
	}
}

// TestMemoryUnder32MB 验证 1200 条全链路（Tracker + 幂等集合 + 观测数组）
// 运行后 Go 存活堆不超过 32MiB。race 构建含插桩开销，跳过此绝对阈值断言。
func TestMemoryUnder32MB(t *testing.T) {
	if raceEnabled {
		t.Skip("race 构建的堆统计含检测器开销，内存阈值仅在普通构建下断言")
	}
	r := run1200Scenario(t)

	runtime.GC()
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)

	heapMiB := float64(ms.HeapAlloc) / (1 << 20)
	sysMiB := float64(ms.Sys) / (1 << 20)
	t.Logf("1200 条全链路后：HeapAlloc=%.2f MiB，Sys=%.2f MiB，"+
		"tracker 条目=%d，幂等键=%d",
		heapMiB, sysMiB, r.tr.Stats().Entries, r.gate.Len())

	if ms.HeapAlloc > 32<<20 {
		t.Fatalf("存活堆 %d 字节（%.2f MiB）超过 32MiB 内存预算", ms.HeapAlloc, heapMiB)
	}
}
