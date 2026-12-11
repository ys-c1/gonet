package retransmit

import (
	"sync"
	"testing"

	"gonet/internal/model"
)

func TestQueueAddAckPoll(t *testing.T) {
	q := NewQueue(8)
	if err := q.Add(Seg{Seq: 1, SentAt: 0}); err != nil {
		t.Fatal(err)
	}
	if err := q.Add(Seg{Seq: 2, SentAt: 90}); err != nil {
		t.Fatal(err)
	}
	if err := q.Add(Seg{Seq: 1, SentAt: 5}); err != model.ErrConflict {
		t.Fatalf("重复序号应报 ErrConflict：%v", err)
	}

	// 纯函数 Due 保持无副作用
	due := Due(q.Snapshot(), 100, 50)
	if len(due) != 1 || due[0] != 1 {
		t.Fatalf("Due 结果不对：%v", due)
	}
	if q.Len() != 2 {
		t.Fatal("Due 不应修改队列")
	}

	// Poll 原子取走超时段并递增 Tries、刷新 SentAt
	got := q.Poll(100, 50)
	if len(got) != 1 || got[0].Seq != 1 || got[0].Tries != 1 || got[0].SentAt != 100 {
		t.Fatalf("Poll 结果不对：%+v", got)
	}
	// 同一时刻再 Poll，SentAt 已刷新，不会重复取到
	if again := q.Poll(100, 50); len(again) != 0 {
		t.Fatalf("刷新后不应重复超时：%+v", again)
	}

	// Ack 返回是否曾重传，供 Karn 判定
	if _, retx, ok := q.Ack(1); !ok || !retx {
		t.Fatalf("段 1 应存在且标记为重传过：ok=%v retx=%v", ok, retx)
	}
	if _, _, ok := q.Ack(1); ok {
		t.Fatal("重复 Ack 不应再命中")
	}
}

func TestQueueCapacity(t *testing.T) {
	q := NewQueue(2)
	if err := q.Add(Seg{Seq: 1}); err != nil {
		t.Fatal(err)
	}
	if err := q.Add(Seg{Seq: 2}); err != nil {
		t.Fatal(err)
	}
	if err := q.Add(Seg{Seq: 3}); err != model.ErrFull {
		t.Fatalf("队列满应报 ErrFull：%v", err)
	}
}

// TestPollConcurrentCountedOnce 验证并发传输下重传数一致：
// N 个 goroutine 同时 Poll 同一批超时段，每段只被计数一次。
func TestPollConcurrentCountedOnce(t *testing.T) {
	const nSegs = 500
	q := NewQueue(0)
	for i := 0; i < nSegs; i++ {
		if err := q.Add(Seg{Seq: i, SentAt: 0}); err != nil {
			t.Fatal(err)
		}
	}

	const workers = 16
	var wg sync.WaitGroup
	var mu sync.Mutex
	counts := make(map[int]int)
	start := make(chan struct{})
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for _, s := range q.Poll(1000, 50) {
				mu.Lock()
				counts[s.Seq]++
				mu.Unlock()
			}
		}()
	}
	close(start)
	wg.Wait()

	if len(counts) != nSegs {
		t.Fatalf("应有 %d 段各超时一次，实际 %d 段", nSegs, len(counts))
	}
	for seq, c := range counts {
		if c != 1 {
			t.Fatalf("段 %d 被并发重复计数 %d 次", seq, c)
		}
	}
	snap := q.Snapshot()
	for _, s := range snap {
		if s.Tries != 1 || s.SentAt != 1000 {
			t.Fatalf("段 %d 状态不对：%+v", s.Seq, s)
		}
	}
}
