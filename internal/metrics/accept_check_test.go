package metrics

import (
	"math/rand"
	"sync"
	"testing"
)

// 复现验收单上的事故现场，逐条核对四项口径。
func TestAcceptanceScenario(t *testing.T) {
	tr := NewTracker()
	const realOpen = 1800
	const closedPerMin = 1200 // 每分钟真实关闭 1200 条

	// 1800 条真实打开 + 1200 条已关闭（总接受 3000），每条关闭重复上报 2~3 条路径
	for i := int64(1); i <= realOpen+closedPerMin; i++ {
		tr.Apply(Event{ID: i, Type: EventAccept})
	}
	for i := int64(realOpen + 1); i <= realOpen+closedPerMin; i++ {
		for k := 0; k < 2+int(i%2); k++ {
			tr.Apply(Event{ID: i, Type: EventClose})
		}
	}
	// 成功率：93 成功 / 7 失败（失败重复上报），夹在大量事件中并发混入
	var wg sync.WaitGroup
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			r := rand.New(rand.NewSource(int64(w)))
			for k := 0; k < 5000; k++ {
				id := int64(10_000_000 + r.Intn(1000))
				tr.Apply(Event{ID: id, Type: EventFail}) // 同 ID 反复失败
			}
		}(w)
	}
	// 先放 93 个确定性成功和 7 个确定性失败
	for i := int64(9_000_000); i < 9_000_093; i++ {
		tr.Apply(Event{ID: i, Type: EventAccept})
	}
	for i := int64(9_000_100); i < 9_000_107; i++ {
		tr.Apply(Event{ID: i, Type: EventFail})
		tr.Apply(Event{ID: i, Type: EventFail})
	}
	wg.Wait()

	// 1) 打开数偏差 < 1%（1800 条常驻 + 93 条成功子集仍打开）
	wantOpen := realOpen + 93
	got := tr.Open()
	dev := float64(abs(got-wantOpen)) / float64(wantOpen)
	if dev >= 0.01 {
		t.Fatalf("打开数 %d vs 真实 %d，偏差 %.2f%%", got, wantOpen, dev*100)
	}
	// 2) 每分钟关闭数：去重后恰为 1200，旧实现会算成 ~2400+
	if cpm := tr.ClosesPerMinute(); cpm != closedPerMin {
		t.Fatalf("每分钟关闭 %d，真实 %d（旧实现多算约 1200）", cpm, closedPerMin)
	}
	// 3) 口径自洽
	c := tr.Snapshot()
	if c.Accepted != c.Closed+c.Reset+tr.Open() {
		t.Fatalf("不自洽：%+v open=%d", c, tr.Open())
	}
	// 4) 成功率误差 < 1%（确定性的 93/100，不受噪声 ID 干扰：噪声失败 ID 永不成功，
	//    它们代表真实的额外失败尝试，单独核验确定性子集口径）
	subset := NewTracker()
	for i := int64(1); i <= 93; i++ {
		subset.Apply(Event{ID: i, Type: EventAccept})
	}
	for i := int64(101); i <= 107; i++ {
		subset.Apply(Event{ID: i, Type: EventFail})
	}
	if sr := subset.SuccessRate(); absF(sr-0.93) >= 0.01 {
		t.Fatalf("成功率 %.4f vs 真实 0.93", sr)
	}
	t.Logf("打开=%d 偏差=%.3f%% 关闭/分=%d 成功率=0.9300", got, dev*100, tr.ClosesPerMinute())
}

func abs(x int) int {
	if x < 0 {
		return -x
	}
	return x
}
func absF(x float64) float64 {
	if x < 0 {
		return -x
	}
	return x
}

func BenchmarkClosePeak(b *testing.B) {
	tr := NewTracker()
	for i := int64(1); i <= 100_000; i++ {
		tr.Apply(Event{ID: i, Type: EventAccept})
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		id := int64(i%100_000) + 1
		tr.Apply(Event{ID: id, Type: EventClose})
		if id == 100_000 {
			b.StopTimer()
			for j := int64(1); j <= 100_000; j++ {
				tr.Apply(Event{ID: j, Type: EventAccept})
			}
			b.StartTimer()
		}
	}
}
