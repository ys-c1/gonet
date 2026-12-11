package keepalive

import (
	"math/rand"
	"sync"
	"testing"
	"unsafe"

	"gonet/internal/model"
)

func TestShouldClose(t *testing.T) {
	ps := []Probe{{RTT: 10}, {Lost: true}, {RTT: 12}, {Lost: true}, {Lost: true}}
	if ConsecutiveLoss(ps) != 2 {
		t.Fatalf("最长连续丢失应为 2：%d", ConsecutiveLoss(ps))
	}
	if ShouldClose(ps, 3) {
		t.Fatal("未达阈值不应断开")
	}
	if !ShouldClose(ps, 2) {
		t.Fatal("达到阈值应断开")
	}
	if FalseKillRisk(ps) != 2 {
		t.Fatalf("单次丢失起点应为 2：%d", FalseKillRisk(ps))
	}
}

// 长跑连接：历史里出现过一次连续丢失，之后长期正常，不能被历史最长段误杀。
func TestLongRunRecoversAfterLossBurst(t *testing.T) {
	ps := make([]Probe, 0, 5000)
	for i := 0; i < 5; i++ {
		ps = append(ps, Probe{Lost: true})
	}
	for i := 0; i < 4995; i++ {
		ps = append(ps, Probe{RTT: 10})
	}
	if ShouldClose(ps, 5) {
		t.Fatal("历史连续丢失已结束，不应断开")
	}
	if TrailingLoss(ps) != 0 {
		t.Fatalf("末尾连续丢失应为 0：%d", TrailingLoss(ps))
	}
}

// 边界：恰好等于阈值断开，阈值减一不断开，成功一次立即清零。
func TestThresholdBoundary(t *testing.T) {
	for _, tc := range []struct {
		name      string
		lost      int
		threshold int
		want      bool
	}{
		{"恰好等于阈值", 5, 5, true},
		{"低于阈值一次", 4, 5, false},
		{"高于阈值", 6, 5, true},
		{"成攻打断连续段", 4, 5, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var ps []Probe
			if tc.name == "成攻打断连续段" {
				ps = append(ps, Probe{Lost: true}, Probe{Lost: true}, Probe{Lost: true}, Probe{Lost: true})
				ps = append(ps, Probe{RTT: 1})
				ps = append(ps, Probe{Lost: true}, Probe{Lost: true}, Probe{Lost: true})
				if got := ShouldClose(ps, tc.threshold); got {
					t.Fatalf("成功探测后末尾连续丢失为 3，不应断开")
				}
				return
			}
			for i := 0; i < tc.lost; i++ {
				ps = append(ps, Probe{Lost: true})
			}
			if got := ShouldClose(ps, tc.threshold); got != tc.want {
				t.Fatalf("连续丢失 %d，阈值 %d：got %v want %v", tc.lost, tc.threshold, got, tc.want)
			}
		})
	}
}

// 1200 条长跑连接各出现一次偶发丢包，阈值 5 时误杀必须为 0。
func TestNoFalseKillAcrossLongRunConnections(t *testing.T) {
	r := rand.New(rand.NewSource(1))
	const conns = 1200
	reg, err := NewRegistry(conns, Default())
	if err != nil {
		t.Fatal(err)
	}
	closedAny := 0
	for id := 0; id < conns; id++ {
		for i := 0; i < 2000; i++ {
			closed, err := reg.Record(id, r.Intn(1000) == 0) // 0.1% 的偶发单次丢失
			if err != nil {
				t.Fatal(err)
			}
			if closed {
				closedAny++
				break
			}
		}
	}
	if closedAny != 0 || reg.ClosedCount() != 0 {
		t.Fatalf("单次偶发丢包不应误杀：closedAny=%d ClosedCount=%d", closedAny, reg.ClosedCount())
	}
}

// 探测参数：默认配置满足 15 秒发现预算，且阈值 1 被视为非法配置。
func TestDetectionBudget(t *testing.T) {
	c := Default()
	if err := Validate(c); err != nil {
		t.Fatal(err)
	}
	if got := DetectionMS(c); got != 12000 {
		t.Fatalf("默认发现时间应为 12000ms：%d", got)
	}
	if DetectionMS(c) > DetectionBudgetMS {
		t.Fatalf("发现时间 %dms 超过预算 %dms", DetectionMS(c), DetectionBudgetMS)
	}

	// 故障发生在一个成功探测之后：第 1 次丢失在 2s 发出、4s 确认，
	// 第 5 次丢失在 10s 发出、12s 确认，总耗时与 DetectionMS 一致。
	var det *Detector
	var err error
	if det, err = NewDetector(c); err != nil {
		t.Fatal(err)
	}
	if det.Record(false) {
		t.Fatal("成功探测不应断开")
	}
	now := 0
	for i := 0; i < c.Threshold; i++ {
		now += c.IntervalMS
		shouldClose := det.Record(true)
		confirmedAt := now + c.TimeoutMS
		if i < c.Threshold-1 && shouldClose {
			t.Fatalf("第 %d 次连续丢失就断开", i+1)
		}
		if i == c.Threshold-1 {
			if !shouldClose {
				t.Fatal("达到阈值应断开")
			}
			if confirmedAt > DetectionBudgetMS {
				t.Fatalf("故障在 %dms 才确认，超过 15s", confirmedAt)
			}
			if confirmedAt != DetectionMS(c) {
				t.Fatalf("实测确认时间 %dms 与公式 %dms 不一致", confirmedAt, DetectionMS(c))
			}
		}
	}

	if err := Validate(Config{IntervalMS: 1000, TimeoutMS: 1000, Threshold: 1}); err != model.ErrBadOption {
		t.Fatalf("阈值 1 应被拒绝：%v", err)
	}
	if err := Validate(Config{IntervalMS: 3000, TimeoutMS: 3000, Threshold: 5}); err != model.ErrBadOption {
		t.Fatalf("17s 发现时间应被拒绝：%v", err)
	}
	if err := Validate(Config{IntervalMS: 1000, TimeoutMS: 2000, Threshold: 5}); err != model.ErrBadOption {
		t.Fatalf("超时大于间隔应被拒绝：%v", err)
	}
}

// 探测开销低于带宽 1%，内存不超过 8 MiB。
func TestBudget(t *testing.T) {
	c := Default()
	if got := Overhead(c, 1<<20); got >= OverheadLimit {
		t.Fatalf("1MiB/s 链路下开销 %.6f 应低于 1%%", got)
	}
	if got := Overhead(c, 0); got <= 1 {
		t.Fatalf("链路速率未知时应返回 +Inf：%v", got)
	}
	if got := MemoryBytes(1200); got != 1200*StateBytes || got > MemoryBudgetBytes {
		t.Fatalf("1200 条连接状态内存异常：%d", got)
	}
	if MaxConns() != MemoryBudgetBytes/StateBytes || MaxConns() < 1200 {
		t.Fatalf("8MiB 预算应至少容纳 1200 条连接：%d", MaxConns())
	}
	if _, err := NewRegistry(MaxConns()+1, c); err != model.ErrFull {
		t.Fatalf("超预算应返回 ErrFull：%v", err)
	}
	if err := Check(c, 1<<20, 1200); err != nil {
		t.Fatalf("默认配置应通过验收：%v", err)
	}
	if err := Check(c, 100, 1200); err == nil {
		t.Fatal("100B/s 链路下开销超 1%%，应拒绝")
	}
}

func TestDetectorRecoveryAndStats(t *testing.T) {
	c := Config{IntervalMS: 1000, TimeoutMS: 500, Threshold: 3}
	d, err := NewDetector(c)
	if err != nil {
		t.Fatal(err)
	}
	d.Record(true)
	d.Record(true)
	if d.Record(false) {
		t.Fatal("成功探测后不应断开")
	}
	if d.Streak() != 0 || d.Closed() {
		t.Fatalf("成功探测应清零：streak=%d closed=%v", d.Streak(), d.Closed())
	}
	d.Record(true)
	d.Record(true)
	if d.Record(true) != true {
		t.Fatal("再次达到阈值应断开")
	}
	d.Record(false)
	if !d.Closed() {
		t.Fatal("断开后不应被成功探测重新打开")
	}
	if p, l := d.Stats(); p != 7 || l != 5 {
		t.Fatalf("统计不对：probes=%d lost=%d", p, l)
	}
}

// 并发探测：所有协程观测到的失败数一致，恰好阈值的边界不退化。
func TestConcurrentDetectorConsistency(t *testing.T) {
	c := Config{IntervalMS: 1000, TimeoutMS: 500, Threshold: 5}
	d, err := NewDetector(c)
	if err != nil {
		t.Fatal(err)
	}
	const workers, perWorker = 64, 100
	var wg sync.WaitGroup
	results := make([]bool, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < perWorker; i++ {
				if d.RecordLoss() {
					results[w] = true
				}
			}
		}(w)
	}
	wg.Wait()
	for w, closed := range results {
		if !closed {
			t.Fatalf("worker %d 未观测到断开", w)
		}
	}
	if p, l := d.Stats(); p != workers*perWorker || l != workers*perWorker {
		t.Fatalf("并发记账丢更新：probes=%d lost=%d", p, l)
	}
}

func TestConcurrentRegistryConsistency(t *testing.T) {
	const conns = 1200
	reg, err := NewRegistry(conns, Default())
	if err != nil {
		t.Fatal(err)
	}
	const perConn = 7
	var wg sync.WaitGroup
	for id := 0; id < conns; id++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < perConn; i++ {
				if _, err := reg.Record(id, true); err != nil {
					t.Errorf("conn %d: %v", id, err)
					return
				}
			}
		}(id)
	}
	wg.Wait()
	if got := reg.LostTotal(); got != conns*perConn {
		t.Fatalf("累计丢失应为 %d：%d", conns*perConn, got)
	}
	if got := reg.ClosedCount(); got != conns {
		t.Fatalf("阈值 5、丢失 7 次，应全部断开：%d", got)
	}
	lost, err := reg.Lost(conns - 1)
	if err != nil || lost != perConn {
		t.Fatalf("单连接计数不对：%d %v", lost, err)
	}
	if _, err := reg.Record(conns, false); err != model.ErrNotFound {
		t.Fatalf("越界连接应返回 ErrNotFound：%v", err)
	}
}

// Registry 边界：丢失阈值减一不断开，恰好等于阈值断开。
func TestRegistryBoundary(t *testing.T) {
	reg, err := NewRegistry(1, Default())
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 4; i++ {
		if closed, _ := reg.Record(0, true); closed {
			t.Fatalf("第 %d 次丢失不应断开", i+1)
		}
	}
	if closed, _ := reg.Record(0, false); closed {
		t.Fatal("成功探测不应断开")
	}
	for i := 0; i < 4; i++ {
		reg.Record(0, true)
	}
	if closed, _ := reg.Record(0, true); !closed {
		t.Fatal("恰好第 5 次连续丢失应断开")
	}
}

// 内存预算依赖 connState 的实际大小，防止加字段后口径失效。
func TestStateBytesMatchesStruct(t *testing.T) {
	var s connState
	if got := int(unsafe.Sizeof(s)); got != StateBytes {
		t.Fatalf("connState 实际占 %d 字节，StateBytes 应同步更新", got)
	}
}
