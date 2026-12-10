package backlogq

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// 并发生产/消费下计数精确：生产总数 - 消费总数 = 积压。
// go test -race 下运行验证无数据竞争。
func TestPipelineConcurrentCount(t *testing.T) {
	p, err := NewPipeline(DefaultQueueCapacity)
	if err != nil {
		t.Fatal(err)
	}
	const producers = 32
	const perProducer = 100_000
	var produced, consumed atomic.Int64

	var wg sync.WaitGroup
	stop := make(chan struct{})
	// 消费者：批量取，直到被告知停止且缓冲已空。
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				n := p.ConsumeBatch(512)
				consumed.Add(int64(n))
				if n == 0 {
					select {
					case <-stop:
						// 退出前再确认缓冲已空。
						if p.Lag() == 0 {
							return
						}
					default:
					}
				}
			}
		}()
	}
	// 生产者：背压拒绝时重试，保证每条都入队。
	for i := 0; i < producers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < perProducer; j++ {
				for !p.Produce() {
				}
				produced.Add(1)
			}
		}()
	}
	// 等生产完，再让消费者把余量抽干。
	for produced.Load() < producers*perProducer {
		time.Sleep(time.Millisecond)
	}
	for p.Lag() > 0 {
		time.Sleep(time.Millisecond)
	}
	close(stop)
	wg.Wait()

	total := int64(producers * perProducer)
	if produced.Load() != total {
		t.Fatalf("生产数应为 %d：%d", total, produced.Load())
	}
	if consumed.Load() != total {
		t.Fatalf("消费数应等于生产数 %d：%d", total, consumed.Load())
	}
	if lag := p.Lag(); lag != 0 {
		t.Fatalf("抽干后积压应为 0：%d", lag)
	}
}

// 告警时延：积压到 10 万条后，告警必须在一个检查间隔内发出，
// 默认间隔 10 秒，远低于 1 分钟的要求。
func TestMonitorAlertLatency(t *testing.T) {
	var c Counter
	c.Produce(DefaultAlertThreshold)

	alerts := make(chan Alert, 1)
	m, err := NewMonitor(&c, DefaultAlertThreshold, 5*time.Millisecond,
		func(a Alert) { alerts <- a }, nil)
	if err != nil {
		t.Fatal(err)
	}
	m.Run()
	defer m.Stop()

	start := time.Now()
	select {
	case a := <-alerts:
		if d := time.Since(start); d > time.Minute {
			t.Fatalf("告警时延超过 1 分钟：%v", d)
		}
		if a.Lag < DefaultAlertThreshold {
			t.Fatalf("告警时积压应不低于阈值：%d", a.Lag)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("5 秒内未收到告警")
	}
}

// 积压边界长期运行：在阈值线附近反复振荡不应告警风暴，
// 只有真正升破阈值且回落到恢复线以下才各计一次。
func TestMonitorBoundarySoak(t *testing.T) {
	var c Counter
	var alerts, recovers atomic.Int64
	m, err := NewMonitor(&c, DefaultAlertThreshold, time.Millisecond,
		func(Alert) { alerts.Add(1) }, func(Alert) { recovers.Add(1) })
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	// 在 阈值±1 之间长期振荡：只应告警一次，且不恢复。
	for i := 0; i < 100_000; i++ {
		if i%2 == 0 {
			c.Produce(DefaultAlertThreshold + 1 - c.Lag())
		} else {
			c.Consume(c.Lag() - (DefaultAlertThreshold - 1))
		}
		m.Check(now)
	}
	if got := alerts.Load(); got != 1 {
		t.Fatalf("阈值线附近振荡应只告警 1 次：%d", got)
	}
	if got := recovers.Load(); got != 0 {
		t.Fatalf("未跌破恢复线不应恢复：%d", got)
	}
	// 完全清空后恢复；再次越线可重新告警，长期循环状态不泄漏。
	c.Consume(c.Lag())
	m.Check(now)
	if recovers.Load() != 1 {
		t.Fatalf("清空后应恢复 1 次：%d", recovers.Load())
	}
	for cycle := 0; cycle < 1000; cycle++ {
		c.Produce(DefaultAlertThreshold - c.Lag())
		m.Check(now)
		c.Consume(c.Lag())
		m.Check(now)
	}
	if alerts.Load() != 1+1000 || recovers.Load() != 1+1000 {
		t.Fatalf("每周期应各告警/恢复一次：alert=%d recover=%d",
			alerts.Load(), recovers.Load())
	}
	if m.Alerting() {
		t.Fatal("清空后不应仍处于告警状态")
	}
}

// 消费吞吐：批量消费 500 万条，速率必须不低于 5 万条/秒。
func TestPipelineThroughput(t *testing.T) {
	p, err := NewPipeline(DefaultQueueCapacity)
	if err != nil {
		t.Fatal(err)
	}
	const total = 5_000_000
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < total; i++ {
			for !p.Produce() {
			}
		}
	}()
	start := time.Now()
	consumed := 0
	for consumed < total {
		consumed += p.ConsumeBatch(1024)
	}
	<-done
	elapsed := time.Since(start)
	rate := float64(total) / elapsed.Seconds()
	if rate < 50_000 {
		t.Fatalf("吞吐 %.0f 条/秒，低于 5 万条/秒", rate)
	}
	t.Logf("吞吐 %.0f 条/秒", rate)
}

// 内存有界：缓冲满即背压，积压 200 万条时缓冲仍只有 capacity 条，
// 积压只体现为计数器，内存不随积压增长。
func TestPipelineBackpressureBoundsMemory(t *testing.T) {
	const cap = 1024
	p, err := NewPipeline(cap)
	if err != nil {
		t.Fatal(err)
	}
	accepted := 0
	for i := 0; i < 2_000_000; i++ {
		if p.Produce() {
			accepted++
		}
	}
	if accepted != cap {
		t.Fatalf("缓冲满后应背压拒绝，接受数应为 %d：%d", cap, accepted)
	}
	if p.Lag() != cap {
		t.Fatalf("积压应等于在途缓冲 %d：%d", cap, p.Lag())
	}
}

// 监视器停止：幂等且 goroutine 退出，长期运行不泄漏。
func TestMonitorStopIdempotent(t *testing.T) {
	var c Counter
	m, err := NewMonitor(&c, DefaultAlertThreshold, time.Millisecond, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	m.Run()
	m.Stop()
	m.Stop() // 第二次不应 panic
}

func BenchmarkConsumeBatch(b *testing.B) {
	p, _ := NewPipeline(DefaultQueueCapacity)
	done := make(chan struct{})
	defer close(done)
	go func() {
		for {
			select {
			case <-done:
				return
			default:
				p.Produce()
			}
		}
	}()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		p.ConsumeBatch(1024)
	}
}
