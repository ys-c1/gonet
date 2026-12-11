package nagle

import (
	"math/rand"
	"sync"
	"testing"
)

// 合并前后发送字节守恒：入口字节 == 发出字节 + 缓冲字节。
func TestCoalesceByteConservation(t *testing.T) {
	c, err := NewCoalescer(1460)
	if err != nil {
		t.Fatal(err)
	}
	rng := rand.New(rand.NewSource(1))
	var want int64
	for i := 0; i < 12000; i++ {
		s := 1 + rng.Intn(1460)
		c.Send(s)
		want += int64(s)
	}
	bytes, _, buffered := c.Stats()
	if bytes != want {
		t.Fatalf("入口字节不对：got %d want %d", bytes, want)
	}
	if c.SentBytes()+int64(buffered) != want {
		t.Fatalf("字节不守恒：sent %d + buf %d != %d", c.SentBytes(), buffered, want)
	}
	c.Flush()
	bytes, pkts, buffered := c.Stats()
	if buffered != 0 || c.SentBytes() != want {
		t.Fatalf("Flush 后应全部发出：sent %d want %d buf %d", c.SentBytes(), want, buffered)
	}
	if pkts <= 0 {
		t.Fatal("应有报文发出")
	}
}

// 报表误差：统计字节与实际送入字节一致，误差为 0（验收线 2%）。
func TestCoalesceReportAccuracy(t *testing.T) {
	c, _ := NewCoalescer(1460)
	sizes := []int{64, 128, 256, 512, 1024, 1460, 300, 900}
	var want int64
	for _, s := range sizes {
		c.Send(s)
		want += int64(s)
	}
	c.Flush()
	got := c.SentBytes()
	if got != want {
		t.Fatalf("报表字节 %d 与实际 %d 不符", got, want)
	}
}

// 合并后报文数应显著下降（验收口径：每秒报文 < 4000）。
func TestCoalescePacketReduction(t *testing.T) {
	c, _ := NewCoalescer(1460)
	for i := 0; i < 12000; i++ {
		c.Send(320) // 平均小包
	}
	c.Flush()
	_, pkts, _ := c.Stats()
	if pkts >= 4000 {
		t.Fatalf("合并后报文数应 < 4000：%d", pkts)
	}
	if pkts >= 12000/4 {
		t.Fatalf("合并应把报文数压到 1/4 以下：%d", pkts)
	}
}

// 并发发送观测到的字节数一致。
func TestCoalesceConcurrent(t *testing.T) {
	c, _ := NewCoalescer(1460)
	const workers = 8
	const per = 5000
	const size = 200
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < per; i++ {
				c.Send(size)
			}
		}()
	}
	wg.Wait()
	c.Flush()
	want := int64(workers * per * size)
	bytes, _, _ := c.Stats()
	if bytes != want || c.SentBytes() != want {
		t.Fatalf("并发下字节不一致：bytes %d sent %d want %d", bytes, c.SentBytes(), want)
	}
}

// 边界：阈值取 1 时每字节一个报文；取 1460 时恰好填满即发出。
func TestCoalesceThresholdBoundaries(t *testing.T) {
	// mss = 1：每个字节独立成包，无合并空间。
	c1, err := NewCoalescer(1)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 100; i++ {
		c1.Send(1)
	}
	bytes, pkts, buf := c1.Stats()
	if bytes != 100 || pkts != 100 || buf != 0 {
		t.Fatalf("mss=1 应每字节一包：bytes %d pkts %d buf %d", bytes, pkts, buf)
	}

	// mss = 1460：一个 1460 字节包恰好填满，立即发出，不留缓冲。
	c2, err := NewCoalescer(1460)
	if err != nil {
		t.Fatal(err)
	}
	c2.Send(1460)
	bytes, pkts, buf = c2.Stats()
	if bytes != 1460 || pkts != 1 || buf != 0 {
		t.Fatalf("mss=1460 边界：bytes %d pkts %d buf %d", bytes, pkts, buf)
	}
	// 1459 不触发发送，留缓冲；再补 1 字节凑满发出。
	c2.Send(1459)
	_, pkts, buf = c2.Stats()
	if pkts != 1 || buf != 1459 {
		t.Fatalf("1459 应留在缓冲：pkts %d buf %d", pkts, buf)
	}
	c2.Send(1)
	_, pkts, buf = c2.Stats()
	if pkts != 2 || buf != 0 {
		t.Fatalf("补 1 字节应凑满发出：pkts %d buf %d", pkts, buf)
	}
	if c2.SentBytes() != 1460+1460 {
		t.Fatalf("发出字节应为 2920：%d", c2.SentBytes())
	}
}

// 非法阈值与非法包长。
func TestCoalesceBadInput(t *testing.T) {
	if _, err := NewCoalescer(0); err == nil {
		t.Fatal("mss=0 应报错")
	}
	if _, err := NewCoalescer(-1); err == nil {
		t.Fatal("mss<0 应报错")
	}
	c, _ := NewCoalescer(1460)
	c.Send(0)
	c.Send(-5)
	bytes, pkts, _ := c.Stats()
	if bytes != 0 || pkts != 0 {
		t.Fatalf("非法包长不应计入：bytes %d pkts %d", bytes, pkts)
	}
}
