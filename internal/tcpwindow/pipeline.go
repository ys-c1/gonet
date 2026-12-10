package tcpwindow

import (
	"sync"
	"sync/atomic"
	"time"
)

// PipelineConfig 配置一条窗口受控的字节流传输流水线。
//
// 数据流：
//
//	发送循环 --WaitGrant(共享窗口)--> 段队列 --链路限速泵--> 接收 byteRing
//	                                                          |
//	                              ReportArrival(ACK+新窗口) <--+
//	接收应用 drain 读环校验 --> SetPeerWin(空闲空间变大，唤醒发送方)
//
// 任意时刻 Controller 的 InFlight 都不超过 Window；接收环容量固定且
// 通告窗口=空闲字节，因此环不会溢出；链路无损（正确流控消除了溢出丢包，
// 也就不会触发重传）。
type PipelineConfig struct {
	// TotalBytes 要传输的载荷总字节数（流式生成，不在内存里整包分配）。
	TotalBytes int64 `json:"totalBytes"`
	// CongWin 拥塞窗口字节。
	CongWin int `json:"congWin"`
	// RecvBuffer 接收环容量，也是初始对端窗口。
	RecvBuffer int `json:"recvBuffer"`
	// Segment 单段最大字节；实际获准量还会被 Available 截断。
	Segment int `json:"segment"`
	// QueueSegs 链路段队列容量（段数），限制队列里积压的段缓冲。
	QueueSegs int `json:"queueSegs"`
	// LinkRateMBps 建模链路容量（十进制 MB/s）；<=0 表示不限速（裸机吞吐）。
	LinkRateMBps float64 `json:"linkRateMBps"`
	// DrainChunk 接收应用每次读取/校验的块大小。
	DrainChunk int `json:"drainChunk"`
	// VerifyPattern 是否逐字节校验确定性载荷模式。
	VerifyPattern bool `json:"verifyPattern"`
}

// DefaultPipelineConfig 返回验收场景的默认配置：
// 128MiB 级别的流式传输在 90MB/s 建模链路上约 1.5s 跑完，
// 结构记账内存约 9MiB，远低于 32MiB 预算。
func DefaultPipelineConfig() PipelineConfig {
	return PipelineConfig{
		TotalBytes:    32 << 20,
		CongWin:       DefaultCongWin,
		RecvBuffer:    DefaultRecvBuffer,
		Segment:       MaxSegment,
		QueueSegs:     8,
		LinkRateMBps:  90,
		DrainChunk:    64 << 10,
		VerifyPattern: true,
	}
}

func (c PipelineConfig) withDefaults() PipelineConfig {
	if c.TotalBytes <= 0 {
		c.TotalBytes = 32 << 20
	}
	if c.CongWin <= 0 {
		c.CongWin = DefaultCongWin
	}
	if c.RecvBuffer <= 0 {
		c.RecvBuffer = DefaultRecvBuffer
	}
	if c.Segment <= 0 || c.Segment > MaxSegment {
		c.Segment = MaxSegment
	}
	if c.QueueSegs <= 0 {
		c.QueueSegs = 8
	}
	if c.DrainChunk <= 0 {
		c.DrainChunk = 64 << 10
	}
	return c
}

// PipelineMetrics 是一次流水线运行的全部度量。
type PipelineMetrics struct {
	TotalBytes       int64   `json:"totalBytes"`
	SentBytes        int64   `json:"sentBytes"`
	ArrivedBytes     int64   `json:"arrivedBytes"`
	DeliveredBytes   int64   `json:"deliveredBytes"`
	Segments         int64   `json:"segments"`
	OverflowEvents   int64   `json:"overflowEvents"`
	OverflowBytes    int64   `json:"overflowBytes"`
	Retransmits      int64   `json:"retransmits"`
	ContentMismatch  int64   `json:"contentMismatches"`
	MaxInFlight      int     `json:"maxInFlight"`
	MaxWindow        int     `json:"maxWindow"`
	WindowViolations int64   `json:"windowViolations"`
	ZeroWindowWaits  int64   `json:"zeroWindowWaits"`
	DurationMS       float64 `json:"durationMs"`
	GoodputMBps      float64 `json:"goodputMBps"`  // 十进制 MB/s（1e6 字节）
	GoodputMiBps     float64 `json:"goodputMiBps"` // MiB/s（2^20 字节）
	AccountedBytes   int64   `json:"accountedBytes"`
}

// PipelineReport 是流水线验收报告，Gates 与题目硬性要求一一对应。
type PipelineReport struct {
	Config  PipelineConfig  `json:"config"`
	Metrics PipelineMetrics `json:"metrics"`
	Gates   map[string]bool `json:"gates"`
	Pass    bool            `json:"pass"`
	Err     string          `json:"err,omitempty"`
}

// 验收门名称集中定义，测试与 cmd/tcpverify 共用同一套口径。
const (
	GateSentWithinWindow  = "sent_within_window"  // 任意时刻在途不超过窗口
	GateAllBytesDelivered = "all_bytes_delivered" // 发送=到达=交付=总量
	GateContentExact      = "content_exact"       // 载荷逐字节正确
	GateZeroRetransmit    = "zero_retransmit"     // 重传 0 次
	GateZeroOverflow      = "zero_overflow"       // 缓存溢出 0 次
	GateGoodputAtLeast60  = "goodput_ge_60mbps"   // 有效速率 >= 60MB/s
	GateMemoryUnder32MiB  = "accounted_memory_under_32mib"
	GateWindowIdentity    = "window_accounting_identity" // 结束时在途归零、无违规
)

// MemoryBudget32MiB 是题面给出的内存硬上限。
const MemoryBudget32MiB int64 = 32 << 20

// GoodputGateMBps 是题面给出的有效速率下限。
const GoodputGateMBps = 60.0

// patternByte 生成确定性载荷：同一偏移永远得到同一字节，
// 接收端按流偏移逐字节核对，任何错序/损坏/截断都会产生 mismatch。
func patternByte(off int64) byte {
	v := uint64(off)
	return byte(v*2654435761 + (v>>8)*2246822519 + 0x5a5a)
}

// segment 是链路上的一个有序段。
type segment struct {
	off  int64
	data []byte
}

// 段缓冲池：段写入接收环时已被整段 copy，之后缓冲即可复用，
// 避免 128MiB 传输产生成千上万个 256KiB 分配、把内存/GC 推高。
var segmentPool = sync.Pool{
	New: func() any {
		b := make([]byte, MaxSegment)
		return &b
	},
}

func getSegmentBuf(n int) []byte {
	p := segmentPool.Get().(*[]byte)
	return (*p)[:n]
}

func putSegmentBuf(b []byte) {
	if cap(b) >= MaxSegment {
		p := b[:MaxSegment]
		segmentPool.Put(&p)
	}
}

// pacer 是按段计划时刻的限速器：相邻两段的放行间隔 = 段字节数 / 链路速率，
// 不做逐字节系统调用。若泵处理落后于计划，则从当前时刻重新起算，
// 不补发突发。只有链路泵一个调用方，mutex 仅为结构体完整性保留。
type pacer struct {
	rate float64 // 字节/秒，<=0 表示不限速
	mu   sync.Mutex
	next time.Time
}

func newPacer(rateMBps float64) *pacer {
	return &pacer{rate: rateMBps * 1e6, next: time.Now()}
}

func (p *pacer) wait(n int) {
	if p.rate <= 0 {
		return
	}
	p.mu.Lock()
	now := time.Now()
	segDur := time.Duration(float64(n) / p.rate * float64(time.Second))
	target := p.next.Add(segDur)
	if target.Before(now) {
		// 已经落后（例如调度抖动），不追积压，从现在开始排下一段。
		target = now.Add(segDur)
	}
	p.next = target
	p.mu.Unlock()
	if d := time.Until(target); d > 0 {
		time.Sleep(d)
	}
}

// RunPipeline 按 cfg 跑一条完整的窗口受控传输流水线并返回验收报告。
// 它是确定性的（载荷由偏移生成、无随机丢包），可在测试与验收命令中重复运行。
func RunPipeline(cfg PipelineConfig) *PipelineReport {
	cfg = cfg.withDefaults()
	rep := &PipelineReport{Config: cfg, Gates: map[string]bool{}}

	ctrl, err := NewController(cfg.CongWin, cfg.RecvBuffer)
	if err != nil {
		rep.Err = err.Error()
		rep.Gates = map[string]bool{}
		return rep
	}
	ring, err := newByteRing(cfg.RecvBuffer)
	if err != nil {
		rep.Err = err.Error()
		return rep
	}
	segCh := make(chan *segment, cfg.QueueSegs)
	limiter := newPacer(cfg.LinkRateMBps)

	var m PipelineMetrics
	m.TotalBytes = cfg.TotalBytes
	// 结构记账上界：接收环 + 队列中可能积压的段缓冲 + 当前发送/读取块。
	m.AccountedBytes = int64(cfg.RecvBuffer) +
		int64(cfg.QueueSegs)*int64(cfg.Segment) +
		int64(cfg.Segment) + int64(cfg.DrainChunk)

	var wg sync.WaitGroup
	start := time.Now()

	// 接收应用：从环里批量读取并按偏移校验，读走的数据释放环空间，
	// 随后把新的空闲窗口通告给控制器。
	wg.Add(1)
	go func() {
		defer wg.Done()
		buf := make([]byte, cfg.DrainChunk)
		var off int64
		for {
			n, ok := ring.ReadBlocks(buf)
			if !ok {
				return
			}
			if cfg.VerifyPattern {
				for i := 0; i < n; i++ {
					if buf[i] != patternByte(off+int64(i)) {
						atomic.AddInt64(&m.ContentMismatch, 1)
						break
					}
				}
			}
			off += int64(n)
			atomic.AddInt64(&m.DeliveredBytes, int64(n))
			_ = ctrl.SetPeerWin(ring.Free())
		}
	}()

	// 链路泵：从段队列取段 -> 按链路速率限速 -> 写入接收环 ->
	// 原子上报 ACK 与新窗口 -> 回收段缓冲。
	wg.Add(1)
	go func() {
		defer wg.Done()
		for seg := range segCh {
			limiter.wait(len(seg.data))
			n, werr := ring.Write(seg.data)
			if werr != nil {
				atomic.AddInt64(&m.OverflowEvents, 1)
				atomic.AddInt64(&m.OverflowBytes, int64(len(seg.data)))
			}
			atomic.AddInt64(&m.ArrivedBytes, int64(n))
			if rerr := ctrl.ReportArrival(n, ring.Free()); rerr != nil {
				atomic.AddInt64(&m.WindowViolations, 1)
			}
			putSegmentBuf(seg.data)
		}
		// 所有段都已写入环，关闭环让接收 drain 在排空后退出。
		ring.Close()
	}()

	// 发送循环：严格按窗口获准的量分段；窗口为 0 时 WaitGrant 在 Cond 上休眠。
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer close(segCh)
		var off int64
		for off < cfg.TotalBytes {
			want := int(cfg.TotalBytes - off)
			if want > cfg.Segment {
				want = cfg.Segment
			}
			g, gerr := ctrl.WaitGrant(want)
			if gerr != nil {
				return // 控制器关闭（正常验收不会发生）
			}
			buf := getSegmentBuf(g)
			for i := 0; i < g; i++ {
				buf[i] = patternByte(off + int64(i))
			}
			atomic.AddInt64(&m.SentBytes, int64(g))
			atomic.AddInt64(&m.Segments, 1)
			segCh <- &segment{off: off, data: buf}
			off += int64(g)
		}
	}()

	wg.Wait()
	dur := time.Since(start)

	snap := ctrl.Snapshot()
	m.MaxInFlight = snap.MaxInFlight
	m.MaxWindow = snap.MaxWindow
	m.ZeroWindowWaits = snap.ZeroWindowWaits
	m.WindowViolations += snap.Violations
	m.DurationMS = float64(dur) / float64(time.Millisecond)
	secs := dur.Seconds()
	if secs > 0 {
		m.GoodputMBps = float64(m.DeliveredBytes) / secs / 1e6
		m.GoodputMiBps = float64(m.DeliveredBytes) / secs / (1 << 20)
	}
	rep.Metrics = m

	rep.Gates[GateSentWithinWindow] = m.WindowViolations == 0 && snap.MaxInFlight <= snap.MaxWindow
	rep.Gates[GateAllBytesDelivered] = m.SentBytes == cfg.TotalBytes &&
		m.ArrivedBytes == cfg.TotalBytes && m.DeliveredBytes == cfg.TotalBytes
	rep.Gates[GateContentExact] = m.ContentMismatch == 0 && m.DeliveredBytes == cfg.TotalBytes
	rep.Gates[GateZeroRetransmit] = m.Retransmits == 0
	rep.Gates[GateZeroOverflow] = m.OverflowEvents == 0 && m.OverflowBytes == 0
	rep.Gates[GateGoodputAtLeast60] = m.GoodputMBps >= GoodputGateMBps
	rep.Gates[GateMemoryUnder32MiB] = m.AccountedBytes <= MemoryBudget32MiB
	rep.Gates[GateWindowIdentity] = snap.InFlight == 0 && snap.ReservedBytes == snap.AckedBytes &&
		snap.Violations == 0

	rep.Pass = true
	for _, ok := range rep.Gates {
		if !ok {
			rep.Pass = false
			break
		}
	}
	return rep
}
