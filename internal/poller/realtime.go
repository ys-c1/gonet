package poller

import (
	"context"
	"encoding/binary"
	"sync"
	"time"
)

// envelopeSize 是实时时延场景的消息体：[seq u64][发送时间 UnixNano u64][填充]。
// 时间戳与处理回调在同一进程内，可直接度量“字节到达 -> 帧被派发”的真实墙钟时延。
const envelopeSize = 64

// RealtimeReport 是本机真实派发路径的时延报告（非虚拟模型）。
type RealtimeReport struct {
	Frames       int          `json:"frames"`
	FDs          int          `json:"fds"`
	Sent         int64        `json:"sent"`
	Delivered    int64        `json:"delivered"`
	ContentExact bool         `json:"contentExact"`
	Latency      latencyStats `json:"latencyMs"`
	ElapsedMS    float64      `json:"elapsedMs"`
	GateP99MS    float64      `json:"gateP99Ms"`
	Pass         bool         `json:"pass"`
}

// RunRealtimeSLA 在真实 goroutine + ChanWaiter + Dispatcher 上跑突发负载，
// 用消息内嵌时间戳测量端到端读/派发延迟的真实分位。
func RunRealtimeSLA(frames, fds int, gateP99MS float64) (*RealtimeReport, error) {
	if frames <= 0 {
		frames = 4000
	}
	if fds <= 0 {
		fds = 64
	}
	conns := make(map[int]*SimConn, fds)
	for fd := 0; fd < fds; fd++ {
		conns[fd] = NewSimConn(fd)
	}

	var latMu sync.Mutex
	var samples []float64
	rec := newFrameRecorder()
	handler := func(_ int, _ uint64, payload []byte) {
		if len(payload) >= 16 {
			sendNS := int64(binary.BigEndian.Uint64(payload[8:16]))
			d := float64(time.Since(time.Unix(0, sendNS)).Nanoseconds()) / 1e6
			latMu.Lock()
			samples = append(samples, d)
			latMu.Unlock()
		}
		rec.Record(payload)
	}

	waiter := NewChanWaiter()
	d := NewDispatcher(waiter, simReadFunc(conns), WithHandler(handler), WithStats(NewStats()))
	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() { runDone <- d.Run(ctx) }()

	start := time.Now()
	for i := 0; i < frames; i++ {
		fd := i % fds
		env := make([]byte, envelopeSize)
		binary.BigEndian.PutUint64(env[:8], uint64(i))
		binary.BigEndian.PutUint64(env[8:16], uint64(time.Now().UnixNano()))
		for k := 16; k < envelopeSize; k++ {
			env[k] = byte(i*3 + k)
		}
		conns[fd].Inject(EncodeFrame(env), mark{seq: i})
		waiter.Notify(fd)
	}

	deadline := time.Now().Add(20 * time.Second)
	for recCount, _, _ := rec.Snapshot(); recCount < frames && time.Now().Before(deadline); {
		time.Sleep(time.Millisecond)
		recCount, _, _ = rec.Snapshot()
	}
	elapsed := time.Since(start)
	cancel()
	select {
	case <-runDone:
	case <-time.After(2 * time.Second):
	}
	d.Close()
	_ = waiter.Close()

	latMu.Lock()
	stats := latencyOf(samples)
	latMu.Unlock()
	count, unique, bad := rec.Snapshot()
	contentExact := count == frames && unique == frames && bad == 0
	return &RealtimeReport{
		Frames: frames, FDs: fds, Sent: int64(frames), Delivered: int64(count),
		ContentExact: contentExact,
		Latency:      stats,
		ElapsedMS:    float64(elapsed.Nanoseconds()) / 1e6,
		GateP99MS:    gateP99MS,
		Pass:         contentExact && stats.Samples == frames && stats.P99MS <= gateP99MS,
	}, nil
}
