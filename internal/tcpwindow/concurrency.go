package tcpwindow

import (
	"sync"
	"sync/atomic"
	"time"
)

// ConcurrencyConfig 配置并发窗口计数一致性压测。
type ConcurrencyConfig struct {
	// Workers 并发发送 goroutine 数。
	Workers int `json:"workers"`
	// BytesPerWorker 每个 worker 要发送的字节总量。
	BytesPerWorker int64 `json:"bytesPerWorker"`
	// Window 共享窗口字节（CongWin=PeerWin=Window）。
	Window int `json:"window"`
	// Chunk 单次申请的最大块字节。
	Chunk int `json:"chunk"`
}

// DefaultConcurrencyConfig 是验收命令的默认并发场景。
func DefaultConcurrencyConfig() ConcurrencyConfig {
	return ConcurrencyConfig{
		Workers:        16,
		BytesPerWorker: 256 << 10,
		Window:         4 << 10,
		Chunk:          4 << 10,
	}
}

// ConcurrencyReport 是并发场景报告。
type ConcurrencyReport struct {
	Config               ConcurrencyConfig `json:"config"`
	TotalBytes           int64             `json:"totalBytes"`
	ReservedBytes        int64             `json:"reservedBytes"`
	AckedBytes           int64             `json:"ackedBytes"`
	FinalInFlight        int               `json:"finalInFlight"`
	MaxInFlight          int               `json:"maxInFlight"`
	Window               int               `json:"window"`
	SampledViolations    int64             `json:"sampledViolations"`
	ControllerViolations int64             `json:"controllerViolations"`
	WaitBlocks           int64             `json:"waitBlocks"`
	DurationMS           float64           `json:"durationMs"`
	IdentityOK           bool              `json:"identityOk"`
	Gates                map[string]bool   `json:"gates"`
	Pass                 bool              `json:"pass"`
}

// RunConcurrencyStress 让多个 goroutine 对同一个 Controller 并发申请窗口，
// 每个获准的字节进入一个 ACK 队列由单一确认泵精确归还。它验证：
//   - 并发下 InFlight 永远不超过 Window（采样器 + 控制器内部双口径）；
//   - Reserved == Acked 且结束时 InFlight==0（窗口计数一致、无丢失更新）；
//   - 全部 worker 的字节总量精确守恒。
//
// 在 `go test -race` 下运行可同时证明无数据竞争。
func RunConcurrencyStress(cfg ConcurrencyConfig) ConcurrencyReport {
	if cfg.Workers <= 0 {
		cfg.Workers = 16
	}
	if cfg.BytesPerWorker <= 0 {
		cfg.BytesPerWorker = 256 << 10
	}
	if cfg.Window <= 0 {
		cfg.Window = 4 << 10
	}
	if cfg.Chunk <= 0 || cfg.Chunk > cfg.Window {
		cfg.Chunk = minInt(cfg.Chunk, cfg.Window)
		if cfg.Chunk <= 0 {
			cfg.Chunk = cfg.Window
		}
	}

	rep := ConcurrencyReport{Config: cfg, Window: cfg.Window, Gates: map[string]bool{}}
	ctrl, err := NewController(cfg.Window, cfg.Window)
	if err != nil {
		rep.Gates["concurrency_accounting_exact"] = false
		return rep
	}

	// ACK 队列只是确认事件的交接通道；确认泵持续消费并归还窗口，
	// 因此小缓冲即可，生产者在队列满时阻塞等泵消费，不会死锁。
	ackQ := make(chan int, 256)
	var ackWG sync.WaitGroup
	ackWG.Add(1)
	go func() {
		defer ackWG.Done()
		for n := range ackQ {
			_ = ctrl.AckExact(n)
		}
	}()

	// 不变量采样器：并发读取快照，任何 InFlight 越界都计数。
	var sampled atomic.Int64
	stopSampler := make(chan struct{})
	var sampWG sync.WaitGroup
	sampWG.Add(1)
	go func() {
		defer sampWG.Done()
		ticker := time.NewTicker(200 * time.Microsecond)
		defer ticker.Stop()
		for {
			select {
			case <-stopSampler:
				return
			case <-ticker.C:
				s := ctrl.Snapshot()
				if s.InFlight < 0 || s.InFlight > s.Window {
					sampled.Add(1)
				}
			}
		}
	}()

	start := time.Now()
	var sent atomic.Int64
	var wg sync.WaitGroup
	for w := 0; w < cfg.Workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			budget := cfg.BytesPerWorker
			for budget > 0 {
				want := int(budget)
				if want > cfg.Chunk {
					want = cfg.Chunk
				}
				g, gerr := ctrl.WaitGrant(want)
				if gerr != nil {
					return
				}
				sent.Add(int64(g))
				// 队列容量 >= 窗口能容纳的段数，发送不会因队列满而与确认泵死锁；
				// 即使阻塞，确认泵也会持续消费并 Ack 唤醒。
				ackQ <- g
				budget -= int64(g)
			}
		}()
	}
	wg.Wait()
	close(ackQ)
	ackWG.Wait()
	close(stopSampler)
	sampWG.Wait()
	dur := time.Since(start)

	snap := ctrl.Snapshot()
	rep.TotalBytes = sent.Load()
	rep.ReservedBytes = snap.ReservedBytes
	rep.AckedBytes = snap.AckedBytes
	rep.FinalInFlight = snap.InFlight
	rep.MaxInFlight = snap.MaxInFlight
	rep.SampledViolations = sampled.Load()
	rep.ControllerViolations = snap.Violations
	rep.WaitBlocks = snap.WaitBlocks
	rep.DurationMS = float64(dur) / float64(time.Millisecond)
	rep.IdentityOK = snap.ReservedBytes == snap.AckedBytes && snap.InFlight == 0

	rep.Gates["total_bytes_conserved"] = rep.TotalBytes == int64(cfg.Workers)*cfg.BytesPerWorker
	rep.Gates["never_exceed_window"] = rep.SampledViolations == 0 &&
		rep.ControllerViolations == 0 && rep.MaxInFlight <= cfg.Window
	rep.Gates["window_counts_consistent"] = rep.IdentityOK
	rep.Pass = true
	for _, ok := range rep.Gates {
		if !ok {
			rep.Pass = false
		}
	}
	return rep
}
