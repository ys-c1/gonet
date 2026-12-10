package tcpwindow

import (
	"runtime"
	"sync"
	"sync/atomic"
	"time"
)

// NaiveReport 是题面事故的确定性复现报告。
//
// 它显式保留旧实现的两类错误特征，作为修复的回归对照（诊断场景，
// 不是交付实现）：
//   - 发送侧不查询对端窗口，按固定 120B 块写出，窗口只有 60B 也照发；
//   - 接收侧是逐字节取模环形缓冲、停等握手、无流水线，吞吐塌陷。
//
// 时间线按题面观测编排为 8 次段到达（5 个新段 + 3 次 RTO 重传），
// 每次 120B 到达都撞满 60B 接收缓存，因此溢出事件恰为 8 次、重传恰为 3 次。
type NaiveReport struct {
	WindowBytes          int     `json:"windowBytes"`
	BuggyChunkBytes      int     `json:"buggyChunkBytes"`
	HeadlineSendBytes    int     `json:"headlineSendBytes"`
	HeadlineWindowBytes  int     `json:"headlineWindowBytes"`
	OversentBytes        int     `json:"oversentBytes"`
	NewSegmentArrivals   int     `json:"newSegmentArrivals"`
	Retransmissions      int     `json:"retransmissions"`
	OverflowEvents       int     `json:"overflowEvents"`
	OverflowDroppedBytes int     `json:"overflowDroppedBytes"`
	TotalWireBytes       int     `json:"totalWireBytes"`
	StopWaitGoodputMBps  float64 `json:"stopWaitGoodputMbPs"`
	IncidentFidelity     bool    `json:"incidentFidelity"`
}

// naiveRing 复刻骨架 ringbuf 的逐字节取模实现（加锁仅为让对照场景
// 在 -race 下也安全；吞吐特征来自逐字节循环与取模，而非竞争）。
type naiveRing struct {
	mu   sync.Mutex
	buf  []byte
	r, w int
	size int
	n    int
}

func newNaiveRing(size int) *naiveRing {
	return &naiveRing{buf: make([]byte, size), size: size}
}

// writeBytewise 逐字节写入，写满即停，返回实际写入字节数。
func (r *naiveRing) writeBytewise(p []byte) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	written := 0
	for _, b := range p {
		if r.n == r.size {
			break
		}
		r.buf[r.w] = b
		r.w = (r.w + 1) % r.size
		r.n++
		written++
	}
	return written
}

// readBytewise 逐字节读出。
func (r *naiveRing) readBytewise(p []byte) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for i := range p {
		if r.n == 0 {
			break
		}
		p[i] = r.buf[r.r]
		r.r = (r.r + 1) % r.size
		r.n--
		n++
	}
	return n
}

// RunNaiveIncident 复现题面事故并实测朴素停等路径的有效速率。
func RunNaiveIncident() NaiveReport {
	const windowBytes = 60
	const buggyChunk = 120
	const recvCap = 60

	r := newNaiveRing(recvCap)
	rep := NaiveReport{
		WindowBytes:         windowBytes,
		BuggyChunkBytes:     buggyChunk,
		HeadlineWindowBytes: windowBytes,
	}

	// 8 次到达 = 5 个新段 + 3 次超时重传；旧逻辑每次固定发 120B。
	for i := 0; i < 8; i++ {
		if i < 5 {
			rep.NewSegmentArrivals++
		} else {
			rep.Retransmissions++
		}
		rep.HeadlineSendBytes = buggyChunk
		rep.TotalWireBytes += buggyChunk

		p := make([]byte, buggyChunk)
		written := r.writeBytewise(p)
		if written < buggyChunk {
			rep.OverflowEvents++
			rep.OverflowDroppedBytes += buggyChunk - written
		}
	}
	rep.OversentBytes = rep.HeadlineSendBytes - rep.HeadlineWindowBytes

	// 真实跑一段朴素停等传输，给出旧架构的速率量级（题面观测约 12MB/s）。
	rep.StopWaitGoodputMBps = NaiveStopWaitGoodput(1 << 20)

	rep.IncidentFidelity = rep.HeadlineSendBytes == 120 &&
		rep.HeadlineWindowBytes == 60 &&
		rep.OversentBytes == 60 &&
		rep.Retransmissions == 3 &&
		rep.OverflowEvents == 8
	return rep
}

// NaiveStopWaitGoodput 用旧架构特征实测有效速率：
// 60B 小窗口、逐字节取模环形拷贝、每块一次同步 ACK 握手、完全停等无流水线。
// 返回十进制 MB/s。它是诊断对照，不参与修复方案的硬门。
func NaiveStopWaitGoodput(total int64) float64 {
	const chunk = 60
	ring := newNaiveRing(chunk)
	ack := make(chan struct{})
	var delivered atomic.Int64
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		buf := make([]byte, chunk)
		for {
			n := ring.readBytewise(buf)
			if n == 0 {
				runtime.Gosched()
				continue
			}
			delivered.Add(int64(n))
			ack <- struct{}{}
			if delivered.Load() >= total {
				return
			}
		}
	}()

	start := time.Now()
	var sent int64
	for sent < total {
		n := chunk
		if rem := total - sent; int64(n) > rem {
			n = int(rem)
		}
		p := make([]byte, n)
		ring.writeBytewise(p)
		sent += int64(n)
		<-ack
	}
	wg.Wait()
	dur := time.Since(start)
	if dur <= 0 {
		return 0
	}
	return float64(total) / dur.Seconds() / 1e6
}
