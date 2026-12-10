package poller

import (
	"encoding/binary"
	"errors"
)

// 线格式（长度前缀帧）：
//
//	+----------------+--------------------------+
//	| 4 字节大端长度 N | N 字节帧载荷（N<=maxFrame） |
//	+----------------+--------------------------+
//
// 长度前缀使接收端能在任意字节边界上切出完整帧：一次 Read 可能只拿到
// 半个帧头、半个载荷，也可能一次拿到多个粘在一起的帧——Assembler 负责
// 跨 Read 累积与切分，这正是“半包边界上长期运行不异常”的落点。
const (
	// FrameHeaderSize 是长度前缀的字节数。
	FrameHeaderSize = 4
	// DefaultMaxFramePayload 是单帧载荷的默认上限（8 KiB）。
	DefaultMaxFramePayload = 8 << 10
	// DefaultMaxPendingPerFD 是单个 FD 重组缓冲的默认字节上限（32 KiB），
	// 至少能容纳一个最大帧 + 帧头。
	DefaultMaxPendingPerFD = 32 << 10
)

// 帧解析的可预期错误。调用方应统计并按连接策略处理（关闭/背压），
// 而不是静默丢弃字节。
var (
	// ErrFrameTooLarge 表示帧头声明的长度超过配置的单帧上限。
	ErrFrameTooLarge = errors.New("poller: 帧长度超过 maxFrame 上限")
	// ErrPendingLimit 表示重组缓冲累积字节超过每 FD 待处理上限。
	ErrPendingLimit = errors.New("poller: 单 FD 半包缓冲超过 maxPending 上限")
)

// EncodeFrame 把 payload 编码成一个长度前缀帧，返回新分配的字节切片。
func EncodeFrame(payload []byte) []byte {
	b := make([]byte, FrameHeaderSize+len(payload))
	binary.BigEndian.PutUint32(b[:FrameHeaderSize], uint32(len(payload)))
	copy(b[FrameHeaderSize:], payload)
	return b
}

// AppendFrame 把编码后的帧追加到 dst（可能复用其容量）。
func AppendFrame(dst, payload []byte) []byte {
	var h [FrameHeaderSize]byte
	binary.BigEndian.PutUint32(h[:], uint32(len(payload)))
	dst = append(dst, h[:]...)
	dst = append(dst, payload...)
	return dst
}

// Assembler 是单条连接（单个 FD）的长度前缀帧重组器。
//
// 它不是并发安全的：每个 FD 的字节流只应由同一个派发循环（或同一把
// 串行化的读路径）喂入，这与真实 reactor 中“一个 FD 归一个线程/一轮
// drain 负责”的模型一致。跨 FD 的并发由 Dispatcher 的统计与 worker 池
// 保证计数正确。
type Assembler struct {
	maxFrame   int
	maxPending int
	buf        []byte
}

// NewAssembler 创建重组器。maxFrame/maxPending <=0 时取默认值；
// maxPending 会被抬到至少 maxFrame+FrameHeaderSize，保证一个合法
// 最大帧不会被自己的缓冲上限拒绝。
func NewAssembler(maxFrame, maxPending int) *Assembler {
	if maxFrame <= 0 {
		maxFrame = DefaultMaxFramePayload
	}
	if maxPending <= 0 {
		maxPending = DefaultMaxPendingPerFD
	}
	if maxPending < maxFrame+FrameHeaderSize {
		maxPending = maxFrame + FrameHeaderSize
	}
	return &Assembler{maxFrame: maxFrame, maxPending: maxPending}
}

// MaxFrame 返回单帧载荷上限。
func (a *Assembler) MaxFrame() int { return a.maxFrame }

// Pending 返回当前已累积但尚未切出完整帧的字节数（含不完整帧头/载荷）。
func (a *Assembler) Pending() int { return len(a.buf) }

// Reset 丢弃所有未解析字节，用于连接复用时清空状态。
func (a *Assembler) Reset() { a.buf = a.buf[:0] }

// Push 喂入一次非阻塞读得到的字节，返回本次新切出的完整帧载荷。
//
// 返回的每个切片都是独立副本，可被调用方安全地转交 worker 或长期持有；
// Push 返回后内部缓冲会压缩掉已消费字节，不与返回帧共享底层数组。
// 出现 ErrFrameTooLarge / ErrPendingLimit 时，已切出的帧仍随返回值给出，
// 错误由调用方决定是否关闭该 FD。
func (a *Assembler) Push(p []byte) ([][]byte, error) {
	if len(p) == 0 {
		return nil, nil
	}
	if len(a.buf)+len(p) > a.maxPending {
		// 先把本次能解析的旧数据切完，再报告容量问题，避免已完整的帧被牵连。
		frames, _ := a.parse()
		return frames, ErrPendingLimit
	}
	a.buf = append(a.buf, p...)
	return a.parse()
}

// parse 从 a.buf 头部循环切帧，并压缩已消费前缀。
func (a *Assembler) parse() ([][]byte, error) {
	var frames [][]byte
	consumed := 0
	var firstErr error
	for len(a.buf)-consumed >= FrameHeaderSize {
		frameLen := int(binary.BigEndian.Uint32(a.buf[consumed : consumed+FrameHeaderSize]))
		if frameLen > a.maxFrame {
			firstErr = ErrFrameTooLarge
			// 无法信任后续边界：保留缓冲不动，交由上层关闭连接。
			return frames, firstErr
		}
		total := FrameHeaderSize + frameLen
		if len(a.buf)-consumed < total {
			break // 帧体尚未到齐，等待下一次 Push（半包）。
		}
		// 复制载荷：返回值不得引用会被压缩/复用的内部缓冲。
		payload := make([]byte, frameLen)
		copy(payload, a.buf[consumed+FrameHeaderSize:consumed+total])
		frames = append(frames, payload)
		consumed += total
	}
	if consumed > 0 {
		remaining := len(a.buf) - consumed
		if remaining > 0 {
			copy(a.buf, a.buf[consumed:])
		}
		a.buf = a.buf[:remaining]
	}
	return frames, firstErr
}
