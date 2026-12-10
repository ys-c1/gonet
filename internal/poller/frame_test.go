package poller

import (
	"bytes"
	"encoding/binary"
	"math/rand"
	"testing"
)

func TestEncodeFrameRoundTrip(t *testing.T) {
	payload := []byte("hello-poller-帧")
	frame := EncodeFrame(payload)
	if len(frame) != FrameHeaderSize+len(payload) {
		t.Fatalf("帧长度=%d，want %d", len(frame), FrameHeaderSize+len(payload))
	}
	n := int(binary.BigEndian.Uint32(frame[:FrameHeaderSize]))
	if n != len(payload) {
		t.Fatalf("长度前缀=%d want %d", n, len(payload))
	}
	if !bytes.Equal(frame[FrameHeaderSize:], payload) {
		t.Fatal("载荷不一致")
	}
}

// TestAssemblerByteAtATime 逐字节喂入一个多帧流，验证任意半包边界都能拼回。
func TestAssemblerByteAtATime(t *testing.T) {
	payloads := [][]byte{
		[]byte("a"),
		bytes.Repeat([]byte("B"), 1),
		bytes.Repeat([]byte("c"), 100),
		[]byte("中文半包边界测试！"),
		bytes.Repeat([]byte("Z"), DefaultMaxFramePayload), // 最大帧
	}
	var stream []byte
	for _, p := range payloads {
		stream = AppendFrame(stream, p)
	}
	a := NewAssembler(0, 0) // 默认上限
	var got [][]byte
	for i := 0; i < len(stream); i++ {
		frames, err := a.Push(stream[i : i+1])
		if err != nil {
			t.Fatalf("第 %d 字节 Push 报错：%v", i, err)
		}
		got = append(got, frames...)
	}
	if len(got) != len(payloads) {
		t.Fatalf("切出帧数=%d want %d", len(got), len(payloads))
	}
	for i, p := range payloads {
		if !bytes.Equal(got[i], p) {
			t.Fatalf("帧 %d 内容不一致（got %d 字节 want %d）", i, len(got[i]), len(p))
		}
	}
	if a.Pending() != 0 {
		t.Fatalf("全部喂完后残留 %d 字节", a.Pending())
	}
}

// TestAssemblerRandomChunks 用确定性随机切分喂入大量帧，模拟真实 TCP 粘包/半包。
func TestAssemblerRandomChunks(t *testing.T) {
	rng := rand.New(rand.NewSource(42))
	const nFrames = 5000
	var stream []byte
	want := make([][]byte, nFrames)
	for i := 0; i < nFrames; i++ {
		size := 8 + rng.Intn(4088) // 至少 8 字节存放序号，最大 4095
		p := make([]byte, size)
		binary.BigEndian.PutUint64(p[:8], uint64(i))
		for k := 8; k < size; k++ {
			p[k] = byte(i*17 + k)
		}
		want[i] = p
		stream = AppendFrame(stream, p)
	}
	a := NewAssembler(0, 0)
	var got [][]byte
	for off := 0; off < len(stream); {
		chunk := 1 + rng.Intn(37)
		if off+chunk > len(stream) {
			chunk = len(stream) - off
		}
		frames, err := a.Push(stream[off : off+chunk])
		if err != nil {
			t.Fatalf("off=%d chunk=%d 报错：%v", off, chunk, err)
		}
		got = append(got, frames...)
		off += chunk
	}
	if len(got) != nFrames {
		t.Fatalf("帧数=%d want %d（pending=%d）", len(got), nFrames, a.Pending())
	}
	for i := range want {
		if !bytes.Equal(got[i], want[i]) {
			t.Fatalf("帧 %d 内容不一致", i)
		}
	}
}

// TestAssemblerCoalescedFrames 一次 Push 多个粘在一起的完整帧。
func TestAssemblerCoalescedFrames(t *testing.T) {
	a := NewAssembler(0, 0)
	stream := AppendFrame(nil, []byte("one"))
	stream = AppendFrame(stream, []byte("two"))
	stream = AppendFrame(stream, []byte("three"))
	frames, err := a.Push(stream)
	if err != nil {
		t.Fatal(err)
	}
	if len(frames) != 3 || string(frames[0]) != "one" || string(frames[1]) != "two" || string(frames[2]) != "three" {
		t.Fatalf("粘包切分错误：%q", frames)
	}
}

// TestAssemblerPartialHeader 帧头只到一半时不得产出帧，补齐后正确解析。
func TestAssemblerPartialHeader(t *testing.T) {
	a := NewAssembler(0, 0)
	frame := EncodeFrame([]byte("payload"))
	if _, err := a.Push(frame[:2]); err != nil {
		t.Fatal(err)
	}
	if a.Pending() != 2 {
		t.Fatalf("半帧头残留=%d", a.Pending())
	}
	frames, err := a.Push(frame[2:])
	if err != nil {
		t.Fatal(err)
	}
	if len(frames) != 1 || string(frames[0]) != "payload" {
		t.Fatalf("补齐帧头后解析错误：%v", frames)
	}
}

// TestAssemblerFrameTooLarge 帧头声明超长必须明确报错，而不是静默截断。
func TestAssemblerFrameTooLarge(t *testing.T) {
	a := NewAssembler(64, 256)
	bad := make([]byte, FrameHeaderSize)
	binary.BigEndian.PutUint32(bad, 1000) // > maxFrame=64
	if _, err := a.Push(bad); err != ErrFrameTooLarge {
		t.Fatalf("期望 ErrFrameTooLarge，got %v", err)
	}
}

// TestAssemblerPendingLimit 半包累积超过每-FD 上限返回 ErrPendingLimit，
// 且超限的那次字节不会被并入缓冲。
func TestAssemblerPendingLimit(t *testing.T) {
	// maxFrame=16（合法帧总字节 20），maxPending=20。
	a := NewAssembler(16, 20)
	hdr := make([]byte, FrameHeaderSize)
	binary.BigEndian.PutUint32(hdr, 16)
	// 帧头 + 10 字节帧体 = 14 字节，帧未齐，缓冲 14 <= 20。
	first := append(append([]byte{}, hdr...), make([]byte, 10)...)
	if _, err := a.Push(first); err != nil {
		t.Fatal(err)
	}
	if a.Pending() != 14 {
		t.Fatalf("半包残留=%d want 14", a.Pending())
	}
	// 再喂 16 字节会使待缓冲=30 > 20 -> ErrPendingLimit，且不追加。
	if _, err := a.Push(make([]byte, 16)); err != ErrPendingLimit {
		t.Fatalf("期望 ErrPendingLimit，got %v", err)
	}
	if a.Pending() != 14 {
		t.Fatalf("超限字节不应并入缓冲，pending=%d want 14", a.Pending())
	}
}

// TestAssemblerReturnedFramesAreCopies 修改输入/内部缓冲不影响已返回帧。
func TestAssemblerReturnedFramesAreCopies(t *testing.T) {
	a := NewAssembler(0, 0)
	payload := []byte("immutable-payload")
	frames, err := a.Push(EncodeFrame(payload))
	if err != nil || len(frames) != 1 {
		t.Fatalf("Push 失败：%v frames=%d", err, len(frames))
	}
	frames[0][0] = 'X'
	// 再来一轮，确认内部缓冲压缩没有别名到上一轮返回值。
	frames2, _ := a.Push(EncodeFrame([]byte("second")))
	if string(frames2[0]) != "second" {
		t.Fatalf("后续帧被污染：%q", frames2[0])
	}
	if string(frames[0])[0] != 'X' {
		t.Fatal("返回帧应当是独立副本")
	}
}

// TestAssemblerReset 重置后可复用。
func TestAssemblerReset(t *testing.T) {
	a := NewAssembler(0, 0)
	_, _ = a.Push([]byte{0, 0, 0, 10, 1, 2})
	a.Reset()
	if a.Pending() != 0 {
		t.Fatal("Reset 后 pending 非 0")
	}
	frames, err := a.Push(EncodeFrame([]byte("ok")))
	if err != nil || len(frames) != 1 || string(frames[0]) != "ok" {
		t.Fatalf("Reset 后复用失败：%v %v", frames, err)
	}
}
