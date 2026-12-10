package poller

import (
	"encoding/binary"
	"testing"
)

func BenchmarkEncodeFrame(b *testing.B) {
	payload := make([]byte, 256)
	b.SetBytes(int64(FrameHeaderSize + len(payload)))
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_ = EncodeFrame(payload)
	}
}

// BenchmarkAssemblerPush 一次 Push 一整段含 64 个粘包帧的字节流。
func BenchmarkAssemblerPush(b *testing.B) {
	const n = 64
	var stream []byte
	for i := 0; i < n; i++ {
		p := make([]byte, 256)
		binary.BigEndian.PutUint64(p[:8], uint64(i))
		stream = AppendFrame(stream, p)
	}
	b.SetBytes(int64(len(stream)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		a := NewAssembler(0, 0)
		frames, err := a.Push(stream)
		if err != nil || len(frames) != n {
			b.Fatalf("frames=%d err=%v", len(frames), err)
		}
	}
}

// BenchmarkDispatcherDrain 度量“就绪 -> drain 到 EAGAIN -> 切帧 -> 回调”
// 的单轮派发成本（64 帧 / 约 17KB）。
func BenchmarkDispatcherDrain(b *testing.B) {
	const n = 64
	var stream []byte
	for i := 0; i < n; i++ {
		p := make([]byte, 256)
		binary.BigEndian.PutUint64(p[:8], uint64(i))
		stream = AppendFrame(stream, p)
	}
	b.SetBytes(int64(len(stream)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		conns := map[int]*SimConn{0: NewSimConn(0)}
		conns[0].q = append(conns[0].q, stream...)
		d := NewDispatcher(NewChanWaiter(), simReadFunc(conns),
			WithHandler(func(int, uint64, []byte) {}),
			WithStats(NewStats()),
		)
		if err := d.DrainFD(0); err != nil {
			b.Fatal(err)
		}
		d.Close()
	}
}

// BenchmarkDispatchPureFilter 对照骨架级 Dispatch 的两种模式成本。
func BenchmarkDispatchPureFilter(b *testing.B) {
	evs := make([]Event, 128)
	for i := range evs {
		evs[i] = Event{FD: i % 16, Bytes: 64 + i%512}
	}
	b.Run("Level", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			_ = Dispatch(evs, Level, 0)
		}
	})
	b.Run("Edge", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			_ = Dispatch(evs, Edge, 256)
		}
	})
}
