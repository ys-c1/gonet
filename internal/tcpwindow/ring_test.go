package tcpwindow

import (
	"errors"
	"testing"
	"time"

	"gonet/internal/model"
)

func TestByteRingBulkWrap(t *testing.T) {
	r, err := newByteRing(8)
	if err != nil {
		t.Fatal(err)
	}
	// 写入 6 字节 "abcdef"：位置 0..5。
	if n, err := r.Write([]byte("abcdef")); err != nil || n != 6 {
		t.Fatalf("写入 6 字节失败：n=%d err=%v", n, err)
	}
	if r.Len() != 6 || r.Free() != 2 {
		t.Fatalf("占用/空闲应为 6/2：len=%d free=%d", r.Len(), r.Free())
	}
	// 读走前 4 字节 "abcd"，剩 "ef" 在位置 4..5。
	buf := make([]byte, 4)
	if n := r.Read(buf); n != 4 || string(buf) != "abcd" {
		t.Fatalf("读出应为 abcd：n=%d q=%q", n, buf[:n])
	}
	// 再写 6 字节正好填满剩余 6 个空位，且发生回绕：
	// 位置 6,7 = "gh"，位置 0..3 = "ijkl"。
	if n, err := r.Write([]byte("ghijkl")); err != nil || n != 6 {
		t.Fatalf("回绕写入应整段成功：n=%d err=%v", n, err)
	}
	out := make([]byte, 8)
	if n := r.Read(out); n != 8 || string(out) != "efghijkl" {
		t.Fatalf("回绕后顺序应为 efghijkl：n=%d q=%q", n, out[:n])
	}
	if r.Len() != 0 || r.Free() != 8 {
		t.Fatalf("排空后应为 0/8：len=%d free=%d", r.Len(), r.Free())
	}

	// 空间不足：写入 10 字节到空环，只接受 8 并返回 ErrFull。
	n, err := r.Write(make([]byte, 10))
	if n != 8 || !errors.Is(err, model.ErrFull) {
		t.Fatalf("满环部分写应为 8 + ErrFull：n=%d err=%v", n, err)
	}
	if _, err := newByteRing(0); !errors.Is(err, model.ErrBadOption) {
		t.Fatalf("零容量应报 ErrBadOption：%v", err)
	}
}

func TestByteRingReadBlocksWakeAndClose(t *testing.T) {
	r, err := newByteRing(16)
	if err != nil {
		t.Fatal(err)
	}
	got := make(chan []byte, 1)
	go func() {
		b := make([]byte, 16)
		n, ok := r.ReadBlocks(b)
		if !ok {
			got <- nil
			return
		}
		got <- append([]byte(nil), b[:n]...)
	}()
	if _, err := r.Write([]byte("hello")); err != nil {
		t.Fatal(err)
	}
	select {
	case b := <-got:
		if string(b) != "hello" {
			t.Fatalf("阻塞读被唤醒但内容错：%q", b)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Write 未唤醒 ReadBlocks")
	}

	// 关闭且排空后，ReadBlocks 返回 (0,false)。
	r.Close()
	n, ok := r.ReadBlocks(make([]byte, 8))
	if ok || n != 0 {
		t.Fatalf("关闭排空后应返回 (0,false)：n=%d ok=%v", n, ok)
	}
}

func TestControllerBadOptions(t *testing.T) {
	if _, err := NewController(0, 10); !errors.Is(err, model.ErrBadOption) {
		t.Fatalf("CongWin=0 应报错：%v", err)
	}
	if _, err := NewController(10, -1); !errors.Is(err, model.ErrBadOption) {
		t.Fatalf("PeerWin<0 应报错：%v", err)
	}
	c, _ := NewController(10, 10)
	if err := c.Reserve(0); !errors.Is(err, model.ErrBadOption) {
		t.Fatalf("Reserve(0) 应报错：%v", err)
	}
	if err := c.SetPeerWin(-1); !errors.Is(err, model.ErrBadOption) {
		t.Fatalf("SetPeerWin(-1) 应报错：%v", err)
	}
	c.Close()
	if err := c.Reserve(1); !errors.Is(err, model.ErrClosed) {
		t.Fatalf("Close 后 Reserve 应 ErrClosed：%v", err)
	}
}
