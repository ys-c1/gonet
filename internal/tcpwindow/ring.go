package tcpwindow

import (
	"sync"

	"gonet/internal/model"
)

// byteRing 是定容字节环形缓冲，是接收缓存的高速实现。
//
// 与骨架 ringbuf 的逐字节写入（每字节一次取模）不同，这里的 Write/Read
// 都是整段批量拷贝（最多两段 memcpy 处理回绕），单段 256KiB 时每字节只有
// 一次拷贝开销，支撑 60MB/s 以上的有效速率。内部一把 mutex + Cond：
// 链路泵负责写，接收应用负责读，读空时在 Cond 上睡眠等待，不忙等。
//
// 容量固定，任何时刻占用不超过 cap，因此配合窗口反馈可以做到“缓存溢出 0 次”。
type byteRing struct {
	mu     sync.Mutex
	cond   *sync.Cond
	buf    []byte
	cap    int
	r      int // 下一个读位置
	w      int // 下一个写位置
	n      int // 已用字节
	closed bool
}

// newByteRing 创建容量为 capacity 字节的环形缓冲。
func newByteRing(capacity int) (*byteRing, error) {
	if capacity <= 0 {
		return nil, model.ErrBadOption
	}
	r := &byteRing{buf: make([]byte, capacity), cap: capacity}
	r.cond = sync.NewCond(&r.mu)
	return r, nil
}

// Write 批量写入 p。空间不足时写入能容纳的前缀并返回 model.ErrFull
// （已写字节数一并返回）；这与骨架 ringbuf.Ring 的部分写入语义一致。
// 正常的窗口受控流水线中调用方保证空间足够，ErrFull 只应作为溢出计数出现。
func (r *byteRing) Write(p []byte) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	free := r.cap - r.n
	if free == 0 {
		return 0, model.ErrFull
	}
	n := len(p)
	var err error
	if n > free {
		n = free
		err = model.ErrFull
	}
	// 先写 w 到末尾的连续段，再写回绕到开头的段。
	first := r.cap - r.w
	if first > n {
		first = n
	}
	copy(r.buf[r.w:], p[:first])
	copy(r.buf[:n-first], p[first:n])
	r.w = (r.w + n) % r.cap
	r.n += n
	r.cond.Broadcast()
	return n, err
}

// Read 非阻塞地读出至多 len(p) 字节，返回实际读到的字节数。
func (r *byteRing) Read(p []byte) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.readLocked(p)
}

// readLocked 要求调用方持有 r.mu。
func (r *byteRing) readLocked(p []byte) int {
	n := len(p)
	if n > r.n {
		n = r.n
	}
	if n == 0 {
		return 0
	}
	first := r.cap - r.r
	if first > n {
		first = n
	}
	copy(p[:first], r.buf[r.r:])
	copy(p[first:n], r.buf[:n-first])
	r.r = (r.r + n) % r.cap
	r.n -= n
	return n
}

// ReadBlocks 阻塞读取：缓冲为空时等待 Write 唤醒；Ring 被 Close 且数据
// 全部排空后返回 (0, false)，供接收循环退出。
func (r *byteRing) ReadBlocks(p []byte) (int, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for r.n == 0 && !r.closed {
		r.cond.Wait()
	}
	if r.n == 0 {
		return 0, false
	}
	return r.readLocked(p), true
}

// Close 标记缓冲不再写入并唤醒所有阻塞读者；已缓存的数据仍可读完。
func (r *byteRing) Close() {
	r.mu.Lock()
	r.closed = true
	r.cond.Broadcast()
	r.mu.Unlock()
}

// Len 返回已用字节数。
func (r *byteRing) Len() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.n
}

// Free 返回剩余可用字节数（即接收方当前可通告的窗口）。
func (r *byteRing) Free() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.cap - r.n
}

// Cap 返回总容量。
func (r *byteRing) Cap() int { return r.cap }
