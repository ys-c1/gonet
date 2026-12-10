// Package ringbuf 是定容环形缓冲。
package ringbuf

import (
	"sync"

	"gonet/internal/model"
)

// MaxSize 是单实例容量上限，保证缓冲内存不超过 64MiB。
const MaxSize = 64 << 20

// Ring 是环形缓冲，并发安全。
//
// 写入在空间不足时只写入能容纳的部分并返回 ErrFull，绝不覆盖未读数据；
// 读出按写入顺序返回，不丢不重。所有读写与计数都在同一把锁的保护下，
// 因此并发调用时 Len/Free 与已读、已写字节保持一致。
type Ring struct {
	mu   sync.Mutex
	buf  []byte
	r, w int
	n    int
	size int
}

// New 建缓冲。容量必须为正且不超过 MaxSize。
func New(size int) (*Ring, error) {
	if size <= 0 || size > MaxSize {
		return nil, model.ErrBadOption
	}
	return &Ring{buf: make([]byte, size), size: size}, nil
}

// Write 写入 p，空间不足时写入能容纳的部分并返回 ErrFull。
// 返回的计数是实际写入的字节数；空间充足时始终整块写入。
func (r *Ring) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	free := r.size - r.n
	if free == 0 {
		return 0, model.ErrFull
	}

	n := len(p)
	if n > free {
		n = free
	}

	// 分两段拷贝以处理回绕，整块 memmove 而非逐字节取模。
	first := n
	if first > r.size-r.w {
		first = r.size - r.w
	}
	copy(r.buf[r.w:r.w+first], p[:first])
	if n > first {
		copy(r.buf[:n-first], p[first:n])
	}
	r.w = (r.w + n) % r.size
	r.n += n

	if n < len(p) {
		return n, model.ErrFull
	}
	return n, nil
}

// Read 读出至多 len(p) 字节，返回实际读出的字节数。
func (r *Ring) Read(p []byte) int {
	if len(p) == 0 {
		return 0
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	if r.n == 0 {
		return 0
	}

	n := len(p)
	if n > r.n {
		n = r.n
	}

	first := n
	if first > r.size-r.r {
		first = r.size - r.r
	}
	copy(p[:first], r.buf[r.r:r.r+first])
	if n > first {
		copy(p[first:n], r.buf[:n-first])
	}
	r.r = (r.r + n) % r.size
	r.n -= n
	return n
}

// Cap 返回固定容量。
func (r *Ring) Cap() int { return r.size }

// Stats 在同一锁内返回已用与可用字节，二者之和恒等于容量。
func (r *Ring) Stats() (used, free int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.n, r.size - r.n
}

// Len 返回已用字节数。
func (r *Ring) Len() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.n
}

// Free 返回剩余空间。
func (r *Ring) Free() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.size - r.n
}
