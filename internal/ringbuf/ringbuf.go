// Package ringbuf 是定容环形缓冲。
package ringbuf

import "gonet/internal/model"

// Ring 是环形缓冲。
type Ring struct {
	buf  []byte
	r, w int
	size int
	n    int
}

// New 建缓冲。
func New(size int) (*Ring, error) {
	if size <= 0 {
		return nil, model.ErrBadOption
	}
	return &Ring{buf: make([]byte, size), size: size}, nil
}

// Write 写入，空间不足返回已写字节与 ErrFull。
func (r *Ring) Write(p []byte) (int, error) {
	written := 0
	for _, b := range p {
		if r.n == r.size {
			return written, model.ErrFull
		}
		r.buf[r.w] = b
		r.w = (r.w + 1) % r.size
		r.n++
		written++
	}
	return written, nil
}

// Read 读出至多 len(p) 字节。
func (r *Ring) Read(p []byte) int {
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

// Len 返回已用字节；Free 返回可用字节。
func (r *Ring) Len() int { return r.n }

// Free 返回剩余空间。
func (r *Ring) Free() int { return r.size - r.Len() }
