// Package zerocopy 管理引用计数与释放时机。
package zerocopy

import (
	"sync"

	"gonet/internal/model"
)

// Buffer 是共享缓冲。
type Buffer struct {
	ID   int
	Len  int
	Refs int
}

// Table 管缓冲生命周期，并发安全。
type Table struct {
	mu    sync.Mutex
	bufs  map[int]*Buffer
	live  int   // 存活缓冲数
	bytes int64 // 存活缓冲的逻辑字节数
	limit int64 // 字节上限，<=0 表示不限
}

// New 建表，不设字节上限。
func New() *Table { return &Table{bufs: map[int]*Buffer{}} }

// NewWithLimit 建表并设置存活字节的总额度，超限的 Acquire 报 ErrFull。
func NewWithLimit(maxBytes int64) *Table {
	return &Table{bufs: map[int]*Buffer{}, limit: maxBytes}
}

// Acquire 建缓冲，引用计数为 1。
func (t *Table) Acquire(id, n int) error {
	if id < 0 || n <= 0 {
		return model.ErrBadOption
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if _, ok := t.bufs[id]; ok {
		return model.ErrConflict
	}
	if t.limit > 0 && t.bytes+int64(n) > t.limit {
		return model.ErrFull
	}
	t.bufs[id] = &Buffer{ID: id, Len: n, Refs: 1}
	t.live++
	t.bytes += int64(n)
	return nil
}

// Retain 增加引用。
func (t *Table) Retain(id int) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	b, ok := t.bufs[id]
	if !ok {
		return model.ErrNotFound
	}
	b.Refs++
	return nil
}

// Release 减少引用，归零释放，返回是否已释放。
func (t *Table) Release(id int) (bool, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	b, ok := t.bufs[id]
	if !ok {
		return false, model.ErrNotFound
	}
	b.Refs--
	if b.Refs > 0 {
		return false, nil
	}
	delete(t.bufs, id)
	t.live--
	t.bytes -= int64(b.Len)
	return true, nil
}

// Refs 返回引用数。
func (t *Table) Refs(id int) int {
	t.mu.Lock()
	defer t.mu.Unlock()
	if b, ok := t.bufs[id]; ok {
		return b.Refs
	}
	return 0
}

// Live 返回存活缓冲数，用于泄漏检查。
func (t *Table) Live() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.live
}

// Bytes 返回存活缓冲的逻辑字节总数。
func (t *Table) Bytes() int64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.bytes
}
