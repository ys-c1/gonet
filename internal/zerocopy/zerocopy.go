// Package zerocopy 管理引用计数与释放时机。
package zerocopy

import "gonet/internal/model"

// Buffer 是共享缓冲。
type Buffer struct {
	ID   int
	Len  int
	Refs int
}

// Table 管缓冲生命周期。
type Table struct {
	bufs map[int]*Buffer
}

// New 建表。
func New() *Table { return &Table{bufs: map[int]*Buffer{}} }

// Acquire 建缓冲，引用计数为 1。
func (t *Table) Acquire(id, n int) error {
	if id < 0 || n <= 0 {
		return model.ErrBadOption
	}
	if _, ok := t.bufs[id]; ok {
		return model.ErrConflict
	}
	t.bufs[id] = &Buffer{ID: id, Len: n, Refs: 1}
	return nil
}

// Retain 增加引用。
func (t *Table) Retain(id int) error {
	b, ok := t.bufs[id]
	if !ok {
		return model.ErrNotFound
	}
	b.Refs++
	return nil
}

// Release 减少引用，归零释放，返回是否已释放。
func (t *Table) Release(id int) (bool, error) {
	b, ok := t.bufs[id]
	if !ok {
		return false, model.ErrNotFound
	}
	b.Refs--
	if b.Refs <= 0 {
		delete(t.bufs, id)
		return true, nil
	}
	return false, nil
}

// Refs 返回引用数。
func (t *Table) Refs(id int) int {
	if b, ok := t.bufs[id]; ok {
		return b.Refs
	}
	return 0
}
