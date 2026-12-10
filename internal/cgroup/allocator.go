package cgroup

import (
	"context"

	"gonet/internal/model"
)

// Allocator 在 Quota 的准入保护下分配真实内存。
//
// Alloc 先向 Quota 申请额度，只有准入成功才调用 make 触达运行时分配；
// Free 释放切片并归还额度。于是被托管的真实驻留内存与配额计数严格对应：
// 限额是分配路径上的硬边界，而不是轮询 RSS 后才发现的软目标。
// 事故中“申请 1.2GB、实际拿到 1.2GB、8 秒后才被限制”的链路在这一层
// 不可能发生——越界的 Alloc 在 make 之前就返回 ErrQuotaExceeded。
type Allocator struct {
	q *Quota
}

// NewAllocator 绑定一个 Quota 构造 Allocator。
func NewAllocator(q *Quota) *Allocator {
	return &Allocator{q: q}
}

// Quota 返回底层准入控制器。
func (a *Allocator) Quota() *Quota { return a.q }

// Alloc 分配 n 字节的零值切片并计入配额。
// n 必须为正；超出硬限额时返回 ErrQuotaExceeded 且不触达任何分配。
// 若运行时分配异常（例如 n 超出可分配范围），计入 OOM 并回滚额度。
func (a *Allocator) Alloc(n int) ([]byte, error) {
	if n <= 0 {
		return nil, model.ErrBadOption
	}
	if err := a.q.Acquire(int64(n)); err != nil {
		return nil, err
	}
	b, ok := makeByteSlice(n)
	if !ok {
		// 理论上准入已封顶，只有极端非法 n 才会走到这里。
		a.q.recordOOM()
		_ = a.q.Release(int64(n))
		return nil, ErrOOM
	}
	return b, nil
}

// AllocWait 是阻塞版 Alloc：额度不足时等待，语义同 Quota.AcquireWait。
func (a *Allocator) AllocWait(ctx context.Context, n int) ([]byte, error) {
	if n <= 0 {
		return nil, model.ErrBadOption
	}
	if err := a.q.AcquireWait(ctx, int64(n)); err != nil {
		return nil, err
	}
	b, ok := makeByteSlice(n)
	if !ok {
		a.q.recordOOM()
		_ = a.q.Release(int64(n))
		return nil, ErrOOM
	}
	return b, nil
}

// Free 归还切片占用的额度。nil 安全。
//
// 调用方应传入 Alloc/AllocWait 返回的原始切片（不要传重切片），
// 并保证每个切片只 Free 一次、之后不再使用；配对错误会返回
// model.ErrConflict 且不改动计数。
func (a *Allocator) Free(b []byte) error {
	if b == nil {
		return nil
	}
	return a.q.Release(int64(len(b)))
}

// makeByteSlice 分配字节切片，并把可恢复的 makeslice  panic 转成失败。
// 运行时真正的 OOM（runtime.throw）不可恢复，但准入封顶后不会由
// 本组件的申请触发。
func makeByteSlice(n int) (b []byte, ok bool) {
	defer func() {
		if recover() != nil {
			b = nil
			ok = false
		}
	}()
	return make([]byte, n), true
}
