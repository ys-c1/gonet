// Package connpool 管理连接复用与耗尽。
package connpool

import "gonet/internal/model"

// Pool 是连接池。
type Pool struct {
	max   int
	idle  []int
	inUse int
	wait  int
}

// New 建池。
func New(max int) (*Pool, error) {
	if max <= 0 {
		return nil, model.ErrBadOption
	}
	return &Pool{max: max}, nil
}

// Get 取连接，无空闲且已达上限返回 ErrFull 并记等待。
func (p *Pool) Get() (int, error) {
	if n := len(p.idle); n > 0 {
		id := p.idle[n-1]
		p.idle = p.idle[:n-1]
		p.inUse++
		return id, nil
	}
	if p.inUse >= p.max {
		p.wait++
		return 0, model.ErrFull
	}
	p.inUse++
	return p.inUse, nil
}

// Put 归还连接。
func (p *Pool) Put(id int) {
	if p.inUse > 0 {
		p.inUse--
	}
	p.idle = append(p.idle, id)
}

// InUse 返回在用数；Waits 返回等待次数。
func (p *Pool) InUse() int  { return p.inUse }
func (p *Pool) Waits() int  { return p.wait }
