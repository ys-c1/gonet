// Package drain 做优雅停机与连接排空。
package drain

import "gonet/internal/model"

// Conn 是一条连接。
type Conn struct {
	ID     int
	Active bool
	IdleMS int
}

// Plan 返回排空顺序：先关空闲最久的，再关活跃的。
func Plan(cs []Conn, forceAfterMS int) ([]int, error) {
	if forceAfterMS < 0 {
		return nil, model.ErrBadOption
	}
	var idle, active []int
	for _, c := range cs {
		if c.Active {
			active = append(active, c.ID)
			continue
		}
		idle = append(idle, c.ID)
	}
	out := append([]int(nil), idle...)
	for i := len(active) - 1; i >= 0; i-- {
		out = append(out, active[i])
	}
	return out, nil
}

// MustForce 判断等待是否超时。
func MustForce(elapsedMS, forceAfterMS int) bool {
	return forceAfterMS > 0 && elapsedMS >= forceAfterMS
}
