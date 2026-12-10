// Package backlog 管理连接等待队列与溢出策略。
package backlog

import "gonet/internal/model"

// Queue 是等待队列。
type Queue struct {
	cap      int
	items    []int
	rejected int
	dropOld  bool
}

// New 建队列，dropOld 表示溢出丢最旧。
func New(cap int, dropOld bool) (*Queue, error) {
	if cap <= 0 {
		return nil, model.ErrBadOption
	}
	return &Queue{cap: cap, dropOld: dropOld}, nil
}

// Push 入队，返回是否被接受。
func (q *Queue) Push(id int) bool {
	if len(q.items) < q.cap {
		q.items = append(q.items, id)
		return true
	}
	q.rejected++
	if !q.dropOld {
		return false
	}
	q.items = q.items[1:]
	q.items = append(q.items, id)
	return true
}

// Pop 取出最早一个。
func (q *Queue) Pop() (int, bool) {
	if len(q.items) == 0 {
		return 0, false
	}
	id := q.items[0]
	q.items = q.items[1:]
	return id, true
}

// Len 返回长度；Rejected 返回拒绝数。
func (q *Queue) Len() int      { return len(q.items) }
func (q *Queue) Rejected() int { return q.rejected }
