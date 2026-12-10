// Package offset 管理消费位点与提交。
package offset

import "gonet/internal/model"

// Store 是位点表。
type Store struct {
	committed map[string]int
}

// New 建表。
func New() *Store { return &Store{committed: map[string]int{}} }

// Commit 提交位点，不允许倒退。
func (s *Store) Commit(topic string, off int) error {
	if topic == "" || off < 0 {
		return model.ErrBadOption
	}
	if cur, ok := s.committed[topic]; ok && off < cur {
		return model.ErrConflict
	}
	s.committed[topic] = off
	return nil
}

// Committed 返回已提交位点。
func (s *Store) Committed(topic string) (int, bool) {
	v, ok := s.committed[topic]
	return v, ok
}

// Lag 返回积压条数。
func (s *Store) Lag(topic string, high int) int {
	v, ok := s.committed[topic]
	if !ok {
		return high
	}
	if high < v {
		return 0
	}
	return high - v
}
