// Package tlssession 管理会话复用票。
package tlssession

import "gonet/internal/model"

// Ticket 是会话票。
type Ticket struct {
	ID     string
	Uses   int
	Max    int
	Expire int
}

// Store 是票据表。
type Store struct {
	items map[string]Ticket
}

// New 建表。
func New() *Store { return &Store{items: map[string]Ticket{}} }

// Put 保存票据。
func (s *Store) Put(t Ticket) error {
	if t.ID == "" || t.Max <= 0 || t.Expire < 0 {
		return model.ErrBadOption
	}
	s.items[t.ID] = t
	return nil
}

// Resume 尝试复用，超过使用上限或过期返回 false。
func (s *Store) Resume(id string, now int) bool {
	t, ok := s.items[id]
	if !ok || t.Expire <= now || t.Uses >= t.Max {
		return false
	}
	t.Uses++
	s.items[id] = t
	return true
}

// ReuseRatio 返回复用率：复用次数除以尝试次数。
func ReuseRatio(tries, resumed int) float64 {
	if tries <= 0 {
		return 0
	}
	return float64(resumed) / float64(tries)
}
