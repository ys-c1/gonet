// Package halfclose 实现半关闭状态机。
package halfclose

import "gonet/internal/model"

// State 是连接状态。
type State int

const (
	Open State = iota
	ReadClosed
	WriteClosed
	BothClosed
)

// Shutdown 关闭一个方向。
func Shutdown(s State, write bool) (State, error) {
	switch s {
	case Open:
		if write {
			return WriteClosed, nil
		}
		return ReadClosed, nil
	case ReadClosed:
		if write {
			return BothClosed, nil
		}
		return 0, model.ErrBadOption
	case WriteClosed:
		if !write {
			return BothClosed, nil
		}
		return 0, model.ErrBadOption
	case BothClosed:
		return 0, model.ErrClosed
	}
	return 0, model.ErrBadOption
}

// CanRead 判断还能否读。
func CanRead(s State) bool { return s == Open || s == WriteClosed }

// CanWrite 判断还能否写。
func CanWrite(s State) bool { return s == Open || s == ReadClosed }
