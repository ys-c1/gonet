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

// String 返回状态名，便于测试与日志断言。
func (s State) String() string {
	switch s {
	case Open:
		return "Open"
	case ReadClosed:
		return "ReadClosed"
	case WriteClosed:
		return "WriteClosed"
	case BothClosed:
		return "BothClosed"
	default:
		return "Unknown"
	}
}

// Shutdown 关闭一个方向：write=true 关写端，write=false 关读端。
// 重复关闭同一方向返回 model.ErrBadOption，已全关返回 model.ErrClosed，
// 出错时状态保持不变。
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
