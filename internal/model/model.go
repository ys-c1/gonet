// Package model 放共用类型与错误。
package model

import "errors"

var (
	ErrBadOption = errors.New("参数非法")
	ErrFull      = errors.New("容量不足")
	ErrNotFound  = errors.New("不存在")
	ErrConflict  = errors.New("冲突")
	ErrClosed    = errors.New("已关闭")
)
