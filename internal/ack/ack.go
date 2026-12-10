// Package ack 管理确认与超时重投。
package ack

import "gonet/internal/model"

// Message 是一条待确认消息。
type Message struct {
	ID    int
	Sent  int
	Acked bool
}

// Pending 返回超时未确认的消息 ID。
func Pending(msgs []Message, now, timeout int) []int {
	var out []int
	for _, m := range msgs {
		if !m.Acked && now-m.Sent >= timeout {
			out = append(out, m.ID)
		}
	}
	return out
}

// Ack 标记确认。
func Ack(msgs []Message, id int) error {
	for i := range msgs {
		if msgs[i].ID == id {
			msgs[i].Acked = true
			return nil
		}
	}
	return model.ErrNotFound
}

// Redeliver 把超时消息重置发送时间，返回重投条数。
func Redeliver(msgs []Message, now, timeout int) int {
	n := 0
	for i := range msgs {
		if !msgs[i].Acked && now-msgs[i].Sent >= timeout {
			msgs[i].Sent = now
			n++
		}
	}
	return n
}
