// Package ack 管理消息确认与超时重投。
//
// 事故中 1200 条超时未确认消息被连续重投 3 轮、200 条被重复处理，
// 重投延迟从 5 秒劣化到 80 秒。本包用两层机制收敛这些问题：
//
//   - 功能函数（Pending/Ack/Redeliver）是整数时钟的确定性状态机，
//     每条消息在首次投递之外最多重投 MaxRedeliver（=1）次，
//     额度耗尽再次超时即转入死信，不再重投；
//   - Tracker 是并发安全的生产实现：确认与超时扫描在同一把锁内做
//     状态转移，计数不重不漏；扫描只做线性遍历，外部回调在锁外执行，
//     重投延迟只取决于扫描周期而不随历史轮次放大；
//   - Dedup 是消费者侧有界幂等闸门，同一消息 ID 的业务处理在 TTL 内
//     至多执行一次，即使边界上出现重复投递也不会重复处理。
package ack

import "gonet/internal/model"

// MaxRedeliver 是每条消息允许的最大重投次数（不包含首次投递）。
//
// 验收要求“重投不超过 1 次”，因此固定为 1：首次投递后超时 → 重投 1 次；
// 重投后仍未确认 → 进入死信，任何后续扫描都不会再次重投。
const MaxRedeliver = 1

// Message 是一条待确认消息（整数时钟的轻量记录，便于确定性测试与离线推演）。
type Message struct {
	// ID 是消息唯一标识。
	ID int
	// Sent 是最近一次投递时间（首次投递或重投），单位由调用方时钟决定。
	Sent int
	// Acked 表示是否已收到确认。
	Acked bool
	// Redeliveries 是已经发生的重投次数，始终落在 [0, MaxRedeliver]。
	Redeliveries int
	// Dead 表示重投额度耗尽后仍未确认，已转入死信且不再重投。
	Dead bool
}

// Pending 返回超时未确认的消息 ID。
//
// 超时边界采用含等号判定：now-Sent >= timeout 即视为超时，
// 与历史实现一致，保证恰好在边界时刻触发。
func Pending(msgs []Message, now, timeout int) []int {
	var out []int
	for _, m := range msgs {
		if !m.Acked && now-m.Sent >= timeout {
			out = append(out, m.ID)
		}
	}
	return out
}

// Ack 标记确认。对同一 ID 重复确认是幂等的；ID 不存在时返回 model.ErrNotFound。
func Ack(msgs []Message, id int) error {
	for i := range msgs {
		if msgs[i].ID == id {
			msgs[i].Acked = true
			msgs[i].Dead = false
			return nil
		}
	}
	return model.ErrNotFound
}

// Redeliver 对所有“已超时、未确认、尚未用完重投额度”的消息执行一次重投：
// 把 Sent 重置为 now 并把 Redeliveries 加一，返回本次实际重投的条数。
//
// 已经用完唯一重投额度（Redeliveries >= MaxRedeliver）且再次超时的消息
// 被标记为 Dead（死信），本函数与后续调用都不会再重投它。
// 因此同一条消息在任意多次调用中累计重投次数至多为 MaxRedeliver。
func Redeliver(msgs []Message, now, timeout int) int {
	n := 0
	for i := range msgs {
		m := &msgs[i]
		if m.Acked || m.Dead {
			continue
		}
		if now-m.Sent < timeout {
			continue
		}
		if m.Redeliveries >= MaxRedeliver {
			m.Dead = true
			continue
		}
		m.Sent = now
		m.Redeliveries++
		n++
	}
	return n
}

// DeadIDs 返回已进入死信（重投耗尽仍未确认）且尚未确认的消息 ID。
func DeadIDs(msgs []Message) []int {
	var out []int
	for _, m := range msgs {
		if m.Dead && !m.Acked {
			out = append(out, m.ID)
		}
	}
	return out
}
