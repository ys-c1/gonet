package flowctl

import "unsafe"

// 结构体大小以 unsafe.Sizeof 为准，避免手写常量随字段调整而漂移。
func receiptBytes() int        { return int(unsafe.Sizeof(Receipt{})) }
func structOverheadBytes() int { return int(unsafe.Sizeof(Quota{})) }
func shardOverheadBytes() int  { return int(unsafe.Sizeof(receiptShard{})) }

// ObjectFixedBytes 返回单个 Quota 的固定内存成本：
// 结构体、分片头与默认容量的回执缓冲，构造时一次分配、之后不再增长。
func ObjectFixedBytes() int { return capacityCost(DefaultReceiptCapacity) }

// ReceiptBytes 返回单条回执的字节数。
func ReceiptBytes() int { return receiptBytes() }
