package cgroup

import "runtime"

// ProcessMemoryBytes 返回 Go 运行时当前在管的内存字节估计，
// 用于和 Quota 的准入计数做交叉核对。
//
// 口径为 HeapAlloc + StackInuse + MCacheInuse + MSpanInuse，
// 即运行时已从 OS 获得并在用的主要内存；它包含运行时自身开销，
// 因此会略大于 Quota.UsedBytes（只统计被托管的申请）。
func ProcessMemoryBytes() int64 {
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	return int64(ms.HeapAlloc + ms.StackInuse + ms.MCacheInuse + ms.MSpanInuse)
}

// HeapAllocBytes 返回当前堆上已分配对象的字节数（runtime.MemStats.HeapAlloc）。
func HeapAllocBytes() int64 {
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	return int64(ms.HeapAlloc)
}
