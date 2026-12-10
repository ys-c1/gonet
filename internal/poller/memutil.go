package poller

import "runtime"

// runtimeMemStats 只保留验收需要的运行时内存字段。
type runtimeMemStats struct {
	HeapAlloc    uint64
	HeapSys      uint64
	Sys          uint64
	NumGoroutine int
}

func readMemStats(m *runtimeMemStats, forceGC bool) {
	if forceGC {
		runtime.GC()
	}
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	m.HeapAlloc = ms.HeapAlloc
	m.HeapSys = ms.HeapSys
	m.Sys = ms.Sys
	m.NumGoroutine = runtime.NumGoroutine()
}

// readRSSMiB 返回进程常驻内存（RSS）MiB；非 Linux 平台返回 0（仅诊断项）。
func readRSSMiB() float64 {
	return float64(readRSSBytes()) / float64(MiB)
}
