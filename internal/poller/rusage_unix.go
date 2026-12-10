//go:build !windows

package poller

import "syscall"

// rusageCPUNS 返回当前进程累计的用户态+内核态 CPU 时间（纳秒）。
func rusageCPUNS() int64 {
	var ru syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &ru); err != nil {
		return 0
	}
	return int64(ru.Utime.Sec)*1_000_000_000 + int64(ru.Utime.Usec)*1_000 +
		int64(ru.Stime.Sec)*1_000_000_000 + int64(ru.Stime.Usec)*1_000
}
