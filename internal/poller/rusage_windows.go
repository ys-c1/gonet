//go:build windows

package poller

// rusageCPUNS 在 Windows 上不实现（验收环境为 Linux）。
func rusageCPUNS() int64 { return 0 }
