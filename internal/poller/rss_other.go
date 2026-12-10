//go:build !linux

package poller

// readRSSBytes 在非 Linux 平台不提供 RSS 读数（验收环境为 Linux）。
func readRSSBytes() int64 { return 0 }
