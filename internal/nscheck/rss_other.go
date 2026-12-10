//go:build !linux

package nscheck

// ProcessRSSBytes 在非 Linux 平台不可用，返回 ok=false。
// 本项目的验收与生产环境均为 Linux；保留该桩仅为让跨平台 go test 通过。
func ProcessRSSBytes() (bytes int64, ok bool) { return 0, false }
