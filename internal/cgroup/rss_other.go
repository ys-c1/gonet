//go:build !linux

package cgroup

// RSSBytes 在非 Linux 平台退化为 Go 运行时内存估计，
// 保证包在所有平台可编译、测试可运行。
func RSSBytes() (int64, error) {
	return ProcessMemoryBytes(), nil
}
