//go:build linux

package cgroup

import (
	"bufio"
	"os"
	"strconv"
	"strings"
)

// RSSBytes 读取当前进程的常驻物理内存（/proc/self/status 的 VmRSS，单位字节）。
// 这是内核视角的真实驻留量，可与 Quota 计数交叉验证“内存统计准确”。
func RSSBytes() (int64, error) {
	f, err := os.Open("/proc/self/status")
	if err != nil {
		return 0, err
	}
	defer f.Close()

	sc := bufio.NewScanner(f)
	// 单行很短，默认 64K 缓冲足够；显式放宽以防万一。
	sc.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	for sc.Scan() {
		line := sc.Text()
		if !strings.HasPrefix(line, "VmRSS:") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 2 {
			return 0, ErrRSSUnavailable
		}
		kib, err := strconv.ParseInt(fields[1], 10, 64)
		if err != nil {
			return 0, err
		}
		return kib * 1024, nil
	}
	if err := sc.Err(); err != nil {
		return 0, err
	}
	return 0, ErrRSSUnavailable
}
