//go:build linux

package nscheck

import (
	"bufio"
	"os"
	"strconv"
	"strings"
)

// ProcessRSSBytes 读取当前进程的常驻内存集 VmRSS（字节）。
// 验收工具用它核对“内存不超过 16MB”的进程级口径；
// 读不到 /proc/self/status 时返回 ok=false，调用方按平台跳过而非误判。
func ProcessRSSBytes() (bytes int64, ok bool) {
	f, err := os.Open("/proc/self/status")
	if err != nil {
		return 0, false
	}
	defer f.Close()

	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := sc.Text()
		if !strings.HasPrefix(line, "VmRSS:") {
			continue
		}
		fields := strings.Fields(line) // 形如 ["VmRSS:", "4128", "kB"]
		if len(fields) < 2 {
			return 0, false
		}
		kb, err := strconv.ParseInt(fields[1], 10, 64)
		if err != nil {
			return 0, false
		}
		return kb * 1024, true
	}
	return 0, false
}
