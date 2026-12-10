// Package cgroup 检查内存与 CPU 限额。
package cgroup

// Limit 是一条限额。
type Limit struct {
	MemoryMB int
	CPUCores float64
}

// Usage 是当前用量。
type Usage struct {
	MemoryMB int
	CPUShare float64
}

// Check 判断是否超限，返回超出的维度。
func Check(l Limit, u Usage) (bool, string) {
	if l.MemoryMB > 0 && u.MemoryMB > l.MemoryMB {
		return true, "memory"
	}
	if l.CPUCores > 0 && u.CPUShare > l.CPUCores {
		return true, "cpu"
	}
	return false, ""
}

// Headroom 返回内存余量。
func Headroom(l Limit, u Usage) int {
	if l.MemoryMB <= 0 || u.MemoryMB >= l.MemoryMB {
		return 0
	}
	return l.MemoryMB - u.MemoryMB
}

// Valid 判断限额是否合法。
func Valid(l Limit) bool { return l.MemoryMB > 0 || l.CPUCores > 0 }
