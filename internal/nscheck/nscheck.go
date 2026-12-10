// Package nscheck 检查命名空间隔离。
package nscheck

// Namespace 是一组命名空间标记。
type Namespace struct {
	PID, Net, Mount, UTS string
}

// Isolated 判断两组是否完全隔离。
func Isolated(a, b Namespace) bool {
	return a.PID != b.PID && a.Net != b.Net && a.Mount != b.Mount && a.UTS != b.UTS
}

// Shared 返回共享的维度名。
func Shared(a, b Namespace) []string {
	var out []string
	if a.PID == b.PID {
		out = append(out, "pid")
	}
	if a.Net == b.Net {
		out = append(out, "net")
	}
	if a.Mount == b.Mount {
		out = append(out, "mount")
	}
	if a.UTS == b.UTS {
		out = append(out, "uts")
	}
	return out
}
