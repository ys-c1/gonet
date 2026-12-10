// Package nscheck 检查命名空间隔离。
//
// 事故背景：四个容器名义上分属四个命名空间，但网络维度共用了同一个 Net
// 标识，导致四个容器落在同一个网络端口空间里，同端口绑定互相冲突（累计
// 120 次），而旧的字符串相等判断只能一对一对看，排查花了两小时。
//
// 本包提供两层能力：
//
//   - 纯函数检测：Audit 对任意一组命名空间做全量两两比对，输出精确到
//     “哪个维度、哪个共享标识、哪些名字在共享”的 Report，结果确定性、
//     无副作用，可在并发下重复调用且结论一致；
//   - 并发安全的身份分配：Manager 在启动路径上为每个容器分配四个维度
//     各自唯一的标识并做准入去重，从源头保证已注册拓扑的共享维度恒为 0。
//
// 验收口径（见 cmd/nsverify）：四命名空间拓扑共享维度为 0、引导耗时
// 不超过 100ms、进程 RSS 不超过 16MiB、并发启动检测一致，并且在命名
// 空间边界上长期 churn 运行无泄漏、无竞态。
package nscheck

// Namespace 是一组命名空间标记。四个字段分别对应 Linux 的
// PID / Network / Mount / UTS 命名空间身份（在本骨架中用标识字符串
// 模拟内核 inode 号；真实系统里这些值来自 /proc/<pid>/ns/<type>）。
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
