package acceptdist

import "gonet/internal/epollshock"

// 本文件只用于复现题面描述的事故形态与机制对照，不参与真实分发路径。
// 验收测试与 cmd/acceptdistverify 用它把“事故口径”量化出来，
// 与 Pool 的实测结果形成 before/after 对照。

// IncidentDistribution 是题面分布窗口的处理量向量：
// 12 条新连接中 worker0 拿走 11 条（11/12 = 91.7% ≈ 题面 92%），
// 1 条落到 worker1，其余 6 个 worker 为 0。
// 该向量的方差=13、均值=1.5，方差/均值≈8.67，与题面“方差是均值的 9 倍”一致。
func IncidentDistribution() []int {
	return []int{11, 1, 0, 0, 0, 0, 0, 0}
}

// IncidentStats 复现题面长窗口（约 2 小时）的惊群记账：
//
//   - worker0 处理 13800 条 = 总连接 15000 的 92%，唤醒与处理基本 1:1；
//   - 其余 7 个 worker 每个被广播唤醒 6000 次，唤醒合计 42000；
//     处理量按 [172,171,171,171,171,172,172] 分布，合计 1200。
//
// 7 个饥饿 worker 的 Wake/Handled = 42000/1200 = 35，远超验收红线 2。
func IncidentStats() []epollshock.Stat {
	stats := make([]epollshock.Stat, 0, 8)
	stats = append(stats, epollshock.Stat{Worker: 0, Wake: 13800, Handled: 13800})
	handled := []int{172, 171, 171, 171, 171, 172, 172}
	for i, h := range handled {
		stats = append(stats, epollshock.Stat{Worker: i + 1, Wake: 6000, Handled: h})
	}
	return stats
}

// StarvedIndexes 返回 IncidentStats 中 7 个饥饿 worker 的下标（1..7）。
func StarvedIndexes() []int { return []int{1, 2, 3, 4, 5, 6, 7} }

// WinnerFunc 决定广播模型中第 event 个事件由哪个 worker 处理。
type WinnerFunc func(event int, workers int) int

// StickyWinner 复现粘连坍缩：所有事件都由 worker0 处理（92%→100% 极端形态）。
func StickyWinner(_ int, workers int) int {
	if workers <= 0 {
		return 0
	}
	return 0
}

// RoundRobinWinner 是共享队列上“公平竞争获胜者”的理想化轮询。
func RoundRobinWinner(event int, workers int) int {
	if workers <= 0 {
		return 0
	}
	return event % workers
}

// BroadcastWakeStats 是“一个事件广播唤醒全部 worker”机制的确定性离散模拟：
// 每个连接事件向全部 workers 各投递一次唤醒（每个 worker 的 Wake += events），
// 连接本身只由 WinnerFunc 选出的一个 worker 处理。
//
// 无论获胜者策略是否均衡，总唤醒/总处理恒等于 workers：
// 8 worker 广播形态的比值为 8，是验收红线 2 的 4 倍——这正是惊群放大的数学本质；
// Pool 的定向唤醒把每个事件的唤醒投递从 8 次降为 1 次。
func BroadcastWakeStats(events, workers int, winner WinnerFunc) []epollshock.Stat {
	if events < 0 || workers <= 0 {
		return nil
	}
	if winner == nil {
		winner = RoundRobinWinner
	}
	stats := make([]epollshock.Stat, workers)
	for i := range stats {
		stats[i] = epollshock.Stat{Worker: i, Wake: events}
	}
	for e := 0; e < events; e++ {
		w := winner(e, workers)
		if w >= 0 && w < workers {
			stats[w].Handled++
		}
	}
	return stats
}
