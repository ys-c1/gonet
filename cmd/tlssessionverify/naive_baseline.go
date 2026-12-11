package main

// 本文件是修复前 internal/tlssession/tlssession.go 的事故确定性复现，
// 属于诊断对照，不是交付实现。生产路径一律使用 gonet/internal/tlssession.Store。
//
// 基线 Resume 对一张票的处理在源码上是“读出 Ticket 值副本 → 用副本判断
// Expire/Uses → 副本 Uses++ → 把副本写回 map”，四步之间没有任何同步。
// 把一次 Resume 对共享状态的访问拆成两个相位：
//
//	R：无锁读取共享 Uses 到本次调用的本地副本，并按 localUses < Max 判定；
//	W：把 localUses+1 写回共享位置（基线的 t.Uses++ 后 s.items[id] = t）。
//
// 题面观测是“Max=2，实际复用了 6 次”。最典型的并发交错是 6 个握手调用的
// R 全部先于任何一个 W 落地：6 次判断都读到初始 Uses=0，于是 6 次全部放行；
// 随后 6 个 W 各自把基于旧副本算出的 1 写回，互相覆盖，最终共享 Uses 停在 1，
// 自增丢失 5 次。真实调度里这种交错是否出现取决于窗口，但缺陷机制由
// `go test -race ./internal/tlssession/` 对修复后 Store 的并发测试兜底验证：
// 加锁后同样的 256 路风暴恰好放行 Max 次。

// NaiveIncidentReport 是基线事故回放的结构化结果。
type NaiveIncidentReport struct {
	Cap              int    `json:"cap"`
	ConcurrentCalls  int    `json:"concurrentCalls"`
	Interleaving     string `json:"interleaving"`
	NaiveReuses      int    `json:"naiveReuses"`
	FinalStoredUses  int    `json:"finalStoredUses"`
	OverCap          int    `json:"overCap"`
	LostUpdates      int    `json:"lostUpdates"`
	IncidentFidelity bool   `json:"incidentFidelity"`
}

// naiveCall 记录一次基线 Resume 调用在两个相位上的状态。
type naiveCall struct {
	localUses int
	ok        bool
}

// RunNaiveIncident 按上述交错确定性回放“上限 2 放行 6 次”的事故。
func RunNaiveIncident() NaiveIncidentReport {
	const cap, calls = 2, 6

	storedUses := 0
	invocations := make([]naiveCall, calls)

	// 相位 R：6 个并发握手的读-判断全部先发生（脚本化交错）。
	// 未过期前提由场景保证（Expire 为无穷大时钟值）。
	for i := range invocations {
		invocations[i].localUses = storedUses
		invocations[i].ok = invocations[i].localUses < cap
	}

	reuses := 0
	for i := range invocations {
		if invocations[i].ok {
			reuses++
		}
	}

	// 相位 W：逐个写回各自的旧副本增量，后写覆盖先写。
	for i := range invocations {
		storedUses = invocations[i].localUses + 1
	}

	return NaiveIncidentReport{
		Cap:              cap,
		ConcurrentCalls:  calls,
		Interleaving:     "all six read-check phases precede every write-back",
		NaiveReuses:      reuses,
		FinalStoredUses:  storedUses,
		OverCap:          reuses - cap,
		LostUpdates:      reuses - storedUses,
		IncidentFidelity: reuses == calls && reuses > cap && storedUses == 1,
	}
}
