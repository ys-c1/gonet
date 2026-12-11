package flowctl

// Exchange 是一段申请/重试序列的聚合结果，用于把事故还原成可复现的数字。
//
// 一个场景由若干次申请组成：旧实现在“单笔申请量 > 单笔上限”时拒绝，
// 却不与配额上限比较，于是越界接受之后每一次重试都会被静默丢弃；
// 新实现让超限申请当场被拒并回执，正常申请按余额授予或拒绝，
// 每次申请都恰好产生一个回执。
type Exchange struct {
	// Limit 是配额上限。
	Limit int
	// Requests 是序列中的申请总数，恒等于 Receipts。
	Requests int
	// Accepted 是被接受的申请数。
	Accepted int
	// Rejected 是被拒绝的申请数。
	Rejected int
	// SilentDrops 是被丢弃但没有回执的申请数（旧实现专有）。
	SilentDrops int
	// Receipts 是实际留下的回执数。
	Receipts int
	// Used 是序列结束时的已用量。
	Used int
	// PeakUsed 是序列过程中的最大已用量。
	PeakUsed int
	// OverLimitAccepted 是“申请量超过配额上限却被接受”的次数。
	OverLimitAccepted int
}

// Oversubscribed 报告序列中是否出现过越界接受或静默丢弃。
func (e Exchange) Oversubscribed() bool {
	return e.OverLimitAccepted > 0 || e.SilentDrops > 0
}

// Balanced 报告收尾是否回到零已用且记账自洽。
func (e Exchange) Balanced() bool {
	return e.Used == 0 && e.Requests == e.Receipts && e.SilentDrops == 0
}

// ReplayNaive 用旧实现重放一段申请序列。
//
// 先申请一次 oversize（旧实现越界接受，已用量冲到 oversize），
// 再按 size 重试 retries 次。返回值忠实反映越界接受与无回执丢弃。
func ReplayNaive(limit, oversize, retries, size int) Exchange {
	legacy := &NaiveLegacy{Limit: limit, Burst: oversize}
	e := Exchange{Limit: limit}
	apply := func(n int) {
		e.Requests++
		if legacy.Request(n) != nil {
			e.Rejected++
			e.SilentDrops++
			return
		}
		e.Accepted++
		if n > limit {
			e.OverLimitAccepted++
		}
		if legacy.Used > e.PeakUsed {
			e.PeakUsed = legacy.Used
		}
	}
	apply(oversize)
	for i := 0; i < retries; i++ {
		apply(size)
	}
	e.Used = legacy.Used
	e.Receipts = legacy.Receipts
	return e
}

// ReplayFixed 用 Quota 重放同一段申请序列。
//
// 超限申请当场被拒并回执，已用量不会被推过上限，因此随后的重试
// 都能被正常授予。每次申请恰好留下一个回执。
func ReplayFixed(limit, oversize, retries, size int) Exchange {
	q, err := NewQuota(limit)
	if err != nil {
		return Exchange{Limit: limit}
	}
	e := Exchange{Limit: limit}
	apply := func(n int) {
		r := q.Request(n)
		e.Requests++
		if r.Granted() {
			e.Accepted++
			// 序列只关心判定本身，申请到的配额立即归还，模拟短事务。
			q.Release(r.Requested)
		} else {
			e.Rejected++
		}
		if r.Seq == 0 {
			e.SilentDrops++
		}
		if r.Used > e.PeakUsed {
			e.PeakUsed = r.Used
		}
	}
	apply(oversize)
	for i := 0; i < retries; i++ {
		apply(size)
	}
	e.Used = q.Used()
	e.Receipts = int(q.Stats().Receipts)
	return e
}
