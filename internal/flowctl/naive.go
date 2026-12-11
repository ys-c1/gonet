package flowctl

// NaiveLegacy 复现事故前的旧版流控：它只校验“单次申请”是否超过一个
// 宽松的单笔上限（96 KiB），没有把已用量与 64 KiB 的配额上限作比较。
//
// 因此在 64 KiB 上限下，一次 96 KiB 的申请会被接受，已用量冲到 96 KiB；
// 之后的每一次重试都会在记账阶段失败，而失败路径只向上返回错误码、
// 不记录任何回执——对端看到的是“申请一直被丢弃，却拿不到任何回执”。
//
// 该类型只用于确定性复现事故数字，不属于生产路径。
type NaiveLegacy struct {
	// Limit 是配置的配额上限（64 KiB）。
	Limit int
	// Burst 是旧实现真正执行的单笔上限（96 KiB）。
	Burst int
	// Used 是已接受量，可能超过 Limit。
	Used int
	// Accepted 是被接受的申请数。
	Accepted int
	// Dropped 是被静默丢弃（无回执）的申请数。
	Dropped int
	// Receipts 是旧实现留下的回执数，恒为 0。
	Receipts int
}

// Request 申请 size 字节配额。
// 返回 nil 表示接受；返回错误表示被丢弃且没有回执。
func (n *NaiveLegacy) Request(size int) error {
	if size <= 0 {
		return errBadSize()
	}
	// 旧实现只比对单笔上限，没有和 64 KiB 的 Limit 作比较，这是事故根因。
	// 因此在 64 KiB 上限下，96 KiB 的申请会被接受；而被推到 96 KiB 之后，
	// 后续任何申请都会在这里被静默丢弃（拒绝路径不生成回执）。
	if size > n.Burst || n.Used+size > n.Burst {
		n.Dropped++
		return errQuotaDrop()
	}
	n.Used += size
	n.Accepted++
	return nil
}

type naiveErr string

func (e naiveErr) Error() string { return string(e) }

func errQuotaDrop() error { return naiveErr("quota dropped without receipt") }
func errBadSize() error   { return naiveErr("bad size") }

// SilentDrops 返回无回执的丢弃数。
func (n *NaiveLegacy) SilentDrops() int {
	if n.Dropped < 0 {
		return 0
	}
	return n.Dropped
}
