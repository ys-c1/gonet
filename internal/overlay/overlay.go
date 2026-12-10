// Package overlay 解析多层镜像的层叠可见性。
//
// 入参 Layer 切片按自底向上的顺序排列（下标 0 是最底层）。每层有两类条目：
// Files 是该层实际写入（新增或覆盖）的路径，White 是删除标记（whiteout），
// 表示该路径在这一层被删除，下层同名文件不再可见。合并按 OCI 镜像与
// overlayfs 的层叠规则自底向上逐层折叠：先应用本层 White 删除，再应用本层
// Files 写入；因此高层的 Files 可以让更早被 White 删掉的路径重新出现，
// 而任何一层的 White 都会遮蔽所有更低层的同名路径。
//
// Resolve 是无状态纯函数：不修改入参、不保留全局状态，每次调用使用独立
// map，多个 goroutine 并发调用同一个 Layer 切片也是安全的。需要累计计数时
// 使用 Merger，它在 ResolveReport 的明细之上用原子计数器汇总并发合并。
package overlay

import (
	"sort"
	"sync/atomic"

	"gonet/internal/model"
)

// Layer 是一层镜像。
type Layer struct {
	ID    string
	Files []string // 本层写入的路径（允许同层重复，重复条目折叠为一个可见项）
	White []string // 本层的删除标记路径（允许重复，重复标记幂等）
}

// Report 是一次合并的计数明细，用来核对去重与删除标记是否按预期生效。
type Report struct {
	Layers         int // 参与合并的层数
	FileEntries    int // 各层 Files 条目总数（重复条目逐条计入）
	WhiteEntries   int // 各层 White 条目总数（重复标记逐条计入）
	DuplicateFiles int // 写入时路径已在可见集合中的条目数（同层重复与跨层覆盖都计入）
	WhiteHits      int // 删除标记执行时命中当前可见集合的次数（真正删掉的路径数）
	Visible        int // 合并结束后的可见路径数
}

// merge 是核心折叠过程，返回最终可见集合与计数明细。
// 时间复杂度 O(所有条目总数) 的期望线性时间；额外空间 O(不同文件路径数)。
func merge(layers []Layer) (map[string]struct{}, Report, error) {
	if len(layers) == 0 {
		return nil, Report{}, model.ErrBadOption
	}
	var rep Report
	rep.Layers = len(layers)

	fileHint := 0
	for _, l := range layers {
		rep.FileEntries += len(l.Files)
		rep.WhiteEntries += len(l.White)
		fileHint += len(l.Files)
	}

	// 用空结构体作为集合值，比 map[string]bool 少存一个值字节；
	// 按 Files 条目总数预分配桶，避免大规模场景下 map 反复扩容。
	visible := make(map[string]struct{}, fileHint)

	for _, l := range layers {
		// 删除标记先于本层文件生效：White 针对的是更低层（以及本层先前状态），
		// 同一路径若同时出现在本层 White 与 Files 中，以 Files 的最终写入为准。
		for _, w := range l.White {
			if _, ok := visible[w]; ok {
				delete(visible, w)
				rep.WhiteHits++
			}
		}
		for _, f := range l.Files {
			if _, exists := visible[f]; exists {
				// 同层重复或上层覆盖下层：路径只保留一个可见项，条目计入重复。
				rep.DuplicateFiles++
				continue
			}
			visible[f] = struct{}{}
		}
	}
	return visible, rep, nil
}

// Resolve 自底向上合并，返回最终可见文件路径。
// 返回顺序不保证（来自 map 遍历）；需要确定顺序用 ResolveSorted。
// 空层（len(layers)==0）返回 model.ErrBadOption。
func Resolve(layers []Layer) ([]string, error) {
	visible, _, err := merge(layers)
	if err != nil {
		return nil, err
	}
	out := make([]string, 0, len(visible))
	for f := range visible {
		out = append(out, f)
	}
	return out, nil
}

// ResolveReport 与 Resolve 语义完全相同，额外返回本次合并的计数明细。
func ResolveReport(layers []Layer) ([]string, Report, error) {
	visible, rep, err := merge(layers)
	if err != nil {
		return nil, Report{}, err
	}
	out := make([]string, 0, len(visible))
	for f := range visible {
		out = append(out, f)
	}
	rep.Visible = len(out)
	return out, rep, nil
}

// ResolveSorted 返回按字典序排序后的可见路径，便于调用方做确定性的精确比对。
func ResolveSorted(layers []Layer) ([]string, error) {
	out, err := Resolve(layers)
	if err != nil {
		return nil, err
	}
	sort.Strings(out)
	return out, nil
}

// UpperWins 判断上层路径 upper 是否在层叠合并中覆盖下层路径 lower。
// 合并按完整路径名裁决：只有上下层出现同一条非空路径时，上层条目才遮蔽
// 下层同名文件；路径不同则各自保留，不存在覆盖关系。
func UpperWins(upper, lower string) bool {
	return upper != "" && upper == lower
}

// Stats 是 Merger 的累计计数快照，字段在并发合并结束后可直接核对。
type Stats struct {
	Merges         int64 // 成功完成的合并次数
	Failures       int64 // 因非法输入失败的合并次数
	FileEntries    int64 // 累计的 Files 条目数
	WhiteEntries   int64 // 累计的 White 条目数
	DuplicateFiles int64 // 累计被折叠的重复文件条目数
	WhiteHits      int64 // 累计命中的删除标记数
	VisibleTotal   int64 // 每次合并最终可见数之和
}

// Merger 是带累计计数的并发安全合并器。
// 单次合并仍调用无状态的 ResolveReport；Merger 只负责用原子计数器汇总，
// 不持有任何跨合并的可见集合，因此长跑不会随合并次数增长内存。
type Merger struct {
	merges         atomic.Int64
	failures       atomic.Int64
	fileEntries    atomic.Int64
	whiteEntries   atomic.Int64
	duplicateFiles atomic.Int64
	whiteHits      atomic.Int64
	visibleTotal   atomic.Int64
}

// NewMerger 创建一个零状态的计数合并器。
func NewMerger() *Merger { return &Merger{} }

// Resolve 执行一次合并并把本次 Report 累加到计数器；失败只累加 Failures。
// 多个 goroutine 可并发调用同一 Merger，计数不重不漏。
func (m *Merger) Resolve(layers []Layer) ([]string, Report, error) {
	out, rep, err := ResolveReport(layers)
	if err != nil {
		m.failures.Add(1)
		return nil, Report{}, err
	}
	m.merges.Add(1)
	m.fileEntries.Add(int64(rep.FileEntries))
	m.whiteEntries.Add(int64(rep.WhiteEntries))
	m.duplicateFiles.Add(int64(rep.DuplicateFiles))
	m.whiteHits.Add(int64(rep.WhiteHits))
	m.visibleTotal.Add(int64(rep.Visible))
	return out, rep, nil
}

// Stats 返回当前累计计数的一致快照（各字段分别原子读取）。
func (m *Merger) Stats() Stats {
	return Stats{
		Merges:         m.merges.Load(),
		Failures:       m.failures.Load(),
		FileEntries:    m.fileEntries.Load(),
		WhiteEntries:   m.whiteEntries.Load(),
		DuplicateFiles: m.duplicateFiles.Load(),
		WhiteHits:      m.whiteHits.Load(),
		VisibleTotal:   m.visibleTotal.Load(),
	}
}
