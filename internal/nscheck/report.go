package nscheck

import (
	"fmt"
	"sort"
	"strings"
)

// Named 是带名字的命名空间样本。Name 通常是容器 ID 或业务名，
// 只用于报告定位；为空时 Audit 用 #序号 兜底。
type Named struct {
	Name string
	NS   Namespace
}

// Violation 描述一个被至少两个命名空间共享的“维度 + 标识”组。
// 事故里四个容器共用同一个 Net 标识时，恰好产生一条 Dimension=="net"、
// Members 为四个容器名的 Violation，根因可直接读出。
type Violation struct {
	// Dimension 是共享维度名（pid/net/mount/uts）。
	Dimension string
	// Value 是被共享的维度标识；空字符串表示双方都未配置该维度，
	// 同样属于共享（零值 Namespace 不能视为隔离）。
	Value string
	// Members 是共享该标识的命名空间名字，按输入顺序排列。
	Members []string
}

// PairResult 是一对命名空间的逐维比对结果。
type PairResult struct {
	A      string
	B      string
	Shared []string // 共享维度，按规范顺序；空切片表示这一对完全隔离
}

// Report 是一次全量隔离审计的确定性结果。
//
// Audit 是纯函数：相同输入必然得到相同 Report（Violation 与 PairResult
// 的顺序都已规范化），因此并发启动期间各自调用 Audit 拿到的结论可以
// 直接逐字比较，这是“并发启动时检测一致”的判定依据。
type Report struct {
	// Total 是受检命名空间数量。
	Total int
	// Pairs 是两两组合数 C(Total,2)。
	Pairs int
	// PairResults 按输入顺序给出每一对的比对结果。
	PairResults []PairResult
	// Violations 是所有共享组，先按维度规范序、再按标识值排序。
	Violations []Violation

	// SharedGroupCount 是共享组数量，等于 len(Violations)。
	// 验收口径“共享维度为 0”即该值为 0。
	SharedGroupCount int
	// SharedPairDimensions 是所有名字对的共享维度计数之和。
	// 例：4 个命名空间全部共用 net 时，6 对组合各共享 1 维，值为 6。
	SharedPairDimensions int
	// SharedPairs 是至少存在一个共享维度的名字对数量。
	SharedPairs int

	// Isolated 为 true 当且仅当没有任何共享组（所有名字对四维全不同）。
	Isolated bool
}

// Audit 对一组命名空间做全量审计，返回精确到共享组的报告。
// 该函数不修改入参、不依赖全局状态，可被任意 goroutine 并发调用。
func Audit(list []Named) Report {
	n := len(list)
	pairs := n * (n - 1) / 2
	r := Report{
		Total:       n,
		Pairs:       pairs,
		PairResults: make([]PairResult, 0, pairs),
		Violations:  []Violation{},
	}

	labels := make([]string, n)
	// groups[k][value] = 持有该维度标识的样本下标（输入顺序）。
	groups := [4]map[string][]int{}
	for k := range groups {
		groups[k] = map[string][]int{}
	}
	for i, item := range list {
		labels[i] = labelOf(item, i)
		values := item.NS.Values()
		for k, v := range values {
			groups[k][v] = append(groups[k][v], i)
		}
	}

	// 两两比对，复用骨架已有的 Shared 判定（保持其语义与输出顺序）。
	for i := 0; i < n; i++ {
		for j := i + 1; j < n; j++ {
			shared := Shared(list[i].NS, list[j].NS)
			if len(shared) > 0 {
				r.SharedPairs++
				r.SharedPairDimensions += len(shared)
			}
			r.PairResults = append(r.PairResults, PairResult{
				A:      labels[i],
				B:      labels[j],
				Shared: shared,
			})
		}
	}

	// 汇总共享组：同一 (维度, 标识) 被 ≥2 个样本持有即一条违例。
	for k, dim := range Dimensions {
		for value, idxs := range groups[k] {
			if len(idxs) < 2 {
				continue
			}
			members := make([]string, 0, len(idxs))
			for _, idx := range idxs {
				members = append(members, labels[idx])
			}
			r.Violations = append(r.Violations, Violation{
				Dimension: dim,
				Value:     value,
				Members:   members,
			})
		}
	}
	sortViolations(r.Violations)

	r.SharedGroupCount = len(r.Violations)
	r.Isolated = r.SharedGroupCount == 0
	return r
}

// sortViolations 按维度规范序、再按标识值排序；Members 保持输入顺序。
func sortViolations(vs []Violation) {
	sort.SliceStable(vs, func(i, j int) bool {
		di, dj := dimIndex(vs[i].Dimension), dimIndex(vs[j].Dimension)
		if di != dj {
			return di < dj
		}
		return vs[i].Value < vs[j].Value
	})
}

// Canonical 返回与时间、map 遍历无关的规范化结论串，
// 供并发检测一致性做逐字比较，也适合写入日志/快照。
func (r Report) Canonical() string {
	var b strings.Builder
	fmt.Fprintf(&b, "isolated=%t total=%d pairs=%d groups=%d sharedPairs=%d sharedPairDims=%d",
		r.Isolated, r.Total, r.Pairs, r.SharedGroupCount, r.SharedPairs, r.SharedPairDimensions)
	for _, v := range r.Violations {
		fmt.Fprintf(&b, "|%s=%q members=[%s]", v.Dimension, v.Value, strings.Join(v.Members, ","))
	}
	return b.String()
}

// Text 生成给人看的审计诊断：直接指出共享维度、标识和涉事命名空间，
// 把过去“端口冲突查两小时”的定位过程压缩成一次调用的输出。
func (r Report) Text() string {
	var b strings.Builder
	fmt.Fprintf(&b, "命名空间隔离审计：%d 个命名空间，%d 对组合。\n", r.Total, r.Pairs)
	if r.Isolated {
		b.WriteString("结论：完全隔离，四个维度在所有命名空间之间均不相同，共享维度 = 0。\n")
		return b.String()
	}
	fmt.Fprintf(&b, "结论：未隔离，发现 %d 个共享维度组，%d 对命名空间存在维度共享（共享维度计数 %d）。\n",
		r.SharedGroupCount, r.SharedPairs, r.SharedPairDimensions)
	for _, v := range r.Violations {
		valueDesc := v.Value
		if valueDesc == "" {
			valueDesc = "<空标识/未配置>"
		}
		fmt.Fprintf(&b, "  ✗ 维度 %-5s 共享标识 %s，被 %d 个命名空间共用：%s\n",
			v.Dimension, valueDesc, len(v.Members), strings.Join(v.Members, ", "))
	}
	if r.hasViolation(DimNet) {
		b.WriteString("影响：共享 Net 维度意味着这些容器处于同一网络端口空间，\n")
		b.WriteString("      同一端口的绑定会互相冲突（本次事故 120 次冲突的根因）；\n")
		b.WriteString("      应为每个容器分配独立 Net 命名空间标识后复审。\n")
	} else {
		b.WriteString("处置：为上述共享维度的每个命名空间分配互不相同的标识后重新 Audit。\n")
	}
	return b.String()
}

// hasViolation 判断报告中是否存在指定维度的共享组。
func (r Report) hasViolation(dim string) bool {
	for _, v := range r.Violations {
		if v.Dimension == dim {
			return true
		}
	}
	return false
}

// String 实现 fmt.Stringer，等价于 Text。
func (r Report) String() string { return r.Text() }
