package nscheck

import (
	"strings"
	"testing"
)

// incidentTopology 复现题面事故拓扑：四个容器的 pid/mount/uts 各自独立，
// 唯独 Net 标识全部相同（网络维度被共享）。
func incidentTopology() []Named {
	return []Named{
		{Name: "web-1", NS: Namespace{PID: "pid-1", Net: "net-shared", Mount: "mnt-1", UTS: "uts-1"}},
		{Name: "web-2", NS: Namespace{PID: "pid-2", Net: "net-shared", Mount: "mnt-2", UTS: "uts-2"}},
		{Name: "web-3", NS: Namespace{PID: "pid-3", Net: "net-shared", Mount: "mnt-3", UTS: "uts-3"}},
		{Name: "web-4", NS: Namespace{PID: "pid-4", Net: "net-shared", Mount: "mnt-4", UTS: "uts-4"}},
	}
}

// TestAuditDetectsSharedNetIncident 事故拓扑必须被精确定位：
// 唯一共享组是 net/net-shared，成员为全部四个容器；6 对组合各共享 1 维。
func TestAuditDetectsSharedNetIncident(t *testing.T) {
	r := Audit(incidentTopology())

	if r.Isolated {
		t.Fatal("四个容器共享 Net 时不应判为隔离")
	}
	if r.Total != 4 || r.Pairs != 6 {
		t.Fatalf("总数/对数错误：total=%d pairs=%d", r.Total, r.Pairs)
	}
	if r.SharedGroupCount != 1 || len(r.Violations) != 1 {
		t.Fatalf("应恰好 1 个共享组，实际 groups=%d violations=%+v", r.SharedGroupCount, r.Violations)
	}
	v := r.Violations[0]
	if v.Dimension != DimNet || v.Value != "net-shared" {
		t.Fatalf("共享组定位错误：%+v", v)
	}
	wantMembers := []string{"web-1", "web-2", "web-3", "web-4"}
	if strings.Join(v.Members, ",") != strings.Join(wantMembers, ",") {
		t.Fatalf("共享成员错误：%v", v.Members)
	}
	if r.SharedPairs != 6 || r.SharedPairDimensions != 6 {
		t.Fatalf("共享对计数错误：pairs=%d pairDims=%d", r.SharedPairs, r.SharedPairDimensions)
	}
	for _, pr := range r.PairResults {
		if len(pr.Shared) != 1 || pr.Shared[0] != DimNet {
			t.Fatalf("每一对都应只共享 net：%+v", pr)
		}
	}

	text := r.Text()
	for _, want := range []string{"未隔离", "net", "net-shared", "web-1", "web-4", "120 次冲突"} {
		if !strings.Contains(text, want) {
			t.Fatalf("诊断文本缺少 %q：\n%s", want, text)
		}
	}
}

// TestAuditZeroValueIsShared 零值 Namespace（连标识都没分配）不能算隔离：
// 四个空标识在每个维度上都相等，应报 4 个共享组、24 个配对维度计数。
func TestAuditZeroValueIsShared(t *testing.T) {
	list := []Named{
		{Name: "a", NS: Namespace{}},
		{Name: "b", NS: Namespace{}},
		{Name: "c", NS: Namespace{}},
		{Name: "d", NS: Namespace{}},
	}
	r := Audit(list)
	if r.Isolated {
		t.Fatal("全零命名空间应判定为未隔离")
	}
	if r.SharedGroupCount != 4 {
		t.Fatalf("四个维度都共享应有 4 个共享组，实际 %d：%+v", r.SharedGroupCount, r.Violations)
	}
	if r.SharedPairDimensions != 6*4 {
		t.Fatalf("配对共享维度计数应为 24，实际 %d", r.SharedPairDimensions)
	}
	for _, v := range r.Violations {
		if v.Value != "" || len(v.Members) != 4 {
			t.Fatalf("零值共享组异常：%+v", v)
		}
	}
}

// TestAuditFullyIsolated 整改后的四命名空间拓扑（四维全不同）必须干净。
func TestAuditFullyIsolated(t *testing.T) {
	list := []Named{
		{Name: "app-1", NS: Namespace{PID: "p1", Net: "n1", Mount: "m1", UTS: "u1"}},
		{Name: "app-2", NS: Namespace{PID: "p2", Net: "n2", Mount: "m2", UTS: "u2"}},
		{Name: "app-3", NS: Namespace{PID: "p3", Net: "n3", Mount: "m3", UTS: "u3"}},
		{Name: "app-4", NS: Namespace{PID: "p4", Net: "n4", Mount: "m4", UTS: "u4"}},
	}
	r := Audit(list)
	if !r.Isolated || r.SharedGroupCount != 0 || r.SharedPairs != 0 || r.SharedPairDimensions != 0 {
		t.Fatalf("应完全隔离且共享维度为 0：%+v", r)
	}
	if len(r.Violations) != 0 {
		t.Fatalf("不应有违例：%+v", r.Violations)
	}
	for _, pr := range r.PairResults {
		if len(pr.Shared) != 0 {
			t.Fatalf("%s/%s 应无共享维度：%v", pr.A, pr.B, pr.Shared)
		}
	}
	if !strings.Contains(r.Text(), "共享维度 = 0") {
		t.Fatalf("干净报告文本应声明共享维度为 0：\n%s", r.Text())
	}
}

// TestAuditEmptyAndSingle 空集合与单个样本都是 vacuously 隔离，不 panic。
func TestAuditEmptyAndSingle(t *testing.T) {
	if r := Audit(nil); !r.Isolated || r.Total != 0 || r.Pairs != 0 {
		t.Fatalf("空审计异常：%+v", r)
	}
	r := Audit([]Named{{Name: "solo", NS: Namespace{PID: "1"}}})
	if !r.Isolated || r.Pairs != 0 || r.SharedGroupCount != 0 {
		t.Fatalf("单样本审计异常：%+v", r)
	}
	if got := labelOf(Named{}, 0); got != "#1" {
		t.Fatalf("未命名样本应兜底为 #1，实际 %q", got)
	}
}

// TestAuditViolationOrdering 违例按维度规范序、再按标识值排序，
// 与输入顺序无关，保证报告可复现。
func TestAuditViolationOrdering(t *testing.T) {
	// 构造：uts 组先出现且值大，net 组后出现；另加一个 pid 组。
	list := []Named{
		{Name: "a", NS: Namespace{PID: "p-shared", Net: "n1", Mount: "m1", UTS: "u-big"}},
		{Name: "b", NS: Namespace{PID: "p-shared", Net: "n2", Mount: "m2", UTS: "u-big"}},
		{Name: "c", NS: Namespace{PID: "p3", Net: "n-shared", Mount: "m3", UTS: "u-small"}},
		{Name: "d", NS: Namespace{PID: "p4", Net: "n-shared", Mount: "m4", UTS: "u-small"}},
	}
	r := Audit(list)
	got := []string{}
	for _, v := range r.Violations {
		got = append(got, v.Dimension+":"+v.Value)
	}
	want := []string{"pid:p-shared", "net:n-shared", "uts:u-big", "uts:u-small"}
	// uts 两个组按值排序：u-big < u-small。
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("违例排序错误：got=%v want=%v", got, want)
	}
	// 同样输入重复审计，Canonical 必须逐字一致。
	if Audit(list).Canonical() != r.Canonical() {
		t.Fatal("同一输入的审计结论不确定")
	}
}

// TestAuditCanonicalStableAcrossRepeatedCalls 高频重复检测结论恒定，
// 对应“并发启动时检测一致”中检测侧的确定性要求。
func TestAuditCanonicalStableAcrossRepeatedCalls(t *testing.T) {
	list := incidentTopology()
	want := Audit(list).Canonical()
	for i := 0; i < 20000; i++ {
		if got := Audit(list).Canonical(); got != want {
			t.Fatalf("第 %d 次审计结论漂移：\nwant=%s\ngot=%s", i, want, got)
		}
	}
}

// TestLegacySharedAndIsolatedUnchanged 骨架原有 API 的行为保持不变。
func TestLegacySharedAndIsolatedUnchanged(t *testing.T) {
	a := Namespace{PID: "1", Net: "2", Mount: "3", UTS: "4"}
	b := Namespace{PID: "5", Net: "6", Mount: "7", UTS: "8"}
	if !Isolated(a, b) {
		t.Fatal("应完全隔离")
	}
	c := Namespace{PID: "1", Net: "6", Mount: "7", UTS: "8"}
	if Isolated(a, c) {
		t.Fatal("共享 pid 不应判隔离")
	}
	if got := Shared(a, c); len(got) != 1 || got[0] != "pid" {
		t.Fatalf("共享维度不对：%v", got)
	}
}
