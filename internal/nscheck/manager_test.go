package nscheck

import (
	"errors"
	"fmt"
	"sort"
	"testing"

	"gonet/internal/model"
)

// TestManagerProvisionFourZeroShared 题面验收的最小闭环：
// 经 Manager 启动四个容器，四维标识全部唯一，审计共享维度为 0。
func TestManagerProvisionFourZeroShared(t *testing.T) {
	m := NewManager()
	got := make(map[string]Namespace, 4)
	for i := 1; i <= 4; i++ {
		id := fmt.Sprintf("app-%d", i)
		ns, err := m.Provision(id)
		if err != nil {
			t.Fatalf("Provision %s 失败：%v", id, err)
		}
		got[id] = ns
	}
	if m.Len() != 4 {
		t.Fatalf("Len=%d，期望 4", m.Len())
	}

	// 每个维度上的四个标识必须两两不同。
	for k, dim := range Dimensions {
		seen := make(map[string]string, 4)
		for id, ns := range got {
			v := ns.Values()[k]
			if v == "" {
				t.Fatalf("%s 的 %s 标识为空", id, dim)
			}
			if owner, dup := seen[v]; dup {
				t.Fatalf("维度 %s 标识 %q 被 %s 与 %s 重复分配", dim, v, owner, id)
			}
			seen[v] = id
		}
	}

	r := m.Audit()
	if !r.Isolated || r.SharedGroupCount != 0 {
		t.Fatalf("Manager 注册拓扑必须零共享：%s", r.Canonical())
	}
	st := m.Stats()
	if st.Provisions != 4 || st.Releases != 0 || st.Rejections != 0 || st.Audits < 1 {
		t.Fatalf("计数快照异常：%+v", st)
	}

	// Get 与 Snapshot 一致，且快照按 ID 排序。
	ns, ok := m.Get("app-2")
	if !ok || ns.Net != got["app-2"].Net {
		t.Fatalf("Get 结果错误：%+v ok=%v", ns, ok)
	}
	snap := m.Snapshot()
	if len(snap) != 4 {
		t.Fatalf("Snapshot 长度 %d", len(snap))
	}
	if sort.StringsAreSorted([]string{snap[0].Name, snap[1].Name, snap[2].Name, snap[3].Name}) == false {
		t.Fatal("Snapshot 未按容器 ID 排序")
	}
}

// TestManagerProvisionLargeUnique 大规模分配（模拟批量并发启动后的集合）：
// 256 个容器 × 4 维 = 1024 个标识，每维内部无重复。
func TestManagerProvisionLargeUnique(t *testing.T) {
	m := NewManager()
	const n = 256
	for i := 0; i < n; i++ {
		if _, err := m.Provision(fmt.Sprintf("bulk-%03d", i)); err != nil {
			t.Fatal(err)
		}
	}
	r := m.Audit()
	if !r.Isolated || r.Total != n || r.Pairs != n*(n-1)/2 {
		t.Fatalf("大规模拓扑审计异常：%s", r.Canonical())
	}
	snap := m.Snapshot()
	for k, dim := range Dimensions {
		seen := make(map[string]struct{}, n)
		for _, item := range snap {
			v := item.NS.Values()[k]
			if _, ok := seen[v]; ok {
				t.Fatalf("维度 %s 出现重复标识 %q", dim, v)
			}
			seen[v] = struct{}{}
		}
	}
}

// TestManagerDuplicateAndBadID 重复容器 ID 与空 ID 必须被拒绝，
// 且失败不留状态、计数准确。
func TestManagerDuplicateAndBadID(t *testing.T) {
	m := NewManager()
	if _, err := m.Provision("c1"); err != nil {
		t.Fatal(err)
	}
	_, err := m.Provision("c1")
	if !errors.Is(err, model.ErrConflict) {
		t.Fatalf("重复 ID 应包装 ErrConflict，实际：%v", err)
	}
	_, err = m.Provision("")
	if !errors.Is(err, model.ErrBadOption) {
		t.Fatalf("空 ID 应包装 ErrBadOption，实际：%v", err)
	}
	if m.Len() != 1 {
		t.Fatalf("拒绝后 Len 应为 1，实际 %d", m.Len())
	}
	st := m.Stats()
	if st.Provisions != 1 || st.Rejections != 2 {
		t.Fatalf("计数异常：%+v", st)
	}
}

// TestManagerRegisterCollision 自带标识登记时，任一维度冲突都整体拒绝，
// 已有记录不受影响，失败容器不可见。
func TestManagerRegisterCollision(t *testing.T) {
	m := NewManager()
	base := Namespace{PID: "inode-pid-1", Net: "inode-net-1", Mount: "inode-mnt-1", UTS: "inode-uts-1"}
	if err := m.Register("a", base); err != nil {
		t.Fatal(err)
	}

	// 只有 Net 与 a 相同，其余不同：应在 net 维度冲突。
	b := Namespace{PID: "inode-pid-2", Net: "inode-net-1", Mount: "inode-mnt-2", UTS: "inode-uts-2"}
	err := m.Register("b", b)
	if !errors.Is(err, model.ErrConflict) {
		t.Fatalf("Net 标识冲突应报 ErrConflict，实际：%v", err)
	}
	if _, ok := m.Get("b"); ok {
		t.Fatal("被拒绝的 b 不应出现在注册表")
	}
	if m.Len() != 1 {
		t.Fatalf("冲突拒绝不应新增记录，Len=%d", m.Len())
	}
	if r := m.Audit(); !r.Isolated {
		t.Fatalf("已有拓扑应仍干净：%s", r.Canonical())
	}

	// 空维度标识拒绝。
	if err := m.Register("c", Namespace{PID: "p", Net: "", Mount: "m", UTS: "u"}); !errors.Is(err, model.ErrBadOption) {
		t.Fatalf("空 Net 应报 ErrBadOption，实际：%v", err)
	}
}

// TestManagerReleaseFreesIndex 释放后记录与索引都删除，
// 标识可被新容器复用；重复释放报 ErrNotFound；序列值不复用。
func TestManagerReleaseFreesIndex(t *testing.T) {
	m := NewManager()
	ns, err := m.Provision("tmp")
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Release("tmp"); err != nil {
		t.Fatal(err)
	}
	if _, ok := m.Get("tmp"); ok {
		t.Fatal("释放后不应再 Get 到")
	}
	if err := m.Release("tmp"); !errors.Is(err, model.ErrNotFound) {
		t.Fatalf("重复释放应报 ErrNotFound，实际：%v", err)
	}

	// 用释放掉的整组标识重新登记，应成功（索引已清除）。
	if err := m.Register("reuse", ns); err != nil {
		t.Fatalf("释放后的标识应可复用：%v", err)
	}
	if r := m.Audit(); !r.Isolated || r.Total != 1 {
		t.Fatalf("复用后审计异常：%s", r.Canonical())
	}
	st := m.Stats()
	if st.Provisions != 2 || st.Releases != 1 || st.Rejections != 1 {
		t.Fatalf("计数不自洽：%+v", st)
	}
}
