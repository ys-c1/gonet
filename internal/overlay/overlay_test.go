package overlay

import (
	"fmt"
	"reflect"
	"sort"
	"testing"

	"gonet/internal/model"
)

// 题面事故场景的固定路径构造。
const (
	incidentN    = 1200 // 被删除标记覆盖却仍可见的文件数
	cfgCount     = 200  // 底层 /etc/cfg 下未被删除的文件数
	incidentWant = cfgCount + 3
)

func victimPath(i int) string { return fmt.Sprintf("/usr/lib/pkg/file-%06d.so", i) }
func cfgPath(i int) string    { return fmt.Sprintf("/etc/cfg/c%04d.conf", i) }

// incidentLayers 复现题面的三层镜像：
// 底层有 1200 个待删除的 pkg 文件与 200 个 cfg 文件；
// 中间层写入 /usr/bin/app 并覆盖一个 cfg；
// 顶层用 1200 个 White 标记删除全部 pkg 文件，另写入两个新文件。
func incidentLayers(n int) []Layer {
	baseFiles := make([]string, 0, n+cfgCount)
	for i := 0; i < n; i++ {
		baseFiles = append(baseFiles, victimPath(i))
	}
	for i := 0; i < cfgCount; i++ {
		baseFiles = append(baseFiles, cfgPath(i))
	}
	topWhite := make([]string, 0, n)
	for i := 0; i < n; i++ {
		topWhite = append(topWhite, victimPath(i))
	}
	return []Layer{
		{ID: "base", Files: baseFiles},
		{ID: "mid", Files: []string{"/usr/bin/app", cfgPath(0)}},
		{ID: "top", Files: []string{"/usr/bin/app-v2", "/etc/new.conf"}, White: topWhite},
	}
}

func incidentWantSorted() []string {
	want := make([]string, 0, incidentWant)
	for i := 0; i < cfgCount; i++ {
		want = append(want, cfgPath(i))
	}
	want = append(want, "/etc/new.conf", "/usr/bin/app", "/usr/bin/app-v2")
	sort.Strings(want)
	return want
}

func toSet(paths []string) map[string]bool {
	set := make(map[string]bool, len(paths))
	for _, p := range paths {
		set[p] = true
	}
	return set
}

func sameSet(a, b map[string]bool) bool {
	if len(a) != len(b) {
		return false
	}
	for p := range a {
		if !b[p] {
			return false
		}
	}
	return true
}

func TestResolve(t *testing.T) {
	ls := []Layer{
		{ID: "b", Files: []string{"/a", "/b"}},
		{ID: "t", Files: []string{"/c"}, White: []string{"/b"}},
	}
	got, err := Resolve(ls)
	if err != nil {
		t.Fatal(err)
	}
	set := map[string]bool{}
	for _, f := range got {
		set[f] = true
	}
	if !set["/a"] || !set["/c"] || set["/b"] {
		t.Fatalf("合并结果不对：%v", got)
	}
	if _, err := Resolve(nil); err != model.ErrBadOption {
		t.Fatal("空层应报错")
	}
	if _, err := Resolve([]Layer{}); err != model.ErrBadOption {
		t.Fatal("空层切片应报错")
	}
}

// 题面核心验收：三层合并后，1200 个被删除标记覆盖的文件一个都不能可见，
// 其余文件与预期集合完全一致，计数明细也要对得上。
func TestThreeLayerWhiteout1200(t *testing.T) {
	layers := incidentLayers(incidentN)

	got, rep, err := ResolveReport(layers)
	if err != nil {
		t.Fatal(err)
	}
	set := toSet(got)

	survivors := 0
	for i := 0; i < incidentN; i++ {
		if set[victimPath(i)] {
			survivors++
		}
	}
	if survivors != 0 {
		t.Fatalf("仍有 %d 个被删除标记覆盖的文件可见", survivors)
	}
	if len(got) != incidentWant {
		t.Fatalf("可见文件数=%d，预期 %d", len(got), incidentWant)
	}
	if rep.Visible != incidentWant {
		t.Fatalf("Report.Visible=%d，预期 %d", rep.Visible, incidentWant)
	}
	if rep.WhiteHits != incidentN {
		t.Fatalf("删除标记命中=%d，预期 %d（1200 个标记都应删掉底层文件）", rep.WhiteHits, incidentN)
	}
	if rep.WhiteEntries != incidentN {
		t.Fatalf("WhiteEntries=%d，预期 %d", rep.WhiteEntries, incidentN)
	}
	if wantEntries := incidentN + cfgCount + 4; rep.FileEntries != wantEntries {
		t.Fatalf("FileEntries=%d，预期 %d", rep.FileEntries, wantEntries)
	}
	// 中间层重复写入了底层已有的 /etc/cfg/c0000.conf，应折叠一次。
	if rep.DuplicateFiles != 1 {
		t.Fatalf("DuplicateFiles=%d，预期 1", rep.DuplicateFiles)
	}

	// 无报告版本与报告版本结果必须一致。
	plain, err := Resolve(layers)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(toSet(plain), set) {
		t.Fatal("Resolve 与 ResolveReport 结果不一致")
	}
}

// 排序输出必须与显式构造的预期序列逐元素相等，覆盖“可见文件与预期一致”的精确比对。
func TestResolveSortedExact(t *testing.T) {
	got, err := ResolveSorted(incidentLayers(incidentN))
	if err != nil {
		t.Fatal(err)
	}
	want := incidentWantSorted()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("排序结果与预期不一致\n got=%v\nwant=%v", got, want)
	}
}

func TestResolveSemantics(t *testing.T) {
	cases := []struct {
		name    string
		layers  []Layer
		want    []string // 期望可见集合（顺序无关）
		wantRep *Report
	}{
		{
			name: "上层 whiteout 删除下层文件",
			layers: []Layer{
				{ID: "base", Files: []string{"/a", "/b"}},
				{ID: "top", White: []string{"/b"}},
			},
			want:    []string{"/a"},
			wantRep: &Report{Layers: 2, FileEntries: 2, WhiteEntries: 1, WhiteHits: 1, Visible: 1},
		},
		{
			name: "高层重新写入可复活被删路径",
			layers: []Layer{
				{ID: "base", Files: []string{"/a"}},
				{ID: "mid", White: []string{"/a"}},
				{ID: "top", Files: []string{"/a"}},
			},
			want:    []string{"/a"},
			wantRep: &Report{Layers: 3, FileEntries: 2, WhiteEntries: 1, WhiteHits: 1, Visible: 1},
		},
		{
			name: "中间层删除后顶层不再恢复则保持删除",
			layers: []Layer{
				{ID: "base", Files: []string{"/a", "/b"}},
				{ID: "mid", White: []string{"/a"}},
				{ID: "top", Files: []string{"/c"}},
			},
			want:    []string{"/b", "/c"},
			wantRep: &Report{Layers: 3, FileEntries: 3, WhiteEntries: 1, WhiteHits: 1, Visible: 2},
		},
		{
			name: "重复删除标记幂等，只命中一次",
			layers: []Layer{
				{ID: "base", Files: []string{"/a"}},
				{ID: "top", White: []string{"/a", "/a", "/a"}},
			},
			want:    nil,
			wantRep: &Report{Layers: 2, FileEntries: 1, WhiteEntries: 3, WhiteHits: 1, Visible: 0},
		},
		{
			name: "同层重复文件折叠为一个可见项",
			layers: []Layer{
				{ID: "top", Files: []string{"/a", "/a", "/a", "/b", "/b"}},
			},
			want:    []string{"/a", "/b"},
			wantRep: &Report{Layers: 1, FileEntries: 5, DuplicateFiles: 3, Visible: 2},
		},
		{
			name: "跨层同名写入按覆盖折叠计数",
			layers: []Layer{
				{ID: "base", Files: []string{"/a"}},
				{ID: "top", Files: []string{"/a", "/b"}},
			},
			want:    []string{"/a", "/b"},
			wantRep: &Report{Layers: 2, FileEntries: 3, DuplicateFiles: 1, Visible: 2},
		},
		{
			name: "删除不存在的路径不报错也不影响结果",
			layers: []Layer{
				{ID: "base", Files: []string{"/a"}},
				{ID: "top", White: []string{"/missing"}},
			},
			want:    []string{"/a"},
			wantRep: &Report{Layers: 2, FileEntries: 1, WhiteEntries: 1, WhiteHits: 0, Visible: 1},
		},
		{
			name: "删除标记按完整路径精确匹配，不做前缀删除",
			layers: []Layer{
				{ID: "base", Files: []string{"/a", "/a/b", "/a2"}},
				{ID: "top", White: []string{"/a"}},
			},
			want:    []string{"/a/b", "/a2"},
			wantRep: &Report{Layers: 2, FileEntries: 3, WhiteEntries: 1, WhiteHits: 1, Visible: 2},
		},
		{
			name: "空路径也是普通键，不做特殊裁剪",
			layers: []Layer{
				{ID: "base", Files: []string{"", "/a"}},
				{ID: "top", White: []string{""}},
			},
			want:    []string{"/a"},
			wantRep: &Report{Layers: 2, FileEntries: 2, WhiteEntries: 1, WhiteHits: 1, Visible: 1},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, rep, err := ResolveReport(tc.layers)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(toSet(got), toSet(tc.want)) {
				t.Fatalf("可见集合=%v，预期 %v", got, tc.want)
			}
			if tc.wantRep != nil {
				// Visible 由返回结果回填，直接比较完整 Report。
				tc.wantRep.Visible = len(tc.want)
				if rep != *tc.wantRep {
					t.Fatalf("Report=%+v，预期 %+v", rep, *tc.wantRep)
				}
			}
			sorted, err := ResolveSorted(tc.layers)
			if err != nil {
				t.Fatal(err)
			}
			if !sort.StringsAreSorted(sorted) {
				t.Fatalf("ResolveSorted 结果未排序：%v", sorted)
			}
		})
	}
}

func TestUpperWins(t *testing.T) {
	cases := []struct {
		upper, lower string
		want         bool
	}{
		{"/etc/hosts", "/etc/hosts", true},
		{"/etc/hosts", "/etc/hostname", false},
		{"/a", "/a/b", false},
		{"", "/a", false},
		{"/a", "", false},
		{"", "", false},
	}
	for _, tc := range cases {
		if got := UpperWins(tc.upper, tc.lower); got != tc.want {
			t.Fatalf("UpperWins(%q,%q)=%v，预期 %v", tc.upper, tc.lower, got, tc.want)
		}
	}
}
