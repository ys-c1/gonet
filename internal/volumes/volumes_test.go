package volumes

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"gonet/internal/model"
)

// 原有静态校验用例：Upgrade 语义已修正——只读不允许升级为可写。
func TestCheck(t *testing.T) {
	ms := []Mount{{Source: "/a", Target: "/x"}, {Source: "/b", Target: "/y", RO: true}}
	if err := Check(ms); err != nil {
		t.Fatal(err)
	}
	if Writables(ms) != 1 {
		t.Fatalf("可写应为 1：%d", Writables(ms))
	}
	dup := append([]Mount(nil), ms...)
	dup[1].Target = "/x"
	if err := Check(dup); err != model.ErrConflict {
		t.Fatalf("目标重复应报错：%v", err)
	}
	// 已是可写：拒绝。
	if err := Upgrade(ms, "/x"); err != model.ErrConflict {
		t.Fatalf("已是可写应报错：%v", err)
	}
	// 只读挂载同样拒绝升级，且入参不被修改。
	if err := Upgrade(ms, "/y"); err != model.ErrConflict {
		t.Fatalf("只读挂载升级必须被拒绝：%v", err)
	}
	if !ms[1].RO {
		t.Fatal("拒绝升级后只读标志被改动")
	}
	if err := Upgrade(ms, "/nope"); err != model.ErrNotFound {
		t.Fatalf("目标不存在应返回 ErrNotFound：%v", err)
	}
}

// 要求 1：同一目标路径重复挂载必须被拒绝，先到的挂载原样保留。
func TestDuplicateTargetRejected(t *testing.T) {
	m := New()
	if err := m.Mount(Mount{Source: "/src/a", Target: "/data"}); err != nil {
		t.Fatal(err)
	}
	// 第二次挂载同一目标：拒绝。
	if err := m.Mount(Mount{Source: "/src/b", Target: "/data"}); err != model.ErrConflict {
		t.Fatalf("重复目标应返回 ErrConflict：%v", err)
	}
	// 归一化后等价的路径也算重复。
	if err := m.Mount(Mount{Source: "/src/b", Target: "/data/"}); err != model.ErrConflict {
		t.Fatalf("末尾分隔符等价路径应判重：%v", err)
	}
	if err := m.Mount(Mount{Source: "/src/c", Target: "/data/./"}); err != model.ErrConflict {
		t.Fatalf("含 . 的等价路径应判重：%v", err)
	}
	if m.Len() != 1 {
		t.Fatalf("拒绝后挂载数应保持 1：%d", m.Len())
	}
	got, ok := m.Get("/data")
	if !ok || got.Source != "/src/a" {
		t.Fatalf("先到的挂载被改动：%+v %v", got, ok)
	}
	// 非法参数。
	if err := m.Mount(Mount{Source: "", Target: "/x"}); err != model.ErrBadOption {
		t.Fatalf("空源应报 ErrBadOption：%v", err)
	}
	if err := m.Mount(Mount{Source: "/s", Target: ""}); err != model.ErrBadOption {
		t.Fatalf("空目标应报 ErrBadOption：%v", err)
	}
}

// 要求 2：只读挂载不能被可写挂载顶替，也不能通过 Upgrade 放开写权限。
func TestReadOnlyNotUpgraded(t *testing.T) {
	m := New()
	if err := m.Mount(Mount{Source: "/ro", Target: "/data", RO: true, Files: 300}); err != nil {
		t.Fatal(err)
	}
	// 可写请求打到同一目标：拒绝，只读挂载保留。
	if err := m.Mount(Mount{Source: "/rw", Target: "/data", RO: false}); err != model.ErrConflict {
		t.Fatalf("只读挂载不得被可写挂载顶替：%v", err)
	}
	got, ok := m.Get("/data")
	if !ok || !got.RO || got.Source != "/ro" {
		t.Fatalf("只读挂载被修改：%+v %v", got, ok)
	}
	if !m.ReadOnly("/data") {
		t.Fatal("ReadOnly 应报告只读")
	}
	// Upgrade 必须拒绝且不改动状态。
	if err := m.Upgrade("/data"); err != model.ErrConflict {
		t.Fatalf("Upgrade 必须拒绝只读放开：%v", err)
	}
	if !m.ReadOnly("/data") {
		t.Fatal("Upgrade 被拒绝后只读标志被改动")
	}
	if err := m.Upgrade("/missing"); err != model.ErrNotFound {
		t.Fatalf("不存在目标应 ErrNotFound：%v", err)
	}
	if m.WritableCount() != 0 {
		t.Fatalf("不应出现可写挂载：%d", m.WritableCount())
	}
}

// 要求 3：重复挂载被拒后覆盖文件数为 0。复现事故场景：300 个文件的源不得覆盖已有数据。
func TestZeroOverwrites(t *testing.T) {
	m := New()
	first := Mount{Source: "/original", Target: "/data", RO: true, Files: 300}
	if err := m.Mount(first); err != nil {
		t.Fatal(err)
	}
	// 事故中的第二次挂载：同目标、可写、携带 300 个文件。
	bad := Mount{Source: "/intruder", Target: "/data", RO: false, Files: 300}
	for i := 0; i < 10; i++ {
		if err := m.Mount(bad); err != model.ErrConflict {
			t.Fatalf("第 %d 次重复挂载应被拒绝：%v", i, err)
		}
	}
	if m.Overwritten() != 0 {
		t.Fatalf("覆盖文件数应为 0，实际 %d", m.Overwritten())
	}
	got, ok := m.Get("/data")
	if !ok || got.Source != "/original" || !got.RO || got.Files != 300 {
		t.Fatalf("原始挂载数据被破坏：%+v %v", got, ok)
	}

	// 不同目标的挂载互不覆盖，计数依旧为 0。
	if err := m.Mount(Mount{Source: "/other", Target: "/else", Files: 50}); err != nil {
		t.Fatal(err)
	}
	if m.Overwritten() != 0 {
		t.Fatalf("合法挂载不应产生覆盖计数：%d", m.Overwritten())
	}
}

// 要求 4：单次挂载耗时不超过 50ms（map O(1) 操作，预算留足两个数量级以上余量）。
func TestMountLatency(t *testing.T) {
	m := New()
	const n = 1000
	for i := 0; i < n; i++ {
		mt := Mount{Source: "/src", Target: fmt.Sprintf("/mnt/%d", i)}
		start := time.Now()
		err := m.Mount(mt)
		elapsed := time.Since(start)
		if err != nil {
			t.Fatal(err)
		}
		if elapsed > 50*time.Millisecond {
			t.Fatalf("第 %d 次挂载耗时 %v 超过 50ms", i, elapsed)
		}
	}
	if m.Len() != n {
		t.Fatalf("挂载数应为 %d：%d", n, m.Len())
	}
}

// 要求 5：并发挂载计数正确——不同目标全部成功，同一目标恰好一个成功。
func TestConcurrentMountsUniqueTargets(t *testing.T) {
	m := New()
	const workers = 64
	const perG = 100
	var wg sync.WaitGroup
	errs := make(chan error, workers*perG)
	for g := 0; g < workers; g++ {
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			for j := 0; j < perG; j++ {
				errs <- m.Mount(Mount{
					Source: fmt.Sprintf("/src/%d/%d", gid, j),
					Target: fmt.Sprintf("/mnt/%d/%d", gid, j),
				})
			}
		}(g)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("并发挂载不同目标不应失败：%v", err)
		}
	}
	if want := workers * perG; m.Count() != want {
		t.Fatalf("并发挂载计数错误：want %d got %d", want, m.Count())
	}
}

func TestConcurrentMountsSameTarget(t *testing.T) {
	const n = 200
	m := New()
	var wg sync.WaitGroup
	var ok, conflict int64
	var mu sync.Mutex
	start := make(chan struct{})
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			err := m.Mount(Mount{Source: "/src", Target: "/same"})
			mu.Lock()
			switch err {
			case nil:
				ok++
			case model.ErrConflict:
				conflict++
			default:
				t.Errorf("意外错误：%v", err)
			}
			mu.Unlock()
		}()
	}
	close(start)
	wg.Wait()
	if ok != 1 || conflict != n-1 {
		t.Fatalf("同一目标应恰好 1 次成功、%d 次冲突，实际成功 %d 冲突 %d", n-1, ok, conflict)
	}
	if m.Count() != 1 {
		t.Fatalf("挂载数应为 1：%d", m.Count())
	}
	if m.Overwritten() != 0 {
		t.Fatalf("并发冲突不应产生覆盖：%d", m.Overwritten())
	}
}

// 并发挂载/卸载混合压力：最终计数必须与存活挂载一致，且无丢失/重复。
func TestConcurrentMountAndUnmount(t *testing.T) {
	m := New()
	const targets = 200
	const rounds = 50
	var wg sync.WaitGroup
	for r := 0; r < rounds; r++ {
		// 阶段一：并发挂载全部目标，每个目标最终只应存在一份。
		for i := 0; i < targets; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				_ = m.Mount(Mount{Source: "/src", Target: fmt.Sprintf("/t/%d", i)})
			}(i)
		}
		wg.Wait()
		if m.Count() != targets {
			t.Fatalf("第 %d 轮挂载后计数应为 %d：%d", r, targets, m.Count())
		}
		// 阶段二：并发卸载。
		for i := 0; i < targets; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				_ = m.Unmount(fmt.Sprintf("/t/%d", i))
			}(i)
		}
		wg.Wait()
		if m.Count() != 0 {
			t.Fatalf("第 %d 轮卸载后计数应为 0：%d", r, m.Count())
		}
	}
}

// 要求 6：路径边界正确性 + 长期运行不退化。
func TestPathBoundary(t *testing.T) {
	cases := []struct {
		root, child string
		want        bool
	}{
		{"/a", "/a", true},
		{"/a", "/a/b", true},
		{"/a", "/a/b/c", true},
		{"/", "/anything", true},
		{"/a", "/ab", false},   // 前缀相同但路径段不同
		{"/a", "/ab/c", false}, // 不得把兄弟目录误判为子树
		{"/a/b", "/a", false},  // 父目录不在子树内
		{"/a", "/b", false},
	}
	for _, c := range cases {
		if got := WithinBoundary(c.root, c.child); got != c.want {
			t.Errorf("WithinBoundary(%q,%q)=%v want %v", c.root, c.child, got, c.want)
		}
	}

	m := New()
	// 父子挂载点可共存，兄弟前缀路径互不判重。
	pairs := [][2]string{{"/a", "/a/b"}, {"/a", "/ab"}, {"/ab", "/abc"}, {"/x", "/x/y/z"}}
	for _, p := range pairs {
		if err := m.Mount(Mount{Source: "/s", Target: p[0]}); err != nil && err != model.ErrConflict {
			t.Fatal(err)
		}
		if err := m.Mount(Mount{Source: "/s", Target: p[1]}); err != nil && err != model.ErrConflict {
			t.Fatal(err)
		}
	}
	want := map[string]bool{"/a": true, "/a/b": true, "/ab": true, "/abc": true, "/x": true, "/x/y/z": true}
	if m.Count() != len(want) {
		t.Fatalf("边界挂载共存数应为 %d：%d", len(want), m.Count())
	}
}

// 长期 churn：十万次挂载/卸载后表不膨胀，单次耗时仍在 50ms 内，计数始终自洽。
func TestLongRunNoDegradation(t *testing.T) {
	m := New()
	const iterations = 100_000
	const targets = 64
	var maxElapsed time.Duration
	for i := 0; i < iterations; i++ {
		target := fmt.Sprintf("/vol/%d", i%targets)
		start := time.Now()
		err := m.Mount(Mount{Source: "/src", Target: target})
		elapsed := time.Since(start)
		if elapsed > maxElapsed {
			maxElapsed = elapsed
		}
		if err == model.ErrConflict {
			if err := m.Unmount(target); err != nil {
				t.Fatal(err)
			}
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		if i%2 == 0 {
			if err := m.Unmount(target); err != nil {
				t.Fatal(err)
			}
		}
		if m.Count() > targets {
			t.Fatalf("第 %d 次迭代后表条目数 %d 超出上限 %d（疑似泄漏）", i, m.Count(), targets)
		}
	}
	if maxElapsed > 50*time.Millisecond {
		t.Fatalf("长期运行后单次挂载最大耗时 %v 超过 50ms", maxElapsed)
	}
	if m.Overwritten() != 0 {
		t.Fatalf("长期运行覆盖计数应为 0：%d", m.Overwritten())
	}
}

// 卸载语义与只读保持。
func TestUnmount(t *testing.T) {
	m := NewManager()
	if err := m.Unmount("/ghost"); err != model.ErrNotFound {
		t.Fatalf("卸载不存在目标应 ErrNotFound：%v", err)
	}
	if err := m.Mount(Mount{Source: "/s", Target: "/v", RO: true}); err != nil {
		t.Fatal(err)
	}
	if err := m.Unmount("/v/"); err != nil {
		t.Fatalf("按等价路径卸载应成功：%v", err)
	}
	if _, ok := m.Get("/v"); ok {
		t.Fatal("卸载后仍可查询到挂载")
	}
}

func BenchmarkMountUnmount(b *testing.B) {
	m := New()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		target := fmt.Sprintf("/bench/%d", i%128)
		if err := m.Mount(Mount{Source: "/s", Target: target}); err != nil {
			_ = m.Unmount(target)
		}
	}
}
