package main

import (
	"fmt"
	"os"
	"runtime"
	"sort"
	"sync"
	"time"

	"gonet/internal/model"
	"gonet/internal/overlay"
	"gonet/internal/ringbuf"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: gonet <demo|overlay>")
		os.Exit(2)
	}
	switch os.Args[1] {
	case "overlay":
		runOverlayDemo()
	default:
		runRingbufDemo()
	}
}

func runRingbufDemo() {
	r, err := ringbuf.New(8)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	n, _ := r.Write([]byte("hello"))
	fmt.Println("wrote", n, "free", r.Free(), "err", model.ErrFull == nil)
}

// buildOverlayScenario 复现题面的三层镜像：
// 底层 1200 个 pkg 文件 + 200 个 cfg 文件；中间层写入 /usr/bin/app
// 并覆盖 /etc/cfg/c0000.conf；顶层用 1200 个删除标记清掉全部 pkg 文件，
// 另写入 /usr/bin/app-v2 与 /etc/new.conf。
func buildOverlayScenario(n int) []overlay.Layer {
	const cfgCount = 200
	baseFiles := make([]string, 0, n+cfgCount)
	for i := 0; i < n; i++ {
		baseFiles = append(baseFiles, fmt.Sprintf("/usr/lib/pkg/file-%06d.so", i))
	}
	for i := 0; i < cfgCount; i++ {
		baseFiles = append(baseFiles, fmt.Sprintf("/etc/cfg/c%04d.conf", i))
	}
	topWhite := make([]string, 0, n)
	for i := 0; i < n; i++ {
		topWhite = append(topWhite, fmt.Sprintf("/usr/lib/pkg/file-%06d.so", i))
	}
	return []overlay.Layer{
		{ID: "base", Files: baseFiles},
		{ID: "mid", Files: []string{"/usr/bin/app", "/etc/cfg/c0000.conf"}},
		{ID: "top", Files: []string{"/usr/bin/app-v2", "/etc/new.conf"}, White: topWhite},
	}
}

// runOverlayDemo 用题面数字端到端核对四项硬指标：
// 删除标记全部生效、可见集合与预期一致、合并中位数 < 50ms、进程堆 < 128MB，
// 并追加一轮并发合并计数核对。任一不满足则以非零码退出。
func runOverlayDemo() {
	const n = 1200
	const wantVisible = 203 // 200 个 cfg + /usr/bin/app + /usr/bin/app-v2 + /etc/new.conf
	layers := buildOverlayScenario(n)

	for i := 0; i < 10; i++ { // 预热
		if _, err := overlay.Resolve(layers); err != nil {
			fmt.Fprintln(os.Stderr, "预热合并失败:", err)
			os.Exit(1)
		}
	}

	const samples = 31
	durs := make([]time.Duration, samples)
	var got []string
	var rep overlay.Report
	for i := range durs {
		start := time.Now()
		var err error
		got, rep, err = overlay.ResolveReport(layers)
		durs[i] = time.Since(start)
		if err != nil {
			fmt.Fprintln(os.Stderr, "合并失败:", err)
			os.Exit(1)
		}
	}
	sort.Slice(durs, func(i, j int) bool { return durs[i] < durs[j] })
	median := durs[samples/2]
	p99 := durs[samples*99/100]

	visible := make(map[string]struct{}, len(got))
	for _, p := range got {
		visible[p] = struct{}{}
	}
	survivors := 0
	for i := 0; i < n; i++ {
		if _, ok := visible[fmt.Sprintf("/usr/lib/pkg/file-%06d.so", i)]; ok {
			survivors++
		}
	}

	// 并发合并：16 goroutine × 100 轮，每轮核对可见数与白标零残留。
	const workers, rounds = 16, 100
	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < rounds; i++ {
				cur, err := overlay.Resolve(layers)
				if err != nil {
					errCh <- err
					return
				}
				if len(cur) != wantVisible {
					errCh <- fmt.Errorf("并发合并可见数=%d，预期 %d", len(cur), wantVisible)
					return
				}
				set := make(map[string]struct{}, len(cur))
				for _, p := range cur {
					set[p] = struct{}{}
				}
				for j := 0; j < n; j++ {
					if _, ok := set[fmt.Sprintf("/usr/lib/pkg/file-%06d.so", j)]; ok {
						errCh <- fmt.Errorf("并发合并中白标文件 %s 仍可见", fmt.Sprintf("/usr/lib/pkg/file-%06d.so", j))
						return
					}
				}
			}
		}()
	}
	wg.Wait()
	close(errCh)
	concurrentOK := true
	for err := range errCh {
		fmt.Fprintln(os.Stderr, "并发核对失败:", err)
		concurrentOK = false
	}

	var ms runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&ms)
	heapMB := float64(ms.HeapAlloc) / (1 << 20)

	fmt.Println("=== overlay 三层镜像合并验收 ===")
	fmt.Printf("层数=3  删除标记=%d  标记命中=%d  FileEntries=%d  重复折叠=%d\n",
		rep.WhiteEntries, rep.WhiteHits, rep.FileEntries, rep.DuplicateFiles)
	fmt.Printf("可见文件=%d（预期 %d）  白标残留=%d（预期 0）\n", len(got), wantVisible, survivors)
	fmt.Printf("合并耗时 median=%v p99=%v（上限 50ms）\n", median, p99)
	fmt.Printf("进程常驻堆=%.2fMB（上限 128MB）  并发核对=%v（%d goroutine × %d 轮）\n",
		heapMB, concurrentOK, workers, rounds)

	if survivors != 0 || len(got) != wantVisible || rep.WhiteHits != n ||
		median >= 50*time.Millisecond || ms.HeapAlloc > 128<<20 || !concurrentOK {
		fmt.Println("OVERLAY ACCEPTANCE FAIL")
		os.Exit(1)
	}
	fmt.Println("OVERLAY ACCEPTANCE PASS")
}
