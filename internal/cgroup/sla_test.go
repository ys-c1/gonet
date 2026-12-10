package cgroup_test

import (
	"context"
	"errors"
	"fmt"
	"math"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"gonet/internal/cgroup"
	"gonet/internal/model"
)

// raceEnabled 由 race_flag_test.go 在 -race 构建下设为 true，
// 用于跳过对调度抖动敏感的“退化倍率”断言（SLA 硬阈值仍照常校验）。
var raceEnabled bool

// millibytes 辅助：把 MiB 数转成字节。
func mib(n int64) int64 { return n * cgroup.BytesPerMB }

// assertInvariant 校验快照的恒等式，任何一项不成立都视为统计错误。
func assertInvariant(t *testing.T, s cgroup.Stats) {
	t.Helper()
	if s.UsedBytes < 0 || s.AvailableBytes < 0 {
		t.Fatalf("计数出现负数：used=%d avail=%d", s.UsedBytes, s.AvailableBytes)
	}
	if s.UsedBytes+s.AvailableBytes != s.HardLimitBytes {
		t.Fatalf("快照不自洽：used+avail=%d != hard=%d",
			s.UsedBytes+s.AvailableBytes, s.HardLimitBytes)
	}
	if s.HardLimitBytes != s.LimitBytes-s.ReserveBytes {
		t.Fatalf("硬限额推导错误：hard=%d limit=%d reserve=%d",
			s.HardLimitBytes, s.LimitBytes, s.ReserveBytes)
	}
	if s.PeakBytes < s.UsedBytes {
		t.Fatalf("峰值小于当前用量：peak=%d used=%d", s.PeakBytes, s.UsedBytes)
	}
	if s.AcquiredBytes-s.ReleasedBytes != s.UsedBytes {
		t.Fatalf("字节流水不平：acquired=%d released=%d used=%d",
			s.AcquiredBytes, s.ReleasedBytes, s.UsedBytes)
	}
	if s.PeakBytes > s.HardLimitBytes {
		t.Fatalf("峰值越过硬限额：peak=%d hard=%d", s.PeakBytes, s.HardLimitBytes)
	}
}

// TestConfigValidation 覆盖构造与入参校验。
func TestConfigValidation(t *testing.T) {
	if _, err := cgroup.NewQuota(cgroup.Config{LimitBytes: 0}); !errors.Is(err, model.ErrBadOption) {
		t.Fatalf("零限额应报 ErrBadOption，got %v", err)
	}
	if _, err := cgroup.NewQuota(cgroup.Config{LimitBytes: -1}); !errors.Is(err, model.ErrBadOption) {
		t.Fatalf("负限额应报 ErrBadOption，got %v", err)
	}
	if _, err := cgroup.NewQuota(cgroup.Config{LimitBytes: 100, ReserveBytes: -1}); !errors.Is(err, model.ErrBadOption) {
		t.Fatalf("负预留应报错，got %v", err)
	}
	if _, err := cgroup.NewQuota(cgroup.Config{LimitBytes: 100, ReserveBytes: 100}); !errors.Is(err, model.ErrBadOption) {
		t.Fatalf("预留等于限额应报错，got %v", err)
	}
	if _, err := cgroup.NewQuota(cgroup.Config{LimitBytes: 100, ReserveBytes: 101}); !errors.Is(err, model.ErrBadOption) {
		t.Fatalf("预留超过限额应报错，got %v", err)
	}
	if _, err := cgroup.NewMemoryQuota(0); !errors.Is(err, model.ErrBadOption) {
		t.Fatalf("NewMemoryQuota(0) 应报错，got %v", err)
	}
	if _, err := cgroup.NewManager(cgroup.Limit{}); !errors.Is(err, model.ErrBadOption) {
		t.Fatalf("NewManager(空 Limit) 应报错，got %v", err)
	}

	q, err := cgroup.NewMemoryQuota(128, cgroup.WithReservePercent(0.1))
	if err != nil {
		t.Fatal(err)
	}
	wantReserve := int64(float64(mib(128)) * 0.1) // 128MiB 的 10% = 12.8MiB（字节截断）
	if got := q.Config().ReserveBytes; got != wantReserve {
		t.Fatalf("10%% 预留应为 %d 字节，got %d", wantReserve, got)
	}
	st := q.Stats()
	if st.HardLimitBytes != mib(128)-wantReserve {
		t.Fatalf("硬限额应为 %d，got %d", mib(128)-wantReserve, st.HardLimitBytes)
	}

	q2 := cgroup.NewDefaultQuota()
	if q2.Stats().LimitBytes != cgroup.DefaultLimitBytes {
		t.Fatalf("默认限额应为 512MiB：%d", q2.Stats().LimitBytes)
	}

	// 非法申请/归还要么返回参数错误，要么返回冲突，且不得改动计数。
	before := q2.Stats()
	if err := q2.Acquire(0); !errors.Is(err, model.ErrBadOption) {
		t.Fatalf("Acquire(0) 应报参数错误：%v", err)
	}
	if err := q2.Acquire(-7); !errors.Is(err, model.ErrBadOption) {
		t.Fatalf("Acquire(-7) 应报参数错误：%v", err)
	}
	if err := q2.Release(0); !errors.Is(err, model.ErrBadOption) {
		t.Fatalf("Release(0) 应报参数错误：%v", err)
	}
	if err := q2.Release(mib(1)); !errors.Is(err, model.ErrConflict) {
		t.Fatalf("空配额 Release 应报冲突：%v", err)
	}
	after := q2.Stats()
	if after != before {
		t.Fatalf("非法调用不应改变统计：before=%+v after=%+v", before, after)
	}

	// 单次申请超过硬限额：必然拒绝，且计入 RejectCalls。
	if err := q2.Acquire(mib(513)); !errors.Is(err, cgroup.ErrQuotaExceeded) {
		t.Fatalf("超过硬限额的申请应被拒绝：%v", err)
	}
	if q2.Stats().RejectCalls != 1 || q2.Stats().UsedBytes != 0 {
		t.Fatalf("超大申请拒绝后计数异常：%+v", q2.Stats())
	}
}

// TestIncidentReplay512MB 完整重演事故数字：
// 512MiB 限额，workload 以 10MiB 块连续尝试 120 次（合计 1200MiB ≈ 1.2GB），
// 期间不释放（模拟泄漏式申请）。验收：准入峰值不越限、偏差 ≤5%、
// 拒绝发生在真实分配之前、OOM=0、统计恒等式成立。
func TestIncidentReplay512MB(t *testing.T) {
	const (
		limitMB  = cgroup.DefaultLimitMB // 512
		chunkMB  = 10
		attempts = 120 // 120 * 10MiB = 1200MiB
	)
	q := cgroup.NewDefaultQuota()

	var maxLatencyNS atomic.Int64
	for i := 0; i < attempts; i++ {
		n := mib(chunkMB)
		start := time.Now()
		err := q.Acquire(n)
		if d := time.Since(start).Nanoseconds(); d > maxLatencyNS.Load() {
			maxLatencyNS.Store(d)
		}
		if err != nil {
			if !errors.Is(err, cgroup.ErrQuotaExceeded) {
				t.Fatalf("第 %d 次申请返回意外错误：%v", i, err)
			}
			continue
		}
	}

	st := q.Stats()
	assertInvariant(t, st)

	wantAdmitted := int64(limitMB/chunkMB) * chunkMB // 51*10 = 510MiB
	if st.UsedBytes != mib(wantAdmitted) {
		t.Fatalf("应准入 %dMiB，实际 used=%d（%dMiB）",
			wantAdmitted, st.UsedBytes, st.UsedBytes/cgroup.BytesPerMB)
	}
	if st.PeakBytes != st.UsedBytes {
		t.Fatalf("无释放场景峰值应等于当前用量：peak=%d used=%d", st.PeakBytes, st.UsedBytes)
	}
	if st.LimitBytes != mib(limitMB) {
		t.Fatalf("限额常量错误：%d", st.LimitBytes)
	}
	if st.PeakBytes > st.LimitBytes {
		t.Fatalf("峰值 %d 超过名义限额 %d（偏差 %.2f%%）",
			st.PeakBytes, st.LimitBytes, st.Deviation()*100)
	}
	dev := math.Abs(st.Deviation())
	if dev > cgroup.MaxDeviation {
		t.Fatalf("限额生效偏差 %.2f%% 超过 5%%", dev*100)
	}
	// 10MiB 块粒度导致的少用最多 10MiB，偏差仅 1.95%。
	if got := (float64(st.LimitBytes-st.PeakBytes) / float64(st.LimitBytes)); got > cgroup.MaxDeviation {
		t.Fatalf("少用比例 %.2f%% 超过 5%%", got*100)
	}
	if st.RejectCalls != attempts-limitMB/chunkMB { // 120-51=69
		t.Fatalf("拒绝次数应为 69，got %d", st.RejectCalls)
	}
	if st.AcquireCalls != limitMB/chunkMB {
		t.Fatalf("成功次数应为 51，got %d", st.AcquireCalls)
	}
	if st.OOMEvents != 0 {
		t.Fatalf("同步准入下 OOM 必须为 0，got %d", st.OOMEvents)
	}
	if maxLatencyNS.Load() > int64(cgroup.EnforcementLatencyBudget) {
		t.Fatalf("单次生效延迟 %v 超过 1s 预算", time.Duration(maxLatencyNS.Load()))
	}
	t.Logf("事故重演：尝试 %dMiB，准入峰值 %dMiB，偏差 %.3f%%，拒绝 %d 次，"+
		"最大单次生效延迟 %v，OOM=%d",
		attempts*chunkMB, st.PeakBytes/cgroup.BytesPerMB, st.Deviation()*100,
		st.RejectCalls, time.Duration(maxLatencyNS.Load()), st.OOMEvents)

	// 归还全部已准入字节后计数归零，限额可再次精确用满。
	if err := q.Release(st.UsedBytes); err != nil {
		t.Fatalf("聚合归还失败：%v", err)
	}
	if st2 := q.Stats(); st2.UsedBytes != 0 || st2.AvailableBytes != st2.HardLimitBytes {
		t.Fatalf("归还后应全空：%+v", st2)
	}
	for i := 0; i < limitMB; i++ { // 1MiB 块 × 512 = 精确 512MiB
		if err := q.Acquire(mib(1)); err != nil {
			t.Fatalf("第 %d 个 1MiB 申请应成功：%v", i, err)
		}
	}
	st3 := q.Stats()
	assertInvariant(t, st3)
	if st3.UsedBytes != st3.LimitBytes || st3.PeakBytes != st3.LimitBytes {
		t.Fatalf("1MiB 粒度应精确用满 512MiB：%+v", st3)
	}
	if err := q.Acquire(1); !errors.Is(err, cgroup.ErrQuotaExceeded) {
		t.Fatalf("用满后 1 字节也应被拒绝：%v", err)
	}
	if q.Stats().UsedBytes != st3.LimitBytes {
		t.Fatal("被拒绝的申请不得改变用量")
	}
}

// TestEnforcementLatencyBudget 直接验收“生效延迟 ≤ 1s”：
// 边界上的拒绝调用是同步的，逐次与高并发突发都必须在预算内返回。
func TestEnforcementLatencyBudget(t *testing.T) {
	q := cgroup.NewDefaultQuota()
	for i := 0; i < cgroup.DefaultLimitMB; i++ {
		if err := q.Acquire(mib(1)); err != nil {
			t.Fatal(err)
		}
	}

	// 单次拒绝延迟分布（2000 次）。
	const n = 2000
	ds := make([]time.Duration, 0, n)
	var worst time.Duration
	for i := 0; i < n; i++ {
		start := time.Now()
		err := q.Acquire(1)
		d := time.Since(start)
		if !errors.Is(err, cgroup.ErrQuotaExceeded) {
			t.Fatalf("边界申请必须被拒绝：%v", err)
		}
		ds = append(ds, d)
		if d > worst {
			worst = d
		}
		if d > cgroup.EnforcementLatencyBudget {
			t.Fatalf("第 %d 次生效延迟 %v > 1s", i, d)
		}
	}
	sort.Slice(ds, func(i, j int) bool { return ds[i] < ds[j] })
	p99 := ds[n*99/100]
	t.Logf("边界拒绝延迟：p50=%v p99=%v max=%v（预算 %v）",
		ds[n/2], p99, worst, cgroup.EnforcementLatencyBudget)
	if p99 > 10*time.Millisecond && !raceEnabled {
		t.Fatalf("p99 拒绝延迟 %v 异常偏高（>10ms）", p99)
	}

	// 32 个 goroutine 同时在边界上猛申请，整批突发的墙钟时间也必须 < 1s。
	const workers, perWorker = 32, 1000
	var wg sync.WaitGroup
	burstStart := time.Now()
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < perWorker; i++ {
				_ = q.Acquire(mib(1)) // 全部应被拒绝
			}
		}()
	}
	wg.Wait()
	burst := time.Since(burstStart)
	t.Logf("并发边界突发 %d 次拒绝总耗时 %v", workers*perWorker, burst)
	if burst > cgroup.EnforcementLatencyBudget {
		t.Fatalf("并发突发生效耗时 %v > 1s", burst)
	}
}

// TestStatsConsistentUnderConcurrency 在校验器持续读取快照的同时，
// 多 worker 通过阻塞申请/归还制造负载；任何时刻快照恒等式都必须成立，
// 且结束后字节流水完全归零。
func TestStatsConsistentUnderConcurrency(t *testing.T) {
	const limitMB = 256
	q, err := cgroup.NewMemoryQuota(limitMB)
	if err != nil {
		t.Fatal(err)
	}

	var stop int32
	var checkerBad atomic.Int32
	var checkerWg sync.WaitGroup
	checkerWg.Add(1)
	go func() {
		defer checkerWg.Done()
		for atomic.LoadInt32(&stop) == 0 {
			s := q.Stats()
			if s.UsedBytes < 0 || s.UsedBytes > s.HardLimitBytes ||
				s.UsedBytes+s.AvailableBytes != s.HardLimitBytes ||
				s.AcquiredBytes-s.ReleasedBytes != s.UsedBytes {
				checkerBad.Store(1)
				return
			}
			time.Sleep(20 * time.Microsecond)
		}
	}()

	const workers, rounds = 8, 1500
	chunks := []int64{mib(1), mib(2), mib(4)}
	var granted atomic.Int64
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			ctx := context.Background()
			for i := 0; i < rounds; i++ {
				n := chunks[(id+i)%len(chunks)]
				if err := q.AcquireWait(ctx, n); err != nil {
					t.Errorf("AcquireWait 不应失败：%v", err)
					return
				}
				granted.Add(n)
				// 短暂持有后归还，制造真实的占用/释放交错。
				if i%17 == 0 {
					runtime.Gosched()
				}
				if err := q.Release(n); err != nil {
					t.Errorf("Release 失败：%v", err)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	atomic.StoreInt32(&stop, 1)
	checkerWg.Wait()

	if checkerBad.Load() != 0 {
		t.Fatal("并发期间统计快照出现不自洽")
	}
	st := q.Stats()
	assertInvariant(t, st)
	if st.UsedBytes != 0 || st.AvailableBytes != st.HardLimitBytes {
		t.Fatalf("全部归还后用量应为 0：%+v", st)
	}
	if st.AcquiredBytes != st.ReleasedBytes {
		t.Fatalf("累计准入 %d 与归还 %d 不平", st.AcquiredBytes, st.ReleasedBytes)
	}
	if st.AcquiredBytes != granted.Load() {
		t.Fatalf("独立计数 %d 与 Quota 累计准入 %d 不一致（并发计数错误）",
			granted.Load(), st.AcquiredBytes)
	}
	if st.AcquireCalls != st.ReleaseCalls {
		t.Fatalf("申请次数 %d 与归还次数 %d 不配对", st.AcquireCalls, st.ReleaseCalls)
	}
}

// TestConcurrentNonBlockingCounting 用非阻塞申请制造高竞争，
// 每个成功申请立即配对归还；结束后计数必须精确配对、无漂移。
func TestConcurrentNonBlockingCounting(t *testing.T) {
	const limitMB = 16
	q, err := cgroup.NewMemoryQuota(limitMB)
	if err != nil {
		t.Fatal(err)
	}

	const workers, rounds = 16, 2000
	chunks := []int64{mib(1), mib(2), mib(3), mib(4)}
	var (
		successBytes atomic.Int64
		successCount atomic.Int64
		rejectCount  atomic.Int64
		errorCount   atomic.Int64
	)
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < rounds; i++ {
				n := chunks[(id*3+i)%len(chunks)]
				err := q.Acquire(n)
				if err == nil {
					successCount.Add(1)
					successBytes.Add(n)
					if rerr := q.Release(n); rerr != nil {
						t.Errorf("配对 Release 失败：%v", rerr)
						return
					}
					continue
				}
				if errors.Is(err, cgroup.ErrQuotaExceeded) {
					rejectCount.Add(1)
					continue
				}
				errorCount.Add(1)
				t.Errorf("意外错误：%v", err)
				return
			}
		}(w)
	}
	wg.Wait()

	st := q.Stats()
	assertInvariant(t, st)
	if errorCount.Load() != 0 {
		t.Fatal("存在非预期错误")
	}
	if st.UsedBytes != 0 {
		t.Fatalf("所有申请都已配对归还，used 应为 0，got %d", st.UsedBytes)
	}
	if st.AcquireCalls != successCount.Load() || st.ReleaseCalls != successCount.Load() {
		t.Fatalf("调用计数不配对：acquire=%d release=%d 独立成功=%d",
			st.AcquireCalls, st.ReleaseCalls, successCount.Load())
	}
	if st.AcquiredBytes != successBytes.Load() || st.ReleasedBytes != successBytes.Load() {
		t.Fatalf("字节计数错误：quota acquired=%d released=%d 独立=%d",
			st.AcquiredBytes, st.ReleasedBytes, successBytes.Load())
	}
	if st.RejectCalls != rejectCount.Load() {
		t.Fatalf("拒绝计数不一致：quota=%d 独立=%d", st.RejectCalls, rejectCount.Load())
	}
	if rejectCount.Load() == 0 {
		t.Fatal("16MiB 限额 + 16 worker 应当观察到竞争拒绝")
	}
	t.Logf("并发非阻塞：成功 %d 次/%dMiB，拒绝 %d 次，计数全部一致",
		successCount.Load(), successBytes.Load()/cgroup.BytesPerMB, rejectCount.Load())
}

// TestBoundarySoakNoDegradation 在限额边界上长跑 10 万轮
// “拒绝 → 归还一块 → 重新准入一块”，验证计数不漂移、延迟不退化、无内存泄漏。
func TestBoundarySoakNoDegradation(t *testing.T) {
	const (
		limitMB = 64
		rounds  = 100000
		window  = 1000
	)
	q, err := cgroup.NewMemoryQuota(limitMB)
	if err != nil {
		t.Fatal(err)
	}
	chunk := mib(1)
	for i := 0; i < limitMB; i++ {
		if err := q.Acquire(chunk); err != nil {
			t.Fatal(err)
		}
	}
	if st := q.Stats(); st.UsedBytes != mib(limitMB) || st.AvailableBytes != 0 {
		t.Fatalf("初始用满失败：%+v", st)
	}

	early := make([]time.Duration, 0, window)
	late := make([]time.Duration, 0, window)
	var maxReject time.Duration
	var memBefore runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&memBefore)
	goroutinesBefore := runtime.NumGoroutine()

	for i := 0; i < rounds; i++ {
		start := time.Now()
		err := q.Acquire(1) // 边界上的超额请求必须被拒
		d := time.Since(start)
		if !errors.Is(err, cgroup.ErrQuotaExceeded) {
			t.Fatalf("轮 %d：边界申请应被拒绝：%v", i, err)
		}
		if d > maxReject {
			maxReject = d
		}
		if i < window {
			early = append(early, d)
		}
		if i >= rounds-window {
			late = append(late, d)
		}

		if err := q.Release(chunk); err != nil { // 腾出 1MiB
			t.Fatalf("轮 %d Release 失败：%v", i, err)
		}
		if err := q.Acquire(chunk); err != nil { // 立刻重新占满
			t.Fatalf("轮 %d 回填失败：%v", i, err)
		}
	}

	st := q.Stats()
	assertInvariant(t, st)
	if st.UsedBytes != mib(limitMB) {
		t.Fatalf("浸泡后用量漂移：%d", st.UsedBytes)
	}
	// 计数精确：初始 64 次准入 + 每轮 1 次；每轮 1 次归还；拒绝每轮 1 次。
	if st.AcquireCalls != int64(limitMB+rounds) {
		t.Fatalf("AcquireCalls=%d，期望 %d", st.AcquireCalls, limitMB+rounds)
	}
	if st.ReleaseCalls != int64(rounds) {
		t.Fatalf("ReleaseCalls=%d，期望 %d", st.ReleaseCalls, rounds)
	}
	if st.RejectCalls != int64(rounds) {
		t.Fatalf("RejectCalls=%d，期望 %d", st.RejectCalls, rounds)
	}
	if st.AcquiredBytes != int64(limitMB+rounds)*chunk ||
		st.ReleasedBytes != int64(rounds)*chunk {
		t.Fatalf("字节计数漂移：acquired=%d released=%d", st.AcquiredBytes, st.ReleasedBytes)
	}
	if maxReject > cgroup.EnforcementLatencyBudget {
		t.Fatalf("浸泡中最大拒绝延迟 %v 超过 1s", maxReject)
	}

	// 延迟不退化：比较首窗与末窗中位数（race 下调度抖动大，跳过倍率断言）。
	sort.Slice(early, func(i, j int) bool { return early[i] < early[j] })
	sort.Slice(late, func(i, j int) bool { return late[i] < late[j] })
	earlyMed := early[window/2]
	lateMed := late[window/2]
	t.Logf("边界浸泡 %d 轮：拒绝延迟中位 首窗=%v 末窗=%v，max=%v",
		rounds, earlyMed, lateMed, maxReject)
	if !raceEnabled {
		if lateMed > 10*time.Millisecond {
			t.Fatalf("末窗拒绝中位延迟 %v 超过 10ms，疑似退化", lateMed)
		}
		if lateMed > earlyMed*20+100*time.Microsecond {
			t.Fatalf("边界长期运行后延迟退化：early=%v late=%v", earlyMed, lateMed)
		}
	}

	// 排空后内存/ goroutine 不随轮次增长。
	for i := 0; i < limitMB; i++ {
		if err := q.Release(chunk); err != nil {
			t.Fatal(err)
		}
	}
	if st := q.Stats(); st.UsedBytes != 0 {
		t.Fatalf("排空后 used=%d", st.UsedBytes)
	}
	runtime.GC()
	var memAfter runtime.MemStats
	runtime.ReadMemStats(&memAfter)
	goroutinesAfter := runtime.NumGoroutine()
	if growth := int64(memAfter.HeapAlloc) - int64(memBefore.HeapAlloc); growth > 4<<20 {
		t.Fatalf("10 万轮浸泡后堆增长 %d 字节，疑似泄漏", growth)
	}
	if goroutinesAfter > goroutinesBefore+2 {
		t.Fatalf("goroutine 数从 %d 涨到 %d，疑似泄漏", goroutinesBefore, goroutinesAfter)
	}
}

// TestAcquireWaitBlocking 覆盖阻塞准入的取消、超时、唤醒与关闭语义。
func TestAcquireWaitBlocking(t *testing.T) {
	q, err := cgroup.NewMemoryQuota(1) // 1MiB
	if err != nil {
		t.Fatal(err)
	}
	if err := q.Acquire(mib(1)); err != nil {
		t.Fatal(err)
	}

	// 超时：额度满，等待 50ms 后返回 DeadlineExceeded，且等待计数归零。
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	start := time.Now()
	err = q.AcquireWait(ctx, 1)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("应超时，got %v", err)
	}
	if d := time.Since(start); d > time.Second {
		t.Fatalf("超时等待耗时异常：%v", d)
	}
	if w := q.Stats().Waiters; w != 0 {
		t.Fatalf("超时后 Waiters 应为 0，got %d", w)
	}

	// 立即取消。
	ctx2, cancel2 := context.WithCancel(context.Background())
	cancel2()
	if err := q.AcquireWait(ctx2, 1); !errors.Is(err, context.Canceled) {
		t.Fatalf("应返回 Canceled，got %v", err)
	}

	// 释放唤醒：一个等待者阻塞，主流程释放后它应拿到额度。
	got := make(chan error, 1)
	go func() {
		got <- q.AcquireWait(context.Background(), mib(1))
	}()
	deadline := time.Now().Add(2 * time.Second)
	for q.Stats().Waiters != 1 && time.Now().Before(deadline) {
		runtime.Gosched()
	}
	if w := q.Stats().Waiters; w != 1 {
		t.Fatalf("等待者未登记：Waiters=%d", w)
	}
	if err := q.Release(mib(1)); err != nil { // 腾出 1MiB（原占用）
		t.Fatal(err)
	}
	select {
	case err := <-got:
		if err != nil {
			t.Fatalf("释放后等待者应成功：%v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Release 后等待者未被唤醒")
	}
	if st := q.Stats(); st.UsedBytes != mib(1) {
		t.Fatalf("唤醒后等待者应占用 1MiB，used=%d", st.UsedBytes)
	}
	if err := q.Release(mib(1)); err != nil { // 归还等待者的占用
		t.Fatal(err)
	}

	// Close 唤醒所有等待者并返回 ErrQuotaClosed；关闭后 Release 仍可排空。
	if err := q.Acquire(mib(1)); err != nil {
		t.Fatal(err)
	}
	closedErr := make(chan error, 1)
	go func() { closedErr <- q.AcquireWait(context.Background(), 1) }()
	deadline = time.Now().Add(2 * time.Second)
	for q.Stats().Waiters != 1 && time.Now().Before(deadline) {
		runtime.Gosched()
	}
	if err := q.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-closedErr:
		if !errors.Is(err, cgroup.ErrQuotaClosed) {
			t.Fatalf("关闭后等待者应得 ErrQuotaClosed，got %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Close 未唤醒等待者")
	}
	if err := q.Acquire(1); !errors.Is(err, cgroup.ErrQuotaClosed) {
		t.Fatalf("关闭后 Acquire 应返回 ErrQuotaClosed，got %v", err)
	}
	if err := q.Release(mib(1)); err != nil {
		t.Fatalf("关闭后应允许 Release 排空：%v", err)
	}
}

// TestAllocatorRealMemory 通过 Allocator 做真实分配，核对配额计数与
// 运行时堆内存的对应关系，并验证越界申请不触达分配。
func TestAllocatorRealMemory(t *testing.T) {
	q, err := cgroup.NewMemoryQuota(32) // 32MiB
	if err != nil {
		t.Fatal(err)
	}
	a := cgroup.NewAllocator(q)

	var heapBefore runtime.MemStats
	runtime.ReadMemStats(&heapBefore)

	blocks := make([][]byte, 0, 4)
	for i := 0; i < 4; i++ { // 4 × 6MiB = 24MiB 真实驻留
		b, err := a.Alloc(6 << 20)
		if err != nil {
			t.Fatalf("第 %d 次真实分配失败：%v", i, err)
		}
		for p := 0; p < len(b); p += 4096 { // 逐页触达，迫使 RSS 落地
			b[p] = byte(i + p)
		}
		blocks = append(blocks, b)
	}
	if st := q.Stats(); st.UsedBytes != mib(24) {
		t.Fatalf("真实分配后计数应为 24MiB，got %d", st.UsedBytes)
	}
	if b, err := a.Alloc(16 << 20); !errors.Is(err, cgroup.ErrQuotaExceeded) || b != nil {
		t.Fatalf("24+16>32 应被准入拒绝且返回 nil：b=%v err=%v", b != nil, err)
	}
	if st := q.Stats(); st.UsedBytes != mib(24) || st.OOMEvents != 0 {
		t.Fatalf("被拒绝的真实申请不得记账/OOM：%+v", st)
	}

	var heapAfter runtime.MemStats
	runtime.ReadMemStats(&heapAfter)
	if growth := int64(heapAfter.HeapAlloc) - int64(heapBefore.HeapAlloc); growth < 16<<20 {
		t.Fatalf("24MiB 存活切片应反映到堆统计，HeapAlloc 增长仅 %d", growth)
	}
	if rss, err := cgroup.RSSBytes(); err == nil {
		t.Logf("进程 RSS=%dMiB；配额托管=%dMiB；运行时内存估计=%dMiB",
			rss/cgroup.BytesPerMB, q.Stats().UsedBytes/cgroup.BytesPerMB,
			cgroup.ProcessMemoryBytes()/cgroup.BytesPerMB)
	}

	for _, b := range blocks {
		if err := a.Free(b); err != nil {
			t.Fatalf("Free 失败：%v", err)
		}
	}
	if st := q.Stats(); st.UsedBytes != 0 {
		t.Fatalf("全部 Free 后计数应归零：%d", st.UsedBytes)
	}

	// 精确用满 32MiB 的真实分配也必须成功，随后释放。
	full, err := a.Alloc(32 << 20)
	if err != nil {
		t.Fatalf("精确等于硬限额的分配应成功：%v", err)
	}
	if q.Stats().UsedBytes != mib(32) {
		t.Fatalf("用满计数错误：%d", q.Stats().UsedBytes)
	}
	if err := a.Free(full); err != nil {
		t.Fatal(err)
	}
}

// TestAllocatorOOMPath 验证极端非法分配会被转成 ErrOOM、计入 OOMEvents
// 并回滚额度，而不是拖垮进程或留下计数漂移。
func TestAllocatorOOMPath(t *testing.T) {
	q, err := cgroup.NewQuota(cgroup.Config{LimitBytes: 1 << 62}) // 计数额度允许
	if err != nil {
		t.Fatal(err)
	}
	a := cgroup.NewAllocator(q)
	b, err := a.Alloc(1 << 62) // 超出运行时可分配上限，makeslice 恐慌可恢复
	if !errors.Is(err, cgroup.ErrOOM) || b != nil {
		t.Fatalf("应返回 ErrOOM 且切片为 nil：b=%v err=%v", b != nil, err)
	}
	st := q.Stats()
	if st.OOMEvents != 1 {
		t.Fatalf("OOMEvents 应为 1，got %d", st.OOMEvents)
	}
	// 失败后额度已回滚：当前用量归零，累计准入/归还流水平衡
	// （AcquiredBytes 是审计计数，保留本次尝试的历史值）。
	if st.UsedBytes != 0 {
		t.Fatalf("OOM 后额度应回滚至 used=0：%+v", st)
	}
	if st.AcquiredBytes != st.ReleasedBytes {
		t.Fatalf("OOM 回滚后流水应平衡：acquired=%d released=%d",
			st.AcquiredBytes, st.ReleasedBytes)
	}
}

// TestLegacyAPICoexistence 保证旧的 Check/Headroom/Valid 语义与新 Quota
// 能在同一套限额数字下协同，既有测试不被破坏。
func TestLegacyAPICoexistence(t *testing.T) {
	l := cgroup.Limit{MemoryMB: cgroup.DefaultLimitMB, CPUCores: 1.5}
	if over, _ := cgroup.Check(l, cgroup.Usage{MemoryMB: 100, CPUShare: 1}); over {
		t.Fatal("100MB/1 核不应超限")
	}
	if over, dim := cgroup.Check(l, cgroup.Usage{MemoryMB: 512}); over {
		t.Fatalf("恰好 512MB（严格大于才超限）不应判超限：%s", dim)
	}
	if over, dim := cgroup.Check(l, cgroup.Usage{MemoryMB: 513}); !over || dim != "memory" {
		t.Fatalf("513MB 应判 memory 超限：%v %s", over, dim)
	}
	if cgroup.Headroom(l, cgroup.Usage{MemoryMB: 100}) != 412 {
		t.Fatal("512-100 余量应为 412（旧 API 按 MB 整数）")
	}
	if !cgroup.Valid(l) || cgroup.Valid(cgroup.Limit{}) {
		t.Fatal("Valid 语义被改变")
	}

	q := cgroup.NewDefaultQuota()
	for i := 0; i < cgroup.DefaultLimitMB; i++ {
		if err := q.Acquire(mib(1)); err != nil {
			t.Fatal(err)
		}
	}
	usedMB := q.UsedMB()
	if usedMB != cgroup.DefaultLimitMB {
		t.Fatalf("UsedMB 应为 512，got %d", usedMB)
	}
	if over, dim := cgroup.Check(l, cgroup.Usage{MemoryMB: usedMB}); over {
		t.Fatalf("配额精确用满时旧 Check 不应报超限：%s", dim)
	}
	if h := cgroup.Headroom(q.Limit(), cgroup.Usage{MemoryMB: usedMB}); h != 0 {
		t.Fatalf("用满后旧 Headroom 应为 0，got %d", h)
	}
}

// TestConcurrentIncidentReplay 是端到端的并发事故重演：8 worker 各自按
// 确定性序列申请 1~4MiB 块，总尝试量合计 1200MiB，申请成功的块全部保留
// （模拟泄漏），校验并发计数、偏差、延迟、一致性与零 OOM。
func TestConcurrentIncidentReplay(t *testing.T) {
	q := cgroup.NewDefaultQuota()

	var stop int32
	var badSnapshot atomic.Int32
	var checkerWg sync.WaitGroup
	checkerWg.Add(1)
	go func() {
		defer checkerWg.Done()
		for atomic.LoadInt32(&stop) == 0 {
			s := q.Stats()
			if s.UsedBytes+s.AvailableBytes != s.HardLimitBytes ||
				s.AcquiredBytes-s.ReleasedBytes != s.UsedBytes ||
				s.PeakBytes > s.HardLimitBytes {
				badSnapshot.Store(1)
				return
			}
			time.Sleep(100 * time.Microsecond)
		}
	}()

	const workers = 8
	// 每个 worker 的计划：150 个块，块大小由 LCG 从 {1,2,4} MiB 中取，
	// 用固定种子保证可复现；每 worker 名义尝试 150MiB 上下，总量 ≥1200MiB。
	var (
		attemptedBytes atomic.Int64
		grantedBytes   atomic.Int64
		grantedCalls   atomic.Int64
		rejectedCalls  atomic.Int64
		maxLatencyNS   atomic.Int64
	)
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			seed := uint64(0x9e3779b97f4a7c15 ^ uint64(id+1)*0x100000001b3)
			prng := func() uint64 {
				seed = seed*6364136223846793005 + 1442695040888963407
				return seed
			}
			for i := 0; i < 150; i++ {
				sizeMB := []int64{1, 2, 4}[prng()%3]
				n := sizeMB * cgroup.BytesPerMB
				attemptedBytes.Add(n)
				start := time.Now()
				err := q.Acquire(n)
				if d := time.Since(start).Nanoseconds(); d > maxLatencyNS.Load() {
					maxLatencyNS.Store(d)
				}
				if err == nil {
					grantedBytes.Add(n)
					grantedCalls.Add(1)
					continue
				}
				if !errors.Is(err, cgroup.ErrQuotaExceeded) {
					t.Errorf("意外错误：%v", err)
					return
				}
				rejectedCalls.Add(1)
			}
		}(w)
	}
	wg.Wait()
	atomic.StoreInt32(&stop, 1)
	checkerWg.Wait()

	if badSnapshot.Load() != 0 {
		t.Fatal("并发重演期间快照不自洽")
	}
	if attemptedBytes.Load() < cgroup.IncidentAttemptBytes {
		t.Fatalf("总尝试量 %d 低于事故量级 1200MiB", attemptedBytes.Load())
	}
	st := q.Stats()
	assertInvariant(t, st)
	if st.AcquiredBytes != grantedBytes.Load() || st.AcquireCalls != grantedCalls.Load() ||
		st.RejectCalls != rejectedCalls.Load() {
		t.Fatalf("并发独立计数与 Quota 不一致：quota=%d/%d/%d 独立=%d/%d/%d",
			st.AcquiredBytes, st.AcquireCalls, st.RejectCalls,
			grantedBytes.Load(), grantedCalls.Load(), rejectedCalls.Load())
	}
	if st.UsedBytes != st.AcquiredBytes { // 全程无释放
		t.Fatalf("无释放场景 used 应等于 acquired：%+v", st)
	}
	if st.PeakBytes > st.LimitBytes {
		t.Fatalf("峰值 %d 突破 512MiB 硬边界", st.PeakBytes)
	}
	if math.Abs(st.Deviation()) > cgroup.MaxDeviation {
		t.Fatalf("并发下偏差 %.2f%% 超标", st.Deviation()*100)
	}
	if time.Duration(maxLatencyNS.Load()) > cgroup.EnforcementLatencyBudget {
		t.Fatalf("并发最大生效延迟超标：%v", time.Duration(maxLatencyNS.Load()))
	}
	if st.OOMEvents != 0 {
		t.Fatalf("OOM 次数必须为 0：%d", st.OOMEvents)
	}
	t.Logf("并发事故重演：尝试 %.0fMiB，准入 %.1fMiB（峰值偏差 %.3f%%），拒绝 %d 次，"+
		"最大延迟 %v，OOM=0，快照全程一致",
		float64(attemptedBytes.Load())/float64(cgroup.BytesPerMB),
		float64(st.UsedBytes)/float64(cgroup.BytesPerMB), st.Deviation()*100,
		st.RejectCalls, time.Duration(maxLatencyNS.Load()))

	// 批量归还（模拟 workload 退出释放全部资源）后归零。
	if err := q.Release(st.UsedBytes); err != nil {
		t.Fatalf("批量归还失败：%v", err)
	}
	if q.Stats().UsedBytes != 0 {
		t.Fatal("批量归还后未归零")
	}
}

// Example_statsReport 演示如何读取一份一致的统计报告。
func ExampleQuota_Stats() {
	q := cgroup.NewDefaultQuota()
	_ = q.Acquire(64 * cgroup.BytesPerMB)
	s := q.Stats()
	fmt.Printf("limit=%dMiB used=%dMiB avail=%dMiB deviation=%.1f%%\n",
		s.LimitBytes/cgroup.BytesPerMB,
		s.UsedBytes/cgroup.BytesPerMB,
		s.AvailableBytes/cgroup.BytesPerMB,
		s.Deviation()*100)
	// Output: limit=512MiB used=64MiB avail=448MiB deviation=-87.5%
}
