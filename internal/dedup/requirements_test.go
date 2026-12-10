package dedup

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"gonet/internal/model"
)

// TestIncidentBatchRedelivered1200 复现题面事故：同一批消息被重复投递
// 1200 次。修复后第一次放行，其余 1199 次必须全部拦截，计数精确。
func TestIncidentBatchRedelivered1200(t *testing.T) {
	const ttl = 100_000 // 逻辑时间单位，1200 轮的时钟推进远小于窗口

	// 单键核验：一个 key 连投 1200 次。
	single, err := New(ttl)
	if err != nil {
		t.Fatal(err)
	}
	if single.Seen("msg-0", 0) {
		t.Fatal("第一次投递不应判重")
	}
	blocked := 0
	for r := 1; r < 1200; r++ {
		if single.Seen("msg-0", r) {
			blocked++
		}
	}
	if blocked != 1199 {
		t.Fatalf("单键 1200 投应拦截 1199 次，实际 %d", blocked)
	}

	// 整批核验：batch 个键，每轮投递整批，共 1200 轮。
	const batch = 1000
	w, err := New(ttl)
	if err != nil {
		t.Fatal(err)
	}
	var retAccepted, retDup int64
	for r := 0; r < 1200; r++ {
		for b := 0; b < batch; b++ {
			key := fmt.Sprintf("msg-%d", b)
			if w.Seen(key, r) {
				retDup++
			} else {
				retAccepted++
			}
		}
	}
	if retAccepted != batch {
		t.Fatalf("整批首次放行应为 %d，实际 %d", batch, retAccepted)
	}
	wantDup := int64(batch * 1199)
	if retDup != wantDup {
		t.Fatalf("整批重复拦截应为 %d，实际 %d", wantDup, retDup)
	}
	st := w.Stats()
	if st.Checks != int64(batch*1200) || st.Accepted != retAccepted || st.Duplicates != retDup {
		t.Fatalf("统计计数与返回值聚合不一致：stats=%+v", st)
	}
	if st.Duplicates+st.Accepted != st.Checks {
		t.Fatalf("计数不守恒：%d+%d != %d", st.Duplicates, st.Accepted, st.Checks)
	}
	if w.Len() != batch {
		t.Fatalf("窗口内键数应为 %d，实际 %d", batch, w.Len())
	}
}

// TestRestartStillBlocks8000 验证持久化：落盘并重新加载（等价于进程
// 重启后新建窗口）之后，题面中重启后放过的 8000 条重复必须全部拦住，
// 同时重启后的真正新消息不能被误杀。
func TestRestartStillBlocks8000(t *testing.T) {
	path := filepath.Join(t.TempDir(), "dedup-state.bin")
	const ttl = 100_000
	const batch = 2000

	seed, err := NewFile(ttl, path)
	if err != nil {
		t.Fatal(err)
	}
	for b := 0; b < batch; b++ {
		if seed.Seen(fmt.Sprintf("msg-%d", b), 0) {
			t.Fatal("种子阶段都是首次投递，不应判重")
		}
	}
	if err := seed.Close(); err != nil {
		t.Fatalf("种子快照保存失败：%v", err)
	}
	if info, err := os.Stat(path); err != nil || info.Size() == 0 {
		t.Fatalf("快照文件应存在且非空：info=%v err=%v", info, err)
	}

	// 模拟进程重启：全新 Window 从快照恢复，内存计数从零开始。
	restarted, err := LoadFile(path)
	if err != nil {
		t.Fatalf("重启加载快照失败：%v", err)
	}
	if restarted.Path() != path {
		t.Fatalf("加载后应绑定原路径，实际 %q", restarted.Path())
	}
	if restarted.Len() != batch {
		t.Fatalf("重启后应恢复 %d 个键，实际 %d", batch, restarted.Len())
	}

	const afterRestartDup = 8000
	blocked := 0
	for i := 0; i < afterRestartDup; i++ {
		key := fmt.Sprintf("msg-%d", i%batch)
		if !restarted.Seen(key, i+1) {
			t.Fatalf("重启后第 %d 条重复消息被放行：%s", i, key)
		}
		blocked++
	}
	if blocked != afterRestartDup {
		t.Fatalf("重启后应拦截 %d，实际 %d", afterRestartDup, blocked)
	}
	// 重启后到达的新键必须放行，证明快照没有把历史状态扩大成误杀。
	if restarted.Seen("msg-post-restart-new", 9000) {
		t.Fatal("重启后的全新消息被误判为重复")
	}
	st := restarted.Stats()
	if st.Duplicates != 8000 || st.Accepted != 1 {
		t.Fatalf("重启实例计数错误：%+v", st)
	}
	if restarted.Len() != batch+1 {
		t.Fatalf("新键放行后键数应为 %d，实际 %d", batch+1, restarted.Len())
	}

	// 再落盘、再加载一次，验证可以经历多次重启。
	if err := restarted.Close(); err != nil {
		t.Fatalf("二次保存失败：%v", err)
	}
	again, err := LoadFile(path)
	if err != nil {
		t.Fatalf("二次重启加载失败：%v", err)
	}
	for i := 0; i < 1000; i++ {
		if !again.Seen(fmt.Sprintf("msg-%d", i%batch), i+1) {
			t.Fatalf("第二次重启后重复漏拦：i=%d", i)
		}
	}
}

// TestConcurrentDeliveryCounts 用 16 个 goroutine 并发投递，固定逻辑
// 时钟保证“每个不同键恰好放行一次”，并把各 goroutine 的返回值聚合与
// 窗口原子计数逐项核对。配合 go test -race 验证无数据竞争。
func TestConcurrentDeliveryCounts(t *testing.T) {
	w, err := New(1000)
	if err != nil {
		t.Fatal(err)
	}
	const workers = 16
	const sharedCalls = 4000 // 每个 worker 对 1000 个共享键各投 4 次
	const privateKeys = 2500 // 每个 worker 私有 2500 键，每键投 4 次 = 10000 次
	const globalKeys = 777   // 全局键，每个 worker 投 6000 次
	const globalCalls = 6000
	perWorker := sharedCalls + privateKeys*4 + globalCalls // 20000

	var wg sync.WaitGroup
	var retDup, retAcc atomic.Int64
	start := make(chan struct{})
	for g := 0; g < workers; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			<-start
			var d, a int64
			for i := 0; i < sharedCalls; i++ {
				if w.Seen(fmt.Sprintf("shared-%d", i%1000), 7) {
					d++
				} else {
					a++
				}
			}
			for i := 0; i < privateKeys*4; i++ {
				key := fmt.Sprintf("w%d-private-%d", g, i%privateKeys)
				if w.Seen(key, 7) {
					d++
				} else {
					a++
				}
			}
			for i := 0; i < globalCalls; i++ {
				if w.Seen(fmt.Sprintf("global-%d", i%globalKeys), 7) {
					d++
				} else {
					a++
				}
			}
			retDup.Add(d)
			retAcc.Add(a)
		}(g)
	}
	close(start)
	wg.Wait()

	total := int64(workers * perWorker)
	wantAccepted := int64(1000 + workers*privateKeys + globalKeys)
	st := w.Stats()
	if st.Checks != total {
		t.Fatalf("判定总数应为 %d，实际 %d", total, st.Checks)
	}
	if st.Accepted != wantAccepted {
		t.Fatalf("放行数应为不同键数 %d，实际 %d", wantAccepted, st.Accepted)
	}
	if st.Duplicates != total-wantAccepted {
		t.Fatalf("拦截数应为 %d，实际 %d", total-wantAccepted, st.Duplicates)
	}
	if st.Duplicates != retDup.Load() || st.Accepted != retAcc.Load() {
		t.Fatalf("窗口计数与调用方返回值聚合不一致：stats dup/acc=%d/%d，返回聚合=%d/%d",
			st.Duplicates, st.Accepted, retDup.Load(), retAcc.Load())
	}
	if int64(w.Len()) != wantAccepted {
		t.Fatalf("并发结束后键数应为 %d，实际 %d", wantAccepted, w.Len())
	}
}

// TestSlidingBoundarySemantics 钉死边界口径：now-at < ttl 为窗口内重复，
// now-at == ttl 算过期；过期后再次投递开启新纪元，旧纪元队列节点不能
// 误删新状态。
func TestSlidingBoundarySemantics(t *testing.T) {
	w, err := New(10)
	if err != nil {
		t.Fatal(err)
	}
	steps := []struct {
		now  int
		want bool
	}{
		{0, false},  // 首次
		{9, true},   // 年龄 9，窗口内
		{10, false}, // 年龄恰好 10，边界过期，开新纪元
		{19, true},  // 新纪元 at=10，年龄 9
		{20, false}, // 新纪元年龄恰好 10，再次过期
	}
	for _, c := range steps {
		if got := w.Seen("edge", c.now); got != c.want {
			t.Fatalf("now=%d 期望重复=%v，实际 %v", c.now, c.want, got)
		}
	}
	// at=20 的当前纪元仍在窗口内，Prune(20) 不应删除它。
	if n := w.Prune(20); n != 0 {
		t.Fatalf("Prune(20) 不应清理存活纪元，实际 %d", n)
	}
	if w.Len() != 1 {
		t.Fatalf("应只剩当前纪元 1 个键，实际 %d", w.Len())
	}
	// Prune(30) 时当前纪元年龄恰好 10，清理 1 个。
	if n := w.Prune(30); n != 1 {
		t.Fatalf("Prune(30) 应清理 1 个键，实际 %d", n)
	}
	if w.Len() != 0 {
		t.Fatalf("清理后应为空，实际 %d", w.Len())
	}
}

// TestPruneExactCount 验证 Prune 按边界删除全部过期键并返回准确数量。
func TestPruneExactCount(t *testing.T) {
	w, _ := New(10)
	w.Seen("a", 0)
	w.Seen("b", 1)
	w.Seen("c", 5)
	// now=15：a 年龄 15、b 年龄 14、c 年龄恰好 10，全部过期。
	if n := w.Prune(15); n != 3 {
		t.Fatalf("应清理 3 个过期键，实际 %d", n)
	}
	if w.Len() != 0 {
		t.Fatalf("Prune 后窗口应为空，实际 %d", w.Len())
	}
}

// TestInlineEvictionKeepsMapBounded 验证不调用 Prune 时，Seen 自身的
// 增量淘汰也能回收过期键，且旧纪元节点不会删掉新纪元状态。
func TestInlineEvictionKeepsMapBounded(t *testing.T) {
	w, _ := New(10)
	// 增量淘汰只发生在被判定 key 所属的分片，找一个与 "a" 同分片的键，
	// 这样一次 Seen("a", ...) 的连带淘汰能覆盖两个键。
	a := "a"
	sameShardKey := "b"
	for i := 0; w.shardOf(sameShardKey) != w.shardOf(a); i++ {
		sameShardKey = fmt.Sprintf("same-shard-%d", i)
	}
	w.Seen(a, 0)
	w.Seen(sameShardKey, 0)
	// a 在 now=20 过期后重新投递（新纪元 at=20）；同一次 Seen 的连带
	// 淘汰应跳过 a 的旧节点、删掉已过期的同片键。
	if w.Seen(a, 20) {
		t.Fatal("过期后重新投递应判为非重复")
	}
	if w.Len() != 1 {
		t.Fatalf("增量淘汰后应只剩 a 的新纪元，实际键数 %d", w.Len())
	}
	if !w.Seen(a, 25) { // 新纪元年龄 5，应判重
		t.Fatal("新纪元窗口内应判重")
	}
}

// TestLongRunDistinctKeysBounded 长跑边界：每个时间步都是新键、永不复用，
// 这是 map 内存最容易退化的场景。窗口应靠增量淘汰把键数压在 ttl 量级，
// 而不是随步数增长到 10 万。
func TestLongRunDistinctKeysBounded(t *testing.T) {
	const ttl = 1000
	const steps = 100_000
	w, err := New(ttl)
	if err != nil {
		t.Fatal(err)
	}
	maxLen := 0
	for s := 0; s < steps; s++ {
		w.Seen(fmt.Sprintf("distinct-%d", s), s)
		if s%1000 == 999 {
			w.Prune(s)
			if l := w.Len(); l > maxLen {
				maxLen = l
			}
		}
	}
	st := w.Stats()
	if st.Checks != steps {
		t.Fatalf("判定数应为 %d，实际 %d", steps, st.Checks)
	}
	// 稳态存活键约为 ttl 个；留预算容忍分片与淘汰批次的滞后。
	if maxLen > ttl+64 {
		t.Fatalf("长跑中键数峰值 %d 超过 ttl+64=%d，窗口发生退化", maxLen, ttl+64)
	}
	if w.Len() > ttl+64 {
		t.Fatalf("长跑结束键数 %d 超过 %d", w.Len(), ttl+64)
	}
	t.Logf("长跑 %d 步，Len 峰值=%d，累计淘汰=%d", steps, maxLen, st.Pruned)
}

// TestSnapshotRoundTrip 验证快照往返后时间戳与边界语义完全保持，
// 包括空键、中文与 emoji 键、大批量键。
func TestSnapshotRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "roundtrip.bin")
	const ttl = 100
	w, err := NewFile(ttl, path)
	if err != nil {
		t.Fatal(err)
	}
	special := []string{"", "中文-消息-🚀", "a", "b", "msg-00001"}
	for i, k := range special {
		w.Seen(k, i)
	}
	const n = 5000
	for i := 0; i < n; i++ {
		w.Seen(fmt.Sprintf("k-%05d", i), i%50)
	}
	if err := w.Save(); err != nil {
		t.Fatal(err)
	}

	// 直接解码文件，核对时间戳原样持久化（不依赖判定时钟）。
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	decoded, snapTTL, err := decodeSnapshot(raw)
	if err != nil {
		t.Fatalf("快照解码失败：%v", err)
	}
	if snapTTL != 100 {
		t.Fatalf("快照 ttl 应为 100，实际 %d", snapTTL)
	}
	atOf := make(map[string]int64, len(decoded))
	for _, e := range decoded {
		atOf[e.key] = e.at
	}
	if atOf["k-00000"] != 0 || atOf["k-00001"] != 1 || atOf["k-00050"] != 0 {
		t.Fatalf("批量键时间戳未原样持久化：%d %d %d", atOf["k-00000"], atOf["k-00001"], atOf["k-00050"])
	}
	if atOf["中文-消息-🚀"] != 1 {
		t.Fatalf("特殊键时间戳未持久化：%d", atOf["中文-消息-🚀"])
	}

	w2, err := LoadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if w2.Len() != w.Len() {
		t.Fatalf("往返后键数变化：%d -> %d", w.Len(), w2.Len())
	}
	// 所有种子时间戳都在 [0,49]，用同一个单调时刻 now=49 核验：
	// 最大年龄 49 < ttl=100，全部应判重；此时队首纪元也未过期，
	// 连带淘汰不会提前删掉任何键。
	allKeys := make([]string, 0, len(special)+n)
	allKeys = append(allKeys, special...)
	for i := 0; i < n; i++ {
		allKeys = append(allKeys, fmt.Sprintf("k-%05d", i))
	}
	for _, k := range allKeys {
		if !w2.Seen(k, 49) {
			t.Fatalf("往返后键 %q 在 now=49 时应判重", k)
		}
	}
	// 单键边界抽查，时钟单调推进：k-00000 的 at=0，now=99 仍在窗口内，
	// now=100 恰好到边界，按约定过期放行。
	if !w2.Seen("k-00000", 99) {
		t.Fatal("k-00000 在年龄 99 时应判重")
	}
	if w2.Seen("k-00000", 100) {
		t.Fatal("k-00000 在年龄恰好 ttl 时应过期放行")
	}
}

// TestSnapshotValidationAndErrors 覆盖错误分支与损坏检测：坏 ttl、
// 缺失文件、CRC 损坏、路径不可写、ttl 不匹配。
func TestSnapshotValidationAndErrors(t *testing.T) {
	if _, err := New(0); err != model.ErrBadOption {
		t.Fatalf("New(0) 应返回 model.ErrBadOption，实际 %v", err)
	}
	if _, err := New(-1); err != model.ErrBadOption {
		t.Fatalf("New(-1) 应返回 model.ErrBadOption，实际 %v", err)
	}
	if _, err := NewFile(0, "x.bin"); err != model.ErrBadOption {
		t.Fatalf("NewFile(0) 应返回 model.ErrBadOption，实际 %v", err)
	}
	if _, err := LoadFile(filepath.Join(t.TempDir(), "missing.bin")); err == nil {
		t.Fatal("加载不存在的快照应报错")
	}

	// 魔数/长度不对的文件。
	bad := filepath.Join(t.TempDir(), "bad.bin")
	if err := os.WriteFile(bad, []byte("this is definitely not a dedup snapshot"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadFile(bad); err == nil {
		t.Fatal("非快照文件应加载失败")
	}

	// 合法快照翻转一个字节，CRC 必须拦住。
	good := filepath.Join(t.TempDir(), "good.bin")
	gw, err := NewFile(10, good)
	if err != nil {
		t.Fatal(err)
	}
	gw.Seen("k", 0)
	if err := gw.Close(); err != nil {
		t.Fatal(err)
	}
	corrupt := filepath.Join(t.TempDir(), "corrupt.bin")
	raw, err := os.ReadFile(good)
	if err != nil {
		t.Fatal(err)
	}
	raw[30] ^= 0xFF // 翻转条目区一个字节
	if err := os.WriteFile(corrupt, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadFile(corrupt); err == nil {
		t.Fatal("CRC 损坏的快照应加载失败，而不是静默清空窗口")
	}

	// ttl 不一致必须报错（用未损坏的合法快照）。
	if _, err := NewFile(20, good); !errors.Is(err, model.ErrBadOption) {
		t.Fatalf("ttl 不匹配应包装 model.ErrBadOption，实际 %v", err)
	}

	// 纯内存窗口没有绑定路径，Save 返回哨兵错误；SaveTo 到不可写目录报错。
	mem, _ := New(10)
	if err := mem.Save(); !errors.Is(err, ErrNoSnapshotPath) {
		t.Fatalf("纯内存窗口 Save 应返回 ErrNoSnapshotPath，实际 %v", err)
	}
	if err := mem.SaveTo(filepath.Join(t.TempDir(), "no-such-dir", "x.bin")); err == nil {
		t.Fatal("写入不存在的目录应失败")
	}
	// Close 对纯内存窗口是空操作。
	if err := mem.Close(); err != nil {
		t.Fatalf("纯内存窗口 Close 不应报错：%v", err)
	}
}

// TestSnapshotRejectsBadCount 构造 CRC 合法但条目数离谱的头部，
// 解码器必须在预分配前报错。
func TestSnapshotRejectsBadCount(t *testing.T) {
	var buf []byte
	buf = append(buf, snapshotMagic...)
	buf = binary.LittleEndian.AppendUint16(buf, snapshotVersion)
	buf = binary.LittleEndian.AppendUint64(buf, 100)        // ttl
	buf = binary.LittleEndian.AppendUint64(buf, ^uint64(0)) // count 巨大
	crc := crc32.ChecksumIEEE(buf)
	buf = binary.LittleEndian.AppendUint32(buf, crc)
	path := filepath.Join(t.TempDir(), "bad-count.bin")
	if err := os.WriteFile(path, buf, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadFile(path); err == nil {
		t.Fatal("条目数越界的快照应加载失败")
	}
}

// TestConcurrentSaveAndSeen 在并发投递期间反复快照，要求 race 干净且
// 快照文件始终能被加载（不要求与某一时刻完全一致，但文件本身必须完整）。
func TestConcurrentSaveAndSeen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "concurrent.bin")
	w, err := NewFile(10_000, path)
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 5000; i++ {
				w.Seen(fmt.Sprintf("g%d-k%d", g, i%500), i)
			}
		}(g)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 20; i++ {
			_ = w.Save()
			time.Sleep(time.Millisecond)
		}
	}()
	wg.Wait()
	if err := w.Close(); err != nil {
		t.Fatalf("最终保存失败：%v", err)
	}
	loaded, err := LoadFile(path)
	if err != nil {
		t.Fatalf("并发期间保存的快照无法加载：%v", err)
	}
	if loaded.Len() == 0 {
		t.Fatal("快照不应为空")
	}
}
