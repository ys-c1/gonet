package fragment

import (
	"bytes"
	"errors"
	"math/rand"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"gonet/internal/model"
)

// ---------------------------------------------------------------------------
// 场景构造工具（测试与 benchmark 共用）
// ---------------------------------------------------------------------------

// patternPayload 生成确定性伪随机载荷：同一 seed/size 永远得到同一内容，
// 便于逐字节比对与故障注入复现。
func patternPayload(seed int64, size int) []byte {
	b := make([]byte, size)
	var x uint32 = uint32(seed*2654435761 ^ 0x9e3779b9)
	for j := range b {
		x = x*1664525 + 1013904223
		b[j] = byte(x>>16) ^ byte(j*31) ^ byte(j>>3)
	}
	return b
}

func shufflePackets(ps []Packet, seed int64) {
	rand.New(rand.NewSource(seed)).Shuffle(len(ps), func(i, j int) { ps[i], ps[j] = ps[j], ps[i] })
}

func flipCopy(data []byte, pos int) []byte {
	out := append([]byte(nil), data...)
	if pos >= 0 && pos < len(out) {
		out[pos] ^= 0x01
	}
	return out
}

// sceneMsg 是一条测试报文：golden 载荷、按到达顺序排列（可能含故障）的分片、
// 以及期望的失败类别（空串表示应成功）。
type sceneMsg struct {
	id      uint64
	payload []byte
	packets []Packet
	want    ErrorKind
}

// happyScene100 构造题目基线场景的健康版：100 条报文、1500 MTU、
// 每条报文尺寸按确定性公式分布在 6000~14999 字节（4~10 片），
// 所有分片按固定种子乱序到达。
func happyScene100(tb testing.TB) []*sceneMsg {
	tb.Helper()
	msgs := make([]*sceneMsg, 0, 100)
	for i := 0; i < 100; i++ {
		size := 6000 + (i*137)%9000
		payload := patternPayload(int64(i+1), size)
		dfs, err := SplitPayload(payload, MTU)
		if err != nil {
			tb.Fatalf("SplitPayload: %v", err)
		}
		ps := PacketsFromDataFrags(uint64(i+1), size, dfs)
		shufflePackets(ps, int64(20261211+i))
		msgs = append(msgs, &sceneMsg{id: uint64(i + 1), payload: payload, packets: ps})
	}
	return msgs
}

// faultScene100 复刻题目给出的故障构成：100 条报文中 6 条出问题——
// 2 条载荷被翻转（无校验时会拼出错误内容）、2 条缺片、1 条同偏移内容冲突、
// 1 条伪造 Last 边界。所有报文（含故障报文）的分片都做了乱序；
// 冲突类故障通过“相同区间的两份副本相邻置于队首”保证在会话存活期内触发。
func faultScene100(tb testing.TB) []*sceneMsg {
	tb.Helper()
	faults := map[int]string{
		7:  "corrupt-middle",
		23: "corrupt-last",
		41: "drop-middle",
		58: "drop-last",
		77: "conflict-dup",
		91: "bogus-last",
	}
	wants := map[string]ErrorKind{
		"corrupt-middle": KindChecksum,
		"corrupt-last":   KindChecksum,
		"drop-middle":    KindIncomplete,
		"drop-last":      KindIncomplete,
		"conflict-dup":   KindConflict,
		"bogus-last":     KindConflict,
	}
	msgs := make([]*sceneMsg, 0, 100)
	for i := 0; i < 100; i++ {
		size := 6000 + (i*137)%9000
		payload := patternPayload(int64(i+1), size)
		dfs, err := SplitPayload(payload, MTU)
		if err != nil {
			tb.Fatalf("SplitPayload: %v", err)
		}
		ps := PacketsFromDataFrags(uint64(i+1), size, dfs)
		sm := &sceneMsg{id: uint64(i + 1), payload: payload}
		if f, ok := faults[i]; ok {
			sm.want = wants[f]
			sm.packets = buildFaultArrival(tb, ps, f, int64(20261211+i))
		} else {
			shufflePackets(ps, int64(20261211+i))
			sm.packets = ps
		}
		msgs = append(msgs, sm)
	}
	return msgs
}

func packetIndex(ps []Packet, index int) *Packet {
	for k := range ps {
		if ps[k].Index == index {
			return &ps[k]
		}
	}
	return nil
}

// buildFaultArrival 在逻辑分片集上注入故障，并返回最终到达顺序。
func buildFaultArrival(tb testing.TB, ps []Packet, fault string, seed int64) []Packet {
	tb.Helper()
	switch fault {
	case "corrupt-middle":
		p := packetIndex(ps, 2)
		if p == nil {
			tb.Fatal("缺少 Index=2 分片")
		}
		p.Data = flipCopy(p.Data, 0) // 翻转一个比特，CRC 必然不符
		shufflePackets(ps, seed)
		return ps
	case "corrupt-last":
		last := packetIndex(ps, len(ps)-1)
		if last == nil || !last.Last {
			tb.Fatal("缺少末片")
		}
		last.Data = flipCopy(last.Data, len(last.Data)-1)
		shufflePackets(ps, seed)
		return ps
	case "drop-middle":
		idx := -1
		for k := range ps {
			if ps[k].Index == 1 {
				idx = k
			}
		}
		if idx < 0 {
			tb.Fatal("缺少 Index=1 分片")
		}
		ps = append(ps[:idx], ps[idx+1:]...)
		shufflePackets(ps, seed)
		return ps
	case "drop-last":
		idx := -1
		for k := range ps {
			if ps[k].Last {
				idx = k
			}
		}
		if idx < 0 {
			tb.Fatal("缺少 Last 分片")
		}
		ps = append(ps[:idx], ps[idx+1:]...)
		shufflePackets(ps, seed)
		return ps
	case "conflict-dup":
		good := packetIndex(ps, 3)
		if good == nil {
			tb.Fatal("缺少 Index=3 分片")
		}
		bad := *good
		bad.Data = flipCopy(good.Data, 0) // 同 Off/同长度但内容不同
		// 其余分片乱序作为尾部；冲突副本与原片相邻置于队首，
		// 保证第二份到达时会话仍存活、必然触发 KindConflict。
		rest := make([]Packet, 0, len(ps)-1)
		for k := range ps {
			if ps[k].Index == 3 {
				continue
			}
			rest = append(rest, ps[k])
		}
		shufflePackets(rest, seed)
		arrival := make([]Packet, 0, len(ps)+1)
		arrival = append(arrival, *good, bad)
		arrival = append(arrival, rest...)
		return arrival
	case "bogus-last":
		p := packetIndex(ps, 2)
		if p == nil {
			tb.Fatal("缺少 Index=2 分片")
		}
		p.Last = true // 中间片谎称 Last，其末端与 TotalLen 矛盾
		shufflePackets(ps, seed)
		return ps
	default:
		tb.Fatalf("未知故障 %q", fault)
		return nil
	}
}

// feedScene 按报文分组喂入；某报文一旦返回终态错误就停止喂它的剩余分片
// （表示驱动方已放弃该报文），最后统一 Flush 收集缺片会话。
func feedScene(r *Reassembler, msgs []*sceneMsg) (delivered map[uint64][]byte, firstErr map[uint64]*ReasmError, flush []SessionError) {
	delivered = make(map[uint64][]byte)
	firstErr = make(map[uint64]*ReasmError)
	for _, m := range msgs {
		for _, p := range m.packets {
			msg, err := r.Accept(p)
			if err != nil {
				firstErr[m.id] = AsReasmError(err)
				break
			}
			if msg != nil {
				delivered[m.id] = msg.Data
			}
		}
	}
	flush = r.Flush()
	return delivered, firstErr, flush
}

func failureKinds(firstErr map[uint64]*ReasmError, flush []SessionError) map[uint64]ErrorKind {
	kinds := make(map[uint64]ErrorKind)
	for id, re := range firstErr {
		kinds[id] = re.Kind
	}
	for _, fe := range flush {
		if _, ok := kinds[fe.MsgID]; !ok {
			kinds[fe.MsgID] = AsReasmError(fe.Err).Kind
		}
	}
	return kinds
}

// ---------------------------------------------------------------------------
// 核心验收：100 报文 / 1500 MTU / 6 个故障 → 6 个明确错误、0 个错误内容
// ---------------------------------------------------------------------------

func TestFaultScene100ExplicitErrorsAndZeroWrongContent(t *testing.T) {
	r := New()
	msgs := faultScene100(t)

	delivered, firstErr, flush := feedScene(r, msgs)
	kinds := failureKinds(firstErr, flush)

	// 94 条健康报文全部交付，且逐字节等于 golden。
	if len(delivered) != 94 {
		t.Fatalf("成功交付=%d，want 94", len(delivered))
	}
	for _, m := range msgs {
		got, ok := delivered[m.id]
		if m.want == "" {
			if !ok {
				t.Fatalf("健康报文 msg=%d 未交付", m.id)
			}
			if !bytes.Equal(got, m.payload) {
				t.Fatalf("健康报文 msg=%d 重组内容与 golden 不一致（错误内容）", m.id)
			}
		}
	}

	// 6 条故障报文全部得到明确的、类别正确的错误；失败报文绝不返回内容。
	if len(kinds) != 6 {
		t.Fatalf("明确失败报文数=%d，want 6；kinds=%v flush=%d", len(kinds), kinds, len(flush))
	}
	for _, m := range msgs {
		if m.want == "" {
			if _, failed := kinds[m.id]; failed {
				t.Fatalf("健康报文 msg=%d 被误判失败：%s", m.id, kinds[m.id])
			}
			continue
		}
		got, ok := kinds[m.id]
		if !ok {
			t.Fatalf("故障报文 msg=%d 未明确报错", m.id)
		}
		if got != m.want {
			t.Fatalf("故障报文 msg=%d 错误类别=%s want %s", m.id, got, m.want)
		}
		if _, leaked := delivered[m.id]; leaked {
			t.Fatalf("故障报文 msg=%d 竟然返回了重组内容（错误内容泄漏）", m.id)
		}
	}

	st := r.Stats()
	if st.Completed != 94 || st.Failed != 6 {
		t.Fatalf("报文计数错误：%+v", st)
	}
	if st.FailChecksum != 2 || st.FailIncomplete != 2 || st.FailConflict != 2 {
		t.Fatalf("失败分类计数错误：checksum=%d incomplete=%d conflict=%d（want 2/2/2）",
			st.FailChecksum, st.FailIncomplete, st.FailConflict)
	}
	if st.ActiveSessions != 0 || st.BytesHeld != 0 {
		t.Fatalf("收尾后仍有会话/内存残留：sessions=%d held=%d", st.ActiveSessions, st.BytesHeld)
	}
	// 分片维度计数恒等式。
	if st.FragmentsIn != st.FragmentsMerged+st.FragmentsDuplicate+st.FragmentsRejected {
		t.Fatalf("分片计数恒等式失败：in=%d merged=%d dup=%d rej=%d",
			st.FragmentsIn, st.FragmentsMerged, st.FragmentsDuplicate, st.FragmentsRejected)
	}
}

// ---------------------------------------------------------------------------
// 乱序一致性：同一报文无论顺序如何排列，结果逐字节相同；
// 无状态 Assemble 与有状态 Reassembler 两条路径一致。
// ---------------------------------------------------------------------------

func TestOutOfOrderResultConsistent(t *testing.T) {
	r := New()
	const n = 60
	for i := 0; i < n; i++ {
		size := 1 + rand.New(rand.NewSource(int64(i+1))).Intn(14000)
		payload := patternPayload(int64(1000+i), size)
		dfs, err := SplitPayload(payload, MTU)
		if err != nil {
			t.Fatal(err)
		}

		// 路径 1：逻辑顺序的无状态重组。
		want, err := Assemble(dfs)
		if err != nil {
			t.Fatalf("msg %d 顺序 Assemble 失败：%v", i, err)
		}
		if !bytes.Equal(want, payload) {
			t.Fatalf("msg %d Assemble 内容不符", i)
		}

		// 路径 2：打乱后的无状态重组，必须与顺序结果一致。
		shuffled := append([]DataFrag(nil), dfs...)
		rand.New(rand.NewSource(int64(9000+i))).Shuffle(len(shuffled),
			func(a, b int) { shuffled[a], shuffled[b] = shuffled[b], shuffled[a] })
		gotOOO, err := Assemble(shuffled)
		if err != nil {
			t.Fatalf("msg %d 乱序 Assemble 失败：%v", i, err)
		}
		if !bytes.Equal(gotOOO, want) || !bytes.Equal(gotOOO, payload) {
			t.Fatalf("msg %d 乱序结果与顺序不一致", i)
		}

		// 路径 3：有状态 Reassembler 乱序喂入。
		ps := PacketsFromDataFrags(uint64(i+1), size, dfs)
		shufflePackets(ps, int64(5000+i))
		var msg *Message
		for _, p := range ps {
			m, err := r.Accept(p)
			if err != nil {
				t.Fatalf("msg %d Reassembler 乱序失败：%v", i, err)
			}
			if m != nil {
				msg = m
			}
		}
		if msg == nil || !bytes.Equal(msg.Data, payload) {
			t.Fatalf("msg %d Reassembler 乱序内容错误", i)
		}
	}
	st := r.Stats()
	if st.Completed != n || st.Failed != 0 || st.ActiveSessions != 0 {
		t.Fatalf("乱序场景计数错误：%+v", st)
	}
}

// TestInterleavedMessages 把多条报文的分片按轮询交叉喂入同一个 Reassembler，
// 验证 MsgID 会话隔离：交叉到达不串内容。
func TestInterleavedMessages(t *testing.T) {
	const n = 24
	type stream struct {
		id      uint64
		payload []byte
		packets []Packet
	}
	streams := make([]stream, n)
	maxFrags := 0
	for i := range streams {
		size := 1500 + (i*997)%12000
		payload := patternPayload(int64(700+i), size)
		dfs, _ := SplitPayload(payload, MTU)
		ps := PacketsFromDataFrags(uint64(100+i), size, dfs)
		shufflePackets(ps, int64(31337+i))
		streams[i] = stream{id: uint64(100 + i), payload: payload, packets: ps}
		if len(ps) > maxFrags {
			maxFrags = len(ps)
		}
	}
	r := New()
	got := make(map[uint64][]byte)
	// 轮询交叉：第 round 轮喂每条报文的第 round 个分片（若存在）。
	for round := 0; round < maxFrags; round++ {
		for i := range streams {
			if round >= len(streams[i].packets) {
				continue
			}
			m, err := r.Accept(streams[i].packets[round])
			if err != nil {
				t.Fatalf("交叉喂入 msg=%d round=%d: %v", streams[i].id, round, err)
			}
			if m != nil {
				got[m.ID] = m.Data
			}
		}
	}
	for _, s := range streams {
		g, ok := got[s.id]
		if !ok || !bytes.Equal(g, s.payload) {
			t.Fatalf("交叉重组 msg=%d 内容错误 ok=%v", s.id, ok)
		}
	}
	if st := r.Stats(); st.Completed != int64(n) || st.Failed != 0 {
		t.Fatalf("交叉场景计数错误：%+v", st)
	}
}

// ---------------------------------------------------------------------------
// 各类失败必须是明确的 *ReasmError，且能 errors.Is 到哨兵/model 错误
// ---------------------------------------------------------------------------

func TestFailureKindsExplicitAndClassifiable(t *testing.T) {
	t.Run("empty packet", func(t *testing.T) {
		r := New()
		_, err := r.Accept(Packet{MsgID: 1, Off: 0, Data: nil, Sum: 1})
		re := AsReasmError(err)
		if re == nil || re.Kind != KindBadPacket || !errors.Is(err, ErrBadFragment) {
			t.Fatalf("应明确报 bad_packet：%v", err)
		}
	})
	t.Run("oversized packet", func(t *testing.T) {
		r := New()
		_, err := r.Accept(Packet{MsgID: 1, Off: 0, Data: make([]byte, MTU+1), Sum: 1})
		re := AsReasmError(err)
		if re == nil || re.Kind != KindPacketTooLarge || !errors.Is(err, ErrPacketTooLarge) {
			t.Fatalf("应报 packet_too_large：%v", err)
		}
	})
	t.Run("declared count over boundary", func(t *testing.T) {
		cfg := DefaultConfig()
		cfg.MaxFragments = 4
		r := NewWithConfig(cfg)
		_, err := r.Accept(Packet{MsgID: 1, Off: 0, Index: 0, Count: 5, Data: make([]byte, 1500), Sum: 1})
		re := AsReasmError(err)
		if re == nil || re.Kind != KindTooManyFragments {
			t.Fatalf("应报 too_many_fragments：%v", err)
		}
	})
	t.Run("gap flushed as incomplete", func(t *testing.T) {
		r := New()
		// 两片：[0,100) 与 [2000,2001)，中间存在约 1900 字节缺口。
		if _, err := r.Accept(Packet{MsgID: 9, Off: 0, Data: bytes.Repeat([]byte("a"), 100), Sum: 1}); err != nil {
			t.Fatal(err)
		}
		if _, err := r.Accept(Packet{MsgID: 9, Off: 2000, Last: true, Data: []byte("b"), Sum: 1, TotalLen: 2001}); err != nil {
			t.Fatal(err)
		}
		errs := r.Flush()
		if len(errs) != 1 {
			t.Fatalf("应收尾出 1 个不完整会话：%v", errs)
		}
		re := AsReasmError(errs[0].Err)
		if re.Kind != KindIncomplete || !errors.Is(errs[0].Err, ErrIncomplete) {
			t.Fatalf("应报 incomplete：%v", errs[0].Err)
		}
		if st := r.Stats(); st.BytesHeld != 0 || st.ActiveSessions != 0 {
			t.Fatalf("Flush 后记账未清零：%+v", st)
		}
	})
	t.Run("checksum mismatch", func(t *testing.T) {
		r := New()
		payload := patternPayload(5, 5000)
		dfs, _ := SplitPayload(payload, MTU)
		ps := PacketsFromDataFrags(1, len(payload), dfs)
		ps[0].Data = flipCopy(ps[0].Data, 0) // 损坏
		var retErr error
		for _, p := range ps {
			if _, err := r.Accept(p); err != nil {
				retErr = err
				break
			}
		}
		re := AsReasmError(retErr)
		if re == nil || re.Kind != KindChecksum || !errors.Is(retErr, ErrChecksum) {
			t.Fatalf("应报 checksum_mismatch：%v", retErr)
		}
		if st := r.Stats(); st.FailChecksum != 1 || st.Completed != 0 {
			t.Fatalf("校验失败计数错误：%+v", st)
		}
	})
	t.Run("conflicting overlap maps to model.ErrConflict", func(t *testing.T) {
		r := New()
		p1 := Packet{MsgID: 2, Off: 0, Data: bytes.Repeat([]byte("A"), 10), Sum: 1}
		if _, err := r.Accept(p1); err != nil {
			t.Fatal(err)
		}
		p2 := Packet{MsgID: 2, Off: 0, Data: bytes.Repeat([]byte("B"), 10), Sum: 1}
		_, err := r.Accept(p2)
		re := AsReasmError(err)
		if re == nil || re.Kind != KindConflict || !errors.Is(err, model.ErrConflict) {
			t.Fatalf("应报 conflict 且 Is model.ErrConflict：%v", err)
		}
	})
	t.Run("session limit", func(t *testing.T) {
		cfg := DefaultConfig()
		cfg.MaxSessions = 1
		r := NewWithConfig(cfg)
		if _, err := r.Accept(Packet{MsgID: 1, Off: 0, Data: []byte("a"), Sum: 1}); err != nil {
			t.Fatal(err)
		}
		_, err := r.Accept(Packet{MsgID: 2, Off: 0, Data: []byte("b"), Sum: 1})
		re := AsReasmError(err)
		if re == nil || re.Kind != KindSessionLimit || !errors.Is(err, model.ErrFull) {
			t.Fatalf("应报 session_limit 且 Is model.ErrFull：%v", err)
		}
	})
	t.Run("closed", func(t *testing.T) {
		r := New()
		if err := r.Close(); err != nil {
			t.Fatal(err)
		}
		_, err := r.Accept(Packet{MsgID: 1, Off: 0, Data: []byte("a"), Sum: 1})
		re := AsReasmError(err)
		if re == nil || re.Kind != KindClosed || !errors.Is(err, model.ErrClosed) {
			t.Fatalf("关闭后应报 closed：%v", err)
		}
	})
}

// ---------------------------------------------------------------------------
// 分片数最大边界：恰好 MaxFragments 成功；第 MaxFragments+1 个不同分片明确报错
// ---------------------------------------------------------------------------

func TestMaxFragmentsBoundary(t *testing.T) {
	const F = DefaultMaxFragments
	payload := patternPayload(42, F*MTU) // 恰好 128*1500
	dfs, err := SplitPayload(payload, MTU)
	if err != nil {
		t.Fatal(err)
	}
	if len(dfs) != F {
		t.Fatalf("分片数=%d want %d", len(dfs), F)
	}

	r := New()
	ps := PacketsFromDataFrags(1, len(payload), dfs)
	shufflePackets(ps, 4242)
	var msg *Message
	for _, p := range ps {
		m, err := r.Accept(p)
		if err != nil {
			t.Fatalf("恰好 %d 片应在边界内成功：%v", F, err)
		}
		if m != nil {
			msg = m
		}
	}
	if msg == nil || msg.Fragments != F || len(msg.Data) != F*MTU || !bytes.Equal(msg.Data, payload) {
		t.Fatal("最大分片边界报文重组内容错误")
	}
	st := r.Stats()
	if st.Completed != 1 || st.PeakBytes != int64(F*MTU) || st.BytesHeld != 0 {
		t.Fatalf("边界场景计数/内存错误：%+v", st)
	}

	// 自定义小边界，直接喂无 Count 提示的分片，验证运行时“不同分片数”硬边界。
	cfg := Config{
		MTU: 1500, MaxFragments: 4, MaxMessageSize: 10000, MaxSessions: 16,
		MaxMemoryBytes: 1 << 20, RequireChecksum: true,
	}
	r2 := NewWithConfig(cfg)
	big := patternPayload(7, 5*1500) // 5 片
	dfs2, _ := SplitPayload(big, 1500)
	ps2 := PacketsFromDataFrags(2, len(big), dfs2)
	for i := range ps2 {
		ps2[i].Count = 0 // 去掉声明提示，走会话内计数路径
	}
	var boundaryErr error
	for _, p := range ps2 {
		if _, err := r2.Accept(p); err != nil {
			boundaryErr = err
			break
		}
	}
	re := AsReasmError(boundaryErr)
	if re == nil || re.Kind != KindTooManyFragments {
		t.Fatalf("第 5 片应触发 too_many_fragments：%v", boundaryErr)
	}
}

// TestMaxBoundaryLongRun 让“恰好最大分片数”的报文循环数百轮，
// 每轮乱序、逐字节校验，并检查会话/内存每轮归零、尾窗相对首窗无退化。
func TestMaxBoundaryLongRun(t *testing.T) {
	r := New() // 默认 MaxFragments=128
	const cycles = 300
	var firstWin, lastWin []time.Duration
	for c := 0; c < cycles; c++ {
		payload := patternPayload(int64(c+1), DefaultMaxFragments*MTU)
		dfs, _ := SplitPayload(payload, MTU)
		ps := PacketsFromDataFrags(uint64(c+1), len(payload), dfs)
		shufflePackets(ps, int64(c+1))

		start := time.Now()
		var msg *Message
		for _, p := range ps {
			m, err := r.Accept(p)
			if err != nil {
				t.Fatalf("cycle %d 边界重组失败：%v", c, err)
			}
			if m != nil {
				msg = m
			}
		}
		d := time.Since(start)
		if c < 50 {
			firstWin = append(firstWin, d)
		}
		if c >= cycles-50 {
			lastWin = append(lastWin, d)
		}
		if msg == nil || !bytes.Equal(msg.Data, payload) {
			t.Fatalf("cycle %d 内容错误", c)
		}
		if st := r.Stats(); st.ActiveSessions != 0 || st.BytesHeld != 0 || st.ActiveSpans != 0 {
			t.Fatalf("cycle %d 后状态残留：%+v", c, st)
		}
	}
	st := r.Stats()
	if st.Completed != cycles || st.Failed != 0 || st.PeakBytes != int64(DefaultMaxMessageSize) {
		t.Fatalf("长稳循环计数错误：%+v", st)
	}
	firstMed := medianDuration(firstWin)
	lastMed := medianDuration(lastWin)
	// 宽松退化门槛：尾窗中位数不得超过首窗 4 倍再加 1ms（测试机可能与其他任务争用）。
	if lastMed > 4*firstMed+time.Millisecond {
		t.Fatalf("最大分片边界长期运行疑似退化：首窗中位=%v 尾窗中位=%v", firstMed, lastMed)
	}
	t.Logf("最大分片边界 %d 轮：首窗中位=%v 尾窗中位=%v", cycles, firstMed, lastMed)
}

// TestMaxBoundaryTTLEvictionSoak 在最大分片数边界上制造大量不完整会话，
// 靠 TTL 惰性清扫长期循环，验证 map/记账不增长、超时计数精确。
func TestMaxBoundaryTTLEvictionSoak(t *testing.T) {
	cfg := DefaultConfig()
	cfg.TTL = time.Second
	r := NewWithConfig(cfg)
	const cycles = 1000
	for c := 0; c < cycles; c++ {
		payload := patternPayload(int64(c+999), DefaultMaxFragments*MTU)
		dfs, _ := SplitPayload(payload, MTU)
		ps := PacketsFromDataFrags(uint64(c+1), len(payload), dfs)
		ps = ps[:len(ps)-1] // 故意缺最后一片：最大边界上的不完整会话
		for _, p := range ps {
			if _, err := r.Accept(p); err != nil {
				t.Fatalf("cycle %d 喂片失败：%v", c, err)
			}
		}
		if st := r.Stats(); st.ActiveSessions != 1 {
			t.Fatalf("cycle %d 应有 1 个活跃会话，got %d", c, st.ActiveSessions)
		}
		ex := r.Expire(time.Now().Add(2 * time.Second))
		if len(ex) != 1 {
			t.Fatalf("cycle %d 应过期 1 个会话，got %d", c, len(ex))
		}
		if re := AsReasmError(ex[0].Err); re == nil || re.Kind != KindTimeout {
			t.Fatalf("cycle %d 过期类别错误：%v", c, ex[0].Err)
		}
		if st := r.Stats(); st.ActiveSessions != 0 || st.BytesHeld != 0 {
			t.Fatalf("cycle %d 过期后残留：%+v", c, st)
		}
	}
	st := r.Stats()
	if st.FailTimeout != cycles || st.Failed != cycles || len(r.sess) != 0 {
		t.Fatalf("TTL 长稳计数错误：%+v map=%d", st, len(r.sess))
	}
}

// ---------------------------------------------------------------------------
// 内存硬上限：记账字节永不超过 MaxMemoryBytes，越界给明确错误
// ---------------------------------------------------------------------------

func TestMemoryBudgetHardCap(t *testing.T) {
	cfg := DefaultConfig()
	cfg.MaxMemoryBytes = 4 << 20
	cfg.MaxMessageSize = 1 << 20
	r := NewWithConfig(cfg)
	const MiB = 1 << 20
	mk := func(id uint64) Packet {
		return Packet{MsgID: id, TotalLen: MiB, Off: 0, Data: make([]byte, 1500), Sum: 0x12345678}
	}
	for i := 0; i < 4; i++ {
		if _, err := r.Accept(mk(uint64(i + 1))); err != nil {
			t.Fatalf("第 %d 个 1MiB 会话应在预算内：%v", i+1, err)
		}
	}
	if st := r.Stats(); st.BytesHeld != 4*MiB || st.PeakBytes != 4*MiB {
		t.Fatalf("记账内存错误：%+v", st)
	}
	_, err := r.Accept(mk(5))
	re := AsReasmError(err)
	if re == nil || re.Kind != KindMemoryLimit || !errors.Is(err, ErrMemoryLimit) {
		t.Fatalf("第 5 个会话应触发 memory_limit：%v", err)
	}
	if st := r.Stats(); st.BytesHeld != 4*MiB {
		t.Fatalf("被拒会话不得计入内存：held=%d", st.BytesHeld)
	}
	if errs := r.Flush(); len(errs) != 4 {
		t.Fatalf("应收尾 4 个会话，got %d", len(errs))
	}
	if st := r.Stats(); st.BytesHeld != 0 || st.ActiveSessions != 0 {
		t.Fatalf("Flush 后内存未清零：%+v", st)
	}
}

// ---------------------------------------------------------------------------
// 并发重组：16 worker × 100 条报文共享一个 Reassembler，计数与内容全对
// ---------------------------------------------------------------------------

func TestConcurrentReassemblyCounts(t *testing.T) {
	r := New()
	const workers = 16
	const perWorker = 100
	const total = workers * perWorker

	var wg sync.WaitGroup
	var callerOK, callerBad atomic.Int64
	var stopReader atomic.Bool
	readerDone := make(chan struct{})
	go func() {
		defer close(readerDone)
		for !stopReader.Load() {
			_ = r.Stats() // 并发快照读取，配合 -race 验证锁
		}
	}()

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(777 + w)))
			for j := 0; j < perWorker; j++ {
				id := uint64(w*100000 + j + 1)
				size := 1 + rng.Intn(12000)
				payload := patternPayload(int64(id), size)
				dfs, err := SplitPayload(payload, MTU)
				if err != nil {
					callerBad.Add(1)
					continue
				}
				ps := PacketsFromDataFrags(id, size, dfs)
				rng.Shuffle(len(ps), func(a, b int) { ps[a], ps[b] = ps[b], ps[a] })
				var msg *Message
				for _, p := range ps {
					m, err := r.Accept(p)
					if err != nil {
						callerBad.Add(1)
						break
					}
					if m != nil {
						msg = m
					}
				}
				if msg == nil || !bytes.Equal(msg.Data, payload) {
					callerBad.Add(1)
					continue
				}
				callerOK.Add(1)
			}
		}(w)
	}
	wg.Wait()
	stopReader.Store(true)
	<-readerDone

	if callerOK.Load() != total || callerBad.Load() != 0 {
		t.Fatalf("调用方观测：ok=%d bad=%d want ok=%d bad=0", callerOK.Load(), callerBad.Load(), total)
	}
	st := r.Stats()
	if st.Completed != total || st.Failed != 0 || st.ActiveSessions != 0 || st.BytesHeld != 0 {
		t.Fatalf("并发重组计数错误：%+v", st)
	}
	if st.FragmentsIn != st.FragmentsMerged+st.FragmentsDuplicate+st.FragmentsRejected {
		t.Fatalf("并发下分片恒等式失败：%+v", st)
	}
	if st.FragmentsRejected != 0 {
		t.Fatalf("健康并发场景不应有拒绝分片：%d", st.FragmentsRejected)
	}
}

// TestConcurrentSameMessageFragments 让 16 个 goroutine 并发喂同一条报文的
// 不同分片（调度顺序即随机乱序），验证同 MsgID 竞争下只完成一次、内容正确、计数精确。
func TestConcurrentSameMessageFragments(t *testing.T) {
	const F = 64
	payload := patternPayload(20261211, F*MTU)
	dfs, err := SplitPayload(payload, MTU)
	if err != nil {
		t.Fatal(err)
	}
	ps := PacketsFromDataFrags(1, len(payload), dfs)
	r := New()

	var wg sync.WaitGroup
	var completed atomic.Pointer[Message]
	var errCount atomic.Int64
	const workers = 16
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := w; i < F; i += workers {
				m, err := r.Accept(ps[i])
				if err != nil {
					errCount.Add(1)
					t.Errorf("分片 %d 并发重组报错：%v", i, err)
					return
				}
				if m != nil {
					completed.Store(m)
				}
			}
		}(w)
	}
	wg.Wait()

	if errCount.Load() != 0 {
		t.Fatalf("同报文并发喂片出现 %d 个错误", errCount.Load())
	}
	msg := completed.Load()
	if msg == nil || !bytes.Equal(msg.Data, payload) {
		t.Fatal("同报文并发重组内容错误或未完成")
	}
	st := r.Stats()
	if st.Completed != 1 || st.Failed != 0 || st.ActiveSessions != 0 || st.BytesHeld != 0 {
		t.Fatalf("同报文并发计数错误：%+v", st)
	}
	if st.FragmentsMerged != F || st.FragmentsIn != F {
		t.Fatalf("分片计数错误：in=%d merged=%d want %d", st.FragmentsIn, st.FragmentsMerged, F)
	}
}

// TestConcurrentFaultCounts 并发混入四类结局（成功/损坏/缺片/冲突），
// 核对报文级失败分类计数与调用方观测、Flush 结果完全一致。
func TestConcurrentFaultCounts(t *testing.T) {
	r := New()
	const workers = 8
	const perWorker = 60

	var wg sync.WaitGroup
	var obsOK, obsChecksum, obsIncomplete, obsConflict atomic.Int64

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for j := 0; j < perWorker; j++ {
				id := uint64(w*10000 + j + 1)
				category := (w + j) % 4 // 每类恰好 workers*perWorker/4 = 120 条
				size := 3000 + ((w*perWorker+j)*37)%9000
				payload := patternPayload(int64(id), size)
				dfs, _ := SplitPayload(payload, MTU)
				ps := PacketsFromDataFrags(id, size, dfs)

				switch category {
				case 0: // 损坏一个字节 → checksum
					ps[0].Data = flipCopy(ps[0].Data, 0)
				case 1: // 缺 Index=1 片 → Flush 时 incomplete
					idx := -1
					for k := range ps {
						if ps[k].Index == 1 {
							idx = k
						}
					}
					ps = append(ps[:idx], ps[idx+1:]...)
				case 2: // 同偏移冲突重传：冲突副本与原片相邻置首，保证 KindConflict
					good := ps[1]
					bad := good
					bad.Data = flipCopy(good.Data, 0)
					rest := make([]Packet, 0, len(ps)-1)
					for k := range ps {
						if k != 1 {
							rest = append(rest, ps[k])
						}
					}
					shufflePackets(rest, int64(800000+w*100+j))
					arrival := make([]Packet, 0, len(ps)+1)
					arrival = append(arrival, good, bad)
					arrival = append(arrival, rest...)
					ps = arrival
				}
				if category != 2 {
					shufflePackets(ps, int64(800000+w*100+j))
				}

				var msg *Message
				var inlineErr *ReasmError
				for _, p := range ps {
					m, err := r.Accept(p)
					if err != nil {
						inlineErr = AsReasmError(err)
						break
					}
					if m != nil {
						msg = m
					}
				}
				switch category {
				case 0:
					if inlineErr == nil || inlineErr.Kind != KindChecksum {
						t.Errorf("msg=%d 期望 checksum 错误，got %v", id, inlineErr)
					}
					obsChecksum.Add(1)
				case 1:
					if inlineErr != nil {
						t.Errorf("缺片报文不应在 Accept 阶段报错：%v", inlineErr)
					}
				case 2:
					if inlineErr == nil || inlineErr.Kind != KindConflict {
						t.Errorf("msg=%d 期望 conflict 错误，got %v", id, inlineErr)
					}
					obsConflict.Add(1)
				default:
					if msg == nil || !bytes.Equal(msg.Data, payload) {
						t.Errorf("健康并发报文 msg=%d 内容错误", id)
					}
					obsOK.Add(1)
				}
			}
		}(w)
	}
	wg.Wait()

	flush := r.Flush()
	for _, fe := range flush {
		if AsReasmError(fe.Err).Kind == KindIncomplete {
			obsIncomplete.Add(1)
		}
	}

	const perCategory = workers * perWorker / 4
	st := r.Stats()
	if obsOK.Load() != perCategory || obsChecksum.Load() != perCategory ||
		obsConflict.Load() != perCategory || obsIncomplete.Load() != perCategory {
		t.Fatalf("调用方分类观测错误：ok=%d cs=%d incomp=%d conf=%d want 各 %d",
			obsOK.Load(), obsChecksum.Load(), obsIncomplete.Load(), obsConflict.Load(), perCategory)
	}
	if st.Completed != perCategory {
		t.Fatalf("Completed=%d want %d", st.Completed, perCategory)
	}
	if st.FailChecksum != perCategory || st.FailConflict != perCategory || st.FailIncomplete != perCategory {
		t.Fatalf("Stats 失败分类错误：%+v", st)
	}
	if st.Failed != 3*perCategory || st.ActiveSessions != 0 || st.BytesHeld != 0 {
		t.Fatalf("并发混合故障总计数错误：%+v", st)
	}
	if st.FragmentsIn != st.FragmentsMerged+st.FragmentsDuplicate+st.FragmentsRejected {
		t.Fatalf("恒等式失败：%+v", st)
	}
}

// TestDuplicateRetransmits 验证窗口内完全相同的重传片幂等计数、不影响结果。
func TestDuplicateRetransmits(t *testing.T) {
	r := New()
	const n = 40
	var dupCalls int64
	for i := 0; i < n; i++ {
		size := 1500 + (i*211)%10000
		payload := patternPayload(int64(500+i), size)
		dfs, _ := SplitPayload(payload, MTU)
		ps := PacketsFromDataFrags(uint64(i+1), size, dfs)
		shufflePackets(ps, int64(6000+i))

		var msg *Message
		for k, p := range ps {
			m, err := r.Accept(p)
			if err != nil {
				t.Fatalf("msg %d 首喂失败：%v", i, err)
			}
			if m != nil {
				msg = m
			}
			// 除最后一个到达片（它触发完成）外，立即重传一次完全相同的分片。
			if k < len(ps)-1 && (i+k)%2 == 0 {
				if _, err := r.Accept(p); err != nil {
					t.Fatalf("msg %d 重传失败：%v", i, err)
				}
				dupCalls++
			}
		}
		if msg == nil || !bytes.Equal(msg.Data, payload) {
			t.Fatalf("带重传的 msg %d 内容错误", i)
		}
	}
	st := r.Stats()
	if st.Completed != n || st.Failed != 0 {
		t.Fatalf("重传场景计数错误：%+v", st)
	}
	if st.FragmentsDuplicate != dupCalls {
		t.Fatalf("Duplicates=%d 调用方观测=%d", st.FragmentsDuplicate, dupCalls)
	}
	if st.FragmentsIn != st.FragmentsMerged+st.FragmentsDuplicate+st.FragmentsRejected {
		t.Fatalf("恒等式失败：%+v", st)
	}
}

// ---------------------------------------------------------------------------
// 2ms SLO 回归：100 报文健康场景的最优批耗时（严格 p95 门槛在 cmd/fragverify）
// ---------------------------------------------------------------------------

func TestBatchLatencyBestUnder2MS(t *testing.T) {
	msgs := happyScene100(t)
	runBatch := func() time.Duration {
		r := New()
		start := time.Now()
		for _, m := range msgs {
			for _, p := range m.packets {
				if _, err := r.Accept(p); err != nil {
					t.Fatalf("计时批出现错误：%v", err)
				}
			}
		}
		return time.Since(start)
	}
	for w := 0; w < 5; w++ {
		runBatch()
	}
	samples := make([]time.Duration, 0, 31)
	for i := 0; i < 31; i++ {
		samples = append(samples, runBatch())
	}
	sort.Slice(samples, func(i, j int) bool { return samples[i] < samples[j] })
	best, med, p95 := samples[0], samples[len(samples)/2], samples[uint(float64(len(samples))*0.95)]
	t.Logf("100 报文重组批耗时 best=%v median=%v p95=%v max=%v（SLO 2ms）",
		best, med, p95, samples[len(samples)-1])
	// 单测里用最优值做防退化回归（严格统计门槛由验收程序在无 race 下判定）。
	if best > 2*time.Millisecond {
		t.Fatalf("最优批耗时 %v 超过 2ms SLO", best)
	}
}

func medianDuration(ds []time.Duration) time.Duration {
	if len(ds) == 0 {
		return 0
	}
	cp := append([]time.Duration(nil), ds...)
	sort.Slice(cp, func(i, j int) bool { return cp[i] < cp[j] })
	return cp[len(cp)/2]
}
