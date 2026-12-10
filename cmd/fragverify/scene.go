// Command fragverify 是 internal/fragment 的验收程序。
//
// 它把题目陈述的场景固化为可重复的量化证据：
//   - 1500 MTU 下 100 条报文，其中注入 6 个故障（2 个内容翻转、2 个缺片、
//     1 个同偏移冲突、1 个伪造 Last），所有分片乱序到达；
//   - 94 条健康报文必须逐字节还原，6 条故障必须返回类别正确的明确错误，
//     错误内容为 0；
//   - 100 报文整批重组耗时的 p95 不得超过 2ms；
//   - 16 worker 并发重组计数恒等；最大分片数边界（128 片）顺序/并发长稳不退化；
//   - TTL 清扫边界会话千轮不泄漏；内存硬预算 32MiB 被强制执行。
//
// 任一硬性门槛不满足则以非零状态退出，并把全部指标写入 -report 指定的 JSON。
package main

import (
	"bytes"
	"math/rand"
	"sort"
	"time"

	"gonet/internal/fragment"
)

// sceneMessages 是题目场景中的报文总数。
const sceneMessages = 100

// vSceneMsg 是验收场景中的一条报文。
type vSceneMsg struct {
	id       uint64
	payload  []byte
	ordered  []fragment.Packet  // 故障注入后的逻辑（顺序）分片，用于朴素对照
	arrival  []fragment.Packet  // 实际喂给 Reassembler 的到达顺序
	want     fragment.ErrorKind // 期望的终态类别；"" 表示应成功
	wantName string
}

func vPatternPayload(seed int64, size int) []byte {
	b := make([]byte, size)
	var x uint32 = uint32(seed*2654435761 ^ 0x9e3779b9)
	for j := range b {
		x = x*1664525 + 1013904223
		b[j] = byte(x>>16) ^ byte(j*31) ^ byte(j>>3)
	}
	return b
}

func vShuffle(ps []fragment.Packet, seed int64) {
	rand.New(rand.NewSource(seed)).Shuffle(len(ps), func(i, j int) { ps[i], ps[j] = ps[j], ps[i] })
}

func vFlip(data []byte, pos int) []byte {
	out := append([]byte(nil), data...)
	if pos >= 0 && pos < len(out) {
		out[pos] ^= 0x01
	}
	return out
}

func vPacketIndex(ps []fragment.Packet, index int) *fragment.Packet {
	for k := range ps {
		if ps[k].Index == index {
			return &ps[k]
		}
	}
	return nil
}

// buildHappyScene 构造 100 条全部健康、尺寸分布与故障场景一致的乱序报文。
func buildHappyScene() []*vSceneMsg {
	msgs := make([]*vSceneMsg, 0, sceneMessages)
	for i := 0; i < sceneMessages; i++ {
		size := 6000 + (i*137)%9000
		payload := vPatternPayload(int64(i+1), size)
		dfs, err := fragment.SplitPayload(payload, fragment.MTU)
		if err != nil {
			panic(err)
		}
		ps := fragment.PacketsFromDataFrags(uint64(i+1), size, dfs)
		ordered := append([]fragment.Packet(nil), ps...)
		vShuffle(ps, int64(20261211+i))
		msgs = append(msgs, &vSceneMsg{
			id:      uint64(i + 1),
			payload: payload,
			ordered: ordered,
			arrival: ps,
		})
	}
	return msgs
}

// buildFaultScene 构造题目基线的故障构成（6/100 异常）。
func buildFaultScene() []*vSceneMsg {
	faults := map[int]string{
		7:  "corrupt-middle",
		23: "corrupt-last",
		41: "drop-middle",
		58: "drop-last",
		77: "conflict-dup",
		91: "bogus-last",
	}
	wants := map[string]fragment.ErrorKind{
		"corrupt-middle": fragment.KindChecksum,
		"corrupt-last":   fragment.KindChecksum,
		"drop-middle":    fragment.KindIncomplete,
		"drop-last":      fragment.KindIncomplete,
		"conflict-dup":   fragment.KindConflict,
		"bogus-last":     fragment.KindConflict,
	}
	msgs := make([]*vSceneMsg, 0, sceneMessages)
	for i := 0; i < sceneMessages; i++ {
		size := 6000 + (i*137)%9000
		payload := vPatternPayload(int64(i+1), size)
		dfs, err := fragment.SplitPayload(payload, fragment.MTU)
		if err != nil {
			panic(err)
		}
		ps := fragment.PacketsFromDataFrags(uint64(i+1), size, dfs)
		sm := &vSceneMsg{id: uint64(i + 1), payload: payload}
		if f, ok := faults[i]; ok {
			sm.want = wants[f]
			sm.wantName = f
			sm.ordered = buildFaultOrdered(ps, f)
			sm.arrival = buildFaultArrival(ps, f, int64(20261211+i))
		} else {
			sm.ordered = append([]fragment.Packet(nil), ps...)
			vShuffle(ps, int64(20261211+i))
			sm.arrival = ps
		}
		msgs = append(msgs, sm)
	}
	return msgs
}

// buildFaultOrdered 返回故障注入后的逻辑顺序分片（供朴素无校验对照）。
func buildFaultOrdered(ps []fragment.Packet, fault string) []fragment.Packet {
	out := append([]fragment.Packet(nil), ps...)
	switch fault {
	case "corrupt-middle":
		p := vPacketIndex(out, 2)
		p.Data = vFlip(p.Data, 0)
	case "corrupt-last":
		p := vPacketIndex(out, len(out)-1)
		p.Data = vFlip(p.Data, len(p.Data)-1)
	case "drop-middle":
		idx := -1
		for k := range out {
			if out[k].Index == 1 {
				idx = k
			}
		}
		out = append(out[:idx], out[idx+1:]...)
	case "drop-last":
		idx := -1
		for k := range out {
			if out[k].Last {
				idx = k
			}
		}
		out = append(out[:idx], out[idx+1:]...)
	case "conflict-dup":
		good := vPacketIndex(out, 3)
		bad := *good
		bad.Data = vFlip(good.Data, 0)
		out = append(out, bad)
	case "bogus-last":
		vPacketIndex(out, 2).Last = true
	}
	return out
}

// buildFaultArrival 返回最终到达顺序；冲突副本与原片相邻置首以确定性触发冲突。
func buildFaultArrival(ps []fragment.Packet, fault string, seed int64) []fragment.Packet {
	switch fault {
	case "corrupt-middle":
		p := vPacketIndex(ps, 2)
		p.Data = vFlip(p.Data, 0)
		vShuffle(ps, seed)
		return ps
	case "corrupt-last":
		p := vPacketIndex(ps, len(ps)-1)
		p.Data = vFlip(p.Data, len(p.Data)-1)
		vShuffle(ps, seed)
		return ps
	case "drop-middle":
		idx := -1
		for k := range ps {
			if ps[k].Index == 1 {
				idx = k
			}
		}
		ps = append(ps[:idx], ps[idx+1:]...)
		vShuffle(ps, seed)
		return ps
	case "drop-last":
		idx := -1
		for k := range ps {
			if ps[k].Last {
				idx = k
			}
		}
		ps = append(ps[:idx], ps[idx+1:]...)
		vShuffle(ps, seed)
		return ps
	case "conflict-dup":
		good := vPacketIndex(ps, 3)
		bad := *good
		bad.Data = vFlip(good.Data, 0)
		rest := make([]fragment.Packet, 0, len(ps)-1)
		for k := range ps {
			if ps[k].Index == 3 {
				continue
			}
			rest = append(rest, ps[k])
		}
		vShuffle(rest, seed)
		arrival := make([]fragment.Packet, 0, len(ps)+1)
		arrival = append(arrival, *good, bad)
		arrival = append(arrival, rest...)
		return arrival
	case "bogus-last":
		vPacketIndex(ps, 2).Last = true
		vShuffle(ps, seed)
		return ps
	default:
		panic("unknown fault " + fault)
	}
}

// feedScene 喂入整个场景；keep=true 时保留交付内容用于逐字节核对。
// 某报文返回终态错误后停止喂它的剩余分片；最后 Flush 收集缺片会话。
func feedScene(r *fragment.Reassembler, msgs []*vSceneMsg, keep bool) (
	delivered map[uint64][]byte, errs map[uint64]*fragment.ReasmError, flush []fragment.SessionError) {
	if keep {
		delivered = make(map[uint64][]byte)
	}
	errs = make(map[uint64]*fragment.ReasmError)
	for _, m := range msgs {
		for _, p := range m.arrival {
			msg, err := r.Accept(p)
			if err != nil {
				errs[m.id] = fragment.AsReasmError(err)
				break
			}
			if msg != nil && keep {
				delivered[m.id] = msg.Data
			}
		}
	}
	flush = r.Flush()
	return
}

type timingReport struct {
	Rounds int     `json:"rounds"`
	MinMS  float64 `json:"minMs"`
	AvgMS  float64 `json:"avgMs"`
	P50MS  float64 `json:"p50Ms"`
	P95MS  float64 `json:"p95Ms"`
	P99MS  float64 `json:"p99Ms"`
	MaxMS  float64 `json:"maxMs"`
}

func summarizeDurations(ds []time.Duration) timingReport {
	sorted := append([]time.Duration(nil), ds...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	at := func(p float64) time.Duration {
		idx := int(float64(len(sorted))*p+0.999999) - 1 // ceil(p*n)-1
		if idx < 0 {
			idx = 0
		}
		if idx >= len(sorted) {
			idx = len(sorted) - 1
		}
		return sorted[idx]
	}
	var sum time.Duration
	for _, d := range sorted {
		sum += d
	}
	return timingReport{
		Rounds: len(sorted),
		MinMS:  ms(sorted[0]),
		AvgMS:  ms(sum / time.Duration(len(sorted))),
		P50MS:  ms(at(0.50)),
		P95MS:  ms(at(0.95)),
		P99MS:  ms(at(0.99)),
		MaxMS:  ms(sorted[len(sorted)-1]),
	}
}

func ms(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }

// timeScene 跑 warmup 后测量 rounds 个全新 Reassembler 的整批重组耗时。
func timeScene(msgs []*vSceneMsg, rounds int) timingReport {
	for w := 0; w < 5; w++ {
		feedScene(fragment.New(), msgs, false)
	}
	ds := make([]time.Duration, 0, rounds)
	for i := 0; i < rounds; i++ {
		r := fragment.New()
		start := time.Now()
		feedScene(r, msgs, false)
		ds = append(ds, time.Since(start))
	}
	return summarizeDurations(ds)
}

type sceneReport struct {
	Messages            int64            `json:"messages"`
	FragmentsFed        int64            `json:"fragmentsFed"`
	Successes           int              `json:"successes"`
	ExplicitFailures    int              `json:"explicitFailures"`
	WrongContent        int              `json:"wrongContent"`
	KindCounts          map[string]int64 `json:"kindCounts"`
	OutcomesExact       bool             `json:"outcomesExact"`
	OOOConsistent       bool             `json:"oooConsistent"`
	NaiveCorruptSilent  int              `json:"naiveCorruptSilentWrong"`
	NaiveArrivalOrder   int              `json:"naiveArrivalOrderWrong"`
	InjectionFidelityOK bool             `json:"injectionFidelityOk"`
	Timing              timingReport     `json:"timing"`
}

// evaluateFaultScene 跑一次带逐字节核对的故障场景，并做乱序一致性与朴素对照。
func evaluateFaultScene(msgs []*vSceneMsg, rounds int) *sceneReport {
	r := fragment.New()
	delivered, errs, flush := feedScene(r, msgs, true)

	kinds := make(map[uint64]fragment.ErrorKind)
	kindCounts := make(map[string]int64)
	for id, re := range errs {
		kinds[id] = re.Kind
		kindCounts[string(re.Kind)]++
	}
	for _, fe := range flush {
		re := fragment.AsReasmError(fe.Err)
		if _, exists := kinds[fe.MsgID]; !exists {
			kinds[fe.MsgID] = re.Kind
			kindCounts[string(re.Kind)]++
		}
	}

	wrong := 0
	for _, m := range msgs {
		if got, ok := delivered[m.id]; ok && !bytes.Equal(got, m.payload) {
			wrong++
		}
	}

	outcomesExact := len(delivered) == 94 && len(kinds) == 6
	oooConsistent := true
	naiveCorrupt := 0
	naiveArrival := 0
	for _, m := range msgs {
		// 我方结局必须与设计一致。
		if m.want == "" {
			if _, failed := kinds[m.id]; failed {
				outcomesExact = false
			}
			got, ok := delivered[m.id]
			if !ok || !bytes.Equal(got, m.payload) {
				outcomesExact = false
			}
			// 乱序一致性：逻辑顺序与打乱到达顺序的无状态重组都必须等于 golden。
			a, err1 := fragment.AssemblePackets(m.ordered)
			b, err2 := fragment.AssemblePackets(m.arrival)
			if err1 != nil || err2 != nil || !bytes.Equal(a, m.payload) || !bytes.Equal(b, m.payload) {
				oooConsistent = false
			}
		} else {
			k, ok := kinds[m.id]
			if !ok || k != m.want {
				outcomesExact = false
			}
			if _, leaked := delivered[m.id]; leaked {
				outcomesExact = false
			}
		}
		// 朴素无偏移/无校验拼接：对照旧实现的两类错误。
		var orderedBuf []byte
		for _, p := range m.ordered {
			orderedBuf = append(orderedBuf, p.Data...)
		}
		if m.want == fragment.KindChecksum && !bytes.Equal(orderedBuf, m.payload) {
			naiveCorrupt++
		}
		var arrivalBuf []byte
		for _, p := range m.arrival {
			arrivalBuf = append(arrivalBuf, p.Data...)
		}
		if !bytes.Equal(arrivalBuf, m.payload) {
			naiveArrival++
		}
	}

	st := r.Stats()
	return &sceneReport{
		Messages:            sceneMessages,
		FragmentsFed:        st.FragmentsIn,
		Successes:           len(delivered),
		ExplicitFailures:    len(kinds),
		WrongContent:        wrong,
		KindCounts:          kindCounts,
		OutcomesExact:       outcomesExact,
		OOOConsistent:       oooConsistent,
		NaiveCorruptSilent:  naiveCorrupt,
		NaiveArrivalOrder:   naiveArrival,
		InjectionFidelityOK: naiveCorrupt == 2,
		Timing:              timeScene(msgs, rounds),
	}
}

// evaluateHappyScene 对全健康场景做一次内容核对并测量耗时。
func evaluateHappyScene(msgs []*vSceneMsg, rounds int) (bool, timingReport) {
	r := fragment.New()
	delivered, _, _ := feedScene(r, msgs, true)
	ok := len(delivered) == sceneMessages
	for _, m := range msgs {
		if got := delivered[m.id]; !bytes.Equal(got, m.payload) {
			ok = false
		}
	}
	return ok, timeScene(msgs, rounds)
}
