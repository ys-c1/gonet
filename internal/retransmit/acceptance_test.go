package retransmit

import (
	"math/rand"
	"runtime"
	"testing"
)

// 本文件用虚拟时钟（1 tick = 1ms）仿真发送端 + 链路，按验收口径断言：
//   1. 重传率 < 2%
//   2. 丢包恢复 < 1s
//   3. RTT 估算误差 < 20%
//   4. 内存 < 16MB
//   5. 并发传输重传数一致（见 queue_test.go 的并发用例）
//   6. RTT 突变边界不退化（见 TestAcceptanceRTTStep / TestAcceptanceRTTSpike）
//
// 同时保留固定 200ms RTO + 无限翻倍退避的旧实现作为对照基线，
// 复现"退避后恢复慢到秒级"的问题。

// timer 抽象仿真里的 RTO 来源：自适应估算器或固定超时。
type timer interface {
	RTO() int
	OnTimeout() int
	OnAck()
}

// fixedTimer 模拟旧方案：固定 RTO，超时即翻倍且不封顶。
type fixedTimer struct{ rto int }

func (f *fixedTimer) RTO() int       { return f.rto }
func (f *fixedTimer) OnTimeout() int { f.rto *= 2; return f.rto }
func (f *fixedTimer) OnAck()         { f.rto = 200 }

// link 描述链路：基础 RTT、抖动、丢包率，以及周期性的延迟毛刺/RTT 阶跃。
type link struct {
	baseRTT int
	jitter  int
	lossPct int // 百分比，0~100

	// 确定性突发丢包：序号取模 burstEvery 落在 [0, burstLen) 的段，
	// 其前 burstAttempts 次发送尝试全部丢弃。用于复现连续丢包下
	// 固定 RTO 翻倍退避到秒级的场景。
	burstEvery, burstLen, burstAttempts int

	// 阶跃：tick 落在 [stepStart, stepEnd) 时发送的包 RTT 用 stepRTT。
	stepStart, stepEnd, stepRTT int
	// 毛刺：序号取模 spikeEvery==spikeAt 的首发包 RTT 用 spikeRTT；
	// 毛刺是瞬时现象，重传包恢复为基础 RTT。
	spikeEvery, spikeAt, spikeRTT int

	rng *rand.Rand
}

// rttAt 返回 tick 时刻、序号 seq、第 attempt 次发送的包 RTT。
func (l *link) rttAt(tick, seq, attempt int) int {
	if attempt == 0 && l.spikeEvery > 0 && seq%l.spikeEvery == l.spikeAt {
		return l.spikeRTT
	}
	if l.stepStart > 0 && tick >= l.stepStart && tick < l.stepEnd {
		return l.stepRTT
	}
	r := l.baseRTT
	if l.jitter > 0 {
		r += l.rng.Intn(2*l.jitter+1) - l.jitter
		if r < 1 {
			r = 1
		}
	}
	return r
}

func (l *link) lost() bool {
	return l.lossPct > 0 && l.rng.Intn(100) < l.lossPct
}

// burstLost 判断 seq 的第 attempt 次发送尝试是否落在突发丢包窗口内。
func (l *link) burstLost(seq, attempt int) bool {
	if l.burstEvery == 0 || seq%l.burstEvery >= l.burstLen {
		return false
	}
	n := l.burstAttempts
	if n == 0 {
		n = 1
	}
	return attempt < n
}

// ackEvent 是一个在途 ACK（按发送尝试区分，重传会产生新事件）。
type ackEvent struct {
	seq      int
	attempt  int
	arriveAt int
}

// stats 汇总一次仿真的观测结果。
type stats struct {
	sent        int // 首次发送的段数
	retransmits int // 重传次数
	maxRecover  int // 最长丢包恢复时间（首次发送→最终 ACK）
	sampleSum   int // 有效 RTT 样本之和（Karn：仅未重传段）
	sampleN     int
}

func (s *stats) retransRate() float64 {
	if s.sent == 0 {
		return 0
	}
	return float64(s.retransmits) / float64(s.sent)
}

func (s *stats) meanSample() float64 {
	if s.sampleN == 0 {
		return 0
	}
	return float64(s.sampleSum) / float64(s.sampleN)
}

// simulate 跑一次发送端仿真。tm 为 RTO 来源；est 非 nil 时启用
// Karn 采样与伪超时快速跟踪（自适应方案），nil 时为固定超时基线。
func simulate(t *testing.T, total int, lk link, tm timer, est *Estimator, window int) stats {
	t.Helper()
	if lk.rng == nil {
		lk.rng = rand.New(rand.NewSource(42))
	}

	q := NewQueue(0)
	firstSent := make(map[int]int)     // seq -> 首次发送 tick
	attempt0Lost := make(map[int]bool) // seq 的首发是否丢包
	confirmed := make(map[int]bool)    // seq 是否已确认
	spurious := make(map[int]bool)     // seq 是否挂起伪超时学习（等首发 ACK）
	var events []ackEvent

	st := stats{}
	tick := 0
	maxTick := total*10 + 200000 // 安全上限，防止死循环

	// send 发送一个包；isRetx 为 true 时段已由 Poll 留在队列中，不再 Add。
	send := func(seq, now int, isRetx bool) {
		attempt := 0
		if isRetx {
			attempt = int(q.segs[seq].Tries) // Poll 已递增 Tries
			st.retransmits++
		} else {
			st.sent++
			firstSent[seq] = now
			_ = q.Add(Seg{Seq: seq, SentAt: now})
		}

		lost := lk.lost() || lk.burstLost(seq, attempt)
		if !isRetx {
			attempt0Lost[seq] = lost
		}
		if lost {
			return // 链路丢包：不会有 ACK
		}
		r := lk.rttAt(now, seq, attempt)
		events = append(events, ackEvent{seq: seq, attempt: attempt, arriveAt: now + r})
	}

	for st.sent < total || q.Len() > 0 {
		if tick > maxTick {
			t.Fatalf("仿真未收敛：sent=%d queue=%d tick=%d", st.sent, q.Len(), tick)
		}

		// 1) 处理本 tick 到达的 ACK。
		// 同一 tick 可能同时到达重传 ACK 与迟到的首发 ACK，故先处理
		// 未确认段，再回头处理挂起的伪超时学习，保证同 tick 内闭环。
		arrived := make([]ackEvent, 0, 4)
		rest := make([]ackEvent, 0, len(events))
		for _, ev := range events {
			if ev.arriveAt > tick {
				rest = append(rest, ev)
			} else {
				arrived = append(arrived, ev)
			}
		}
		for _, ev := range arrived {
			if confirmed[ev.seq] {
				// 重传 ACK 先确认了该段；首发 ACK 留给第二轮做伪超时学习
				continue
			}
			// 首个到达的 ACK 确认该段
			seg, retransmitted, ok := q.Ack(ev.seq)
			if !ok {
				t.Fatalf("tick=%d 未确认段 %d 不在队列", tick, ev.seq)
			}
			confirmed[ev.seq] = true
			tm.OnAck()

			if rec := tick - firstSent[ev.seq]; rec > st.maxRecover {
				st.maxRecover = rec
			}

			if est != nil {
				switch {
				case !retransmitted:
					// Karn：仅未重传段可采样
					rtt := tick - firstSent[ev.seq]
					est.Update(rtt)
					st.sampleSum += rtt
					st.sampleN++
				case !attempt0Lost[ev.seq] && ev.attempt == 0:
					// 首发未丢且首发 ACK 先到：直接学到真实 RTT
					est.OnSpuriousTimeout(tick - firstSent[ev.seq])
				case !attempt0Lost[ev.seq]:
					// 重传 ACK 先到：挂起，等同 tick 或后续的首发 ACK
					spurious[ev.seq] = true
				}
			}
			_ = seg
		}
		// 第二轮：迟到（含同 tick 晚处理）的首发 ACK 完成伪超时真实 RTT 学习。
		// 第一轮已直接学过的情况这里 spurious 未置位，自然跳过。
		for _, ev := range arrived {
			if ev.attempt != 0 || !spurious[ev.seq] {
				continue
			}
			est.OnSpuriousTimeout(ev.arriveAt - firstSent[ev.seq])
			delete(spurious, ev.seq)
		}
		events = rest

		// 2) 超时重传（每 tick 检查一次，Poll 原子计数）
		rto := tm.RTO()
		for _, s := range q.Poll(tick, rto) {
			tm.OnTimeout()
			send(s.Seq, tick, true)
		}

		// 3) 窗口内发送新段
		for st.sent < total && q.Len() < window {
			send(st.sent, tick, false)
		}

		tick++
	}

	// 排空残留 ACK：最后一批段可能已被重传 ACK 确认，
	// 但其迟到的首发 ACK 仍需完成伪超时学习。
	for _, ev := range events {
		if est != nil && ev.attempt == 0 && spurious[ev.seq] {
			est.OnSpuriousTimeout(ev.arriveAt - firstSent[ev.seq])
			delete(spurious, ev.seq)
		}
	}

	// 所有挂起的伪超时都应被迟到 ACK 消化掉
	if len(spurious) != 0 {
		t.Fatalf("有 %d 个伪超时未完成学习", len(spurious))
	}
	return st
}

func steadyLink() link {
	return link{baseRTT: 40, jitter: 2, lossPct: 1, rng: rand.New(rand.NewSource(42))}
}

// TestAcceptanceSteadyLink 验收 1/2/3：稳态链路重传率、恢复时间、估算误差。
func TestAcceptanceSteadyLink(t *testing.T) {
	const total = 20000
	est, _ := New(DefaultConfig())
	st := simulate(t, total, steadyLink(), est, est, 64)

	if rate := st.retransRate(); rate >= 0.02 {
		t.Fatalf("重传率 %.2f%% 超过 2%% 口径（重传 %d/发送 %d）", rate*100, st.retransmits, st.sent)
	}
	t.Logf("稳态：重传率 %.2f%%（%d 次），最长恢复 %dms，SRTT=%dms RTTVAR=%dms RTO=%dms",
		st.retransRate()*100, st.retransmits, st.maxRecover, est.SRTT(), est.RTTVAR(), est.RTO())

	if st.maxRecover >= 1000 {
		t.Fatalf("最长恢复 %dms 超过 1s 口径", st.maxRecover)
	}

	// 估算误差：SRTT 对样本均值、RTO 对链路均值，均须 < 20%
	mean := st.meanSample()
	if errPct := pctErr(float64(est.SRTT()), mean); errPct >= 20 {
		t.Fatalf("SRTT=%d 对均值 %.1f 误差 %.1f%% 超 20%%", est.SRTT(), mean, errPct)
	}
	if errPct := pctErr(float64(est.RTO()), 40); errPct >= 20 {
		t.Fatalf("RTO=%d 对 RTT=40 误差 %.1f%% 超 20%%", est.RTO(), errPct)
	}
}

// TestAcceptanceFixedBaselineIsWorse 对照基线：固定 200ms + 无界翻倍退避，
// 一次连续 4 丢的突发就把 RTO 顶到 1.6s、恢复拖到 3s 以上（即题目现象）；
// 自适应方案退避封顶 4 倍且 ACK 立即复位，恢复始终在 1s 内。
func TestAcceptanceFixedBaselineIsWorse(t *testing.T) {
	const total = 2000
	mkLink := func() link {
		return link{
			baseRTT: 40, jitter: 2,
			burstEvery: 500, burstLen: 4, burstAttempts: 4,
			rng: rand.New(rand.NewSource(7)),
		}
	}

	fixed := simulate(t, total, mkLink(), &fixedTimer{rto: 200}, nil, 64)
	est, _ := New(DefaultConfig())
	adapt := simulate(t, total, mkLink(), est, est, 64)

	t.Logf("固定 200ms：重传 %d 次，最长恢复 %dms", fixed.retransmits, fixed.maxRecover)
	t.Logf("自适应：重传 %d 次，最长恢复 %dms", adapt.retransmits, adapt.maxRecover)

	if fixed.maxRecover <= 1000 {
		t.Fatalf("基线应复现秒级恢复（4 次退避：200→400→800→1600ms），实际仅 %dms", fixed.maxRecover)
	}
	if adapt.maxRecover >= 1000 {
		t.Fatalf("自适应恢复 %dms 未达 1s 口径", adapt.maxRecover)
	}
	// 同样 4 连丢，两边重传次数一致，但自适应恢复时间应远短于固定基线
	if adapt.maxRecover >= fixed.maxRecover {
		t.Fatalf("自适应恢复 %dms 应短于固定基线 %dms", adapt.maxRecover, fixed.maxRecover)
	}
}

// TestAcceptanceRTTSpike 验收 1/6：1% 的包遭遇瞬时延迟毛刺
// （40ms→250ms，超过旧固定超时 200ms）。伪超时学习把 RTO 快速上拉，
// 重传率压在 2% 以内，且每个毛刺最多误重传一次——不发生连续误重传。
func TestAcceptanceRTTSpike(t *testing.T) {
	const total = 20000
	lk := link{
		baseRTT: 40, jitter: 0, lossPct: 0,
		spikeEvery: 100, spikeAt: 50, spikeRTT: 250,
		rng: rand.New(rand.NewSource(1)),
	}
	est, _ := New(DefaultConfig())
	st := simulate(t, total, lk, est, est, 64)

	spikes := total / lk.spikeEvery
	t.Logf("毛刺场景：毛刺 %d 次，重传 %d（%.2f%%），最长恢复 %dms，末态 SRTT=%d RTO=%d",
		spikes, st.retransmits, st.retransRate()*100, st.maxRecover, est.SRTT(), est.RTO())

	if st.retransRate() >= 0.02 {
		t.Fatalf("毛刺边界重传率 %.2f%% 超 2%% 口径", st.retransRate()*100)
	}
	if st.maxRecover >= 1000 {
		t.Fatalf("毛刺场景恢复 %dms 超 1s 口径", st.maxRecover)
	}
	// 每个毛刺最多贡献一次误重传：若伪超时学习失效，同一段会被连续重传，
	// 重传数将显著超过毛刺次数。
	if st.retransmits > spikes {
		t.Fatalf("重传 %d 次多于毛刺 %d 次，存在连续误重传", st.retransmits, spikes)
	}
}

// TestAcceptanceRTTStep 验收 6：RTT 从 40ms 阶跃到 120ms 再回落，
// 两侧稳态均不退化，阶跃窗口内重传率仍 < 2%，SRTT 最终跟回 40ms。
func TestAcceptanceRTTStep(t *testing.T) {
	const total = 20000
	lk := link{
		baseRTT: 40, jitter: 2, lossPct: 0,
		stepStart: 5000, stepEnd: 12000, stepRTT: 120,
		rng: rand.New(rand.NewSource(11)),
	}
	est, _ := New(DefaultConfig())
	st := simulate(t, total, lk, est, est, 64)

	t.Logf("阶跃场景：重传 %d（%.2f%%），最长恢复 %dms，末态 SRTT=%d RTO=%d",
		st.retransmits, st.retransRate()*100, st.maxRecover, est.SRTT(), est.RTO())

	if st.retransRate() >= 0.02 {
		t.Fatalf("阶跃边界重传率 %.2f%% 超 2%% 口径", st.retransRate()*100)
	}
	if st.maxRecover >= 1000 {
		t.Fatalf("阶跃场景恢复 %dms 超 1s 口径", st.maxRecover)
	}
	// 回落后 SRTT 应重新贴近 40ms（误差 20% 内），证明双向都不退化
	if errPct := pctErr(float64(est.SRTT()), 40); errPct >= 20 {
		t.Fatalf("回落后 SRTT=%d 未恢复到 40ms 附近，误差 %.1f%%", est.SRTT(), errPct)
	}
}

// TestAcceptanceMemory 验收 4：高水位在途段下实测堆占用 < 16MB。
func TestAcceptanceMemory(t *testing.T) {
	const highWater = 64 * 1024 // 6.4 万在途段，远超正常窗口
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)

	q := NewQueue(highWater)
	for i := 0; i < highWater; i++ {
		if err := q.Add(Seg{Seq: i, SentAt: i}); err != nil {
			t.Fatal(err)
		}
	}
	runtime.ReadMemStats(&after)

	used := int64(after.HeapAlloc) - int64(before.HeapAlloc)
	t.Logf("高水位 %d 段：实测堆增量 %dKB（口径 16MB），队列长度 %d",
		highWater, used/1024, q.Len())
	if q.Len() != highWater {
		t.Fatalf("队列长度应为 %d：%d", highWater, q.Len())
	}
	if used >= 16<<20 {
		t.Fatalf("实测堆增量 %dB 超 16MB", used)
	}
}

func pctErr(got, want float64) float64 {
	if want == 0 {
		return 0
	}
	d := got - want
	if d < 0 {
		d = -d
	}
	return d / want * 100
}
