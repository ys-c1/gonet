package fragment

import (
	"bytes"
	"fmt"
	"hash/crc32"
	"sort"
	"sync"
	"time"
)

// span 表示会话缓冲中一个已接收且互不重叠的字节区间 [off, end)。
type span struct {
	off int
	end int
}

// session 是单个报文的重组状态；所有字段只在 Reassembler.mu 保护下访问。
type session struct {
	id       uint64
	buf      []byte // 连续落位缓冲；len 等于已覆盖的最高 end（TotalLen 预分配时等于总长）
	size     int    // 已计入内存预算的字节数（= len(buf)）
	spans    []span // 已落位区间，按 off 升序、互不重叠
	count    int    // 已存储的不同分片数
	total    int    // 报文总长：TotalLen 或 Last 末端；0 表示尚未得知
	sum      uint32 // 报文 CRC32 标签
	hasLast  bool
	lastEnd  int
	lastSeen time.Time
}

// Stats 是 Reassembler 在某一时刻的一致计数快照（同一把锁下读取）。
//
// 分片维度满足恒等式：
//
//	FragmentsIn == FragmentsMerged + FragmentsDuplicate + FragmentsRejected
//
// 其中校验失败的末片已经 Merged（字节确实写入），其报文级失败计入 FailChecksum。
type Stats struct {
	Closed bool

	// 分片维度
	FragmentsIn        int64 // Accept 调用总数
	FragmentsMerged    int64 // 新的不同分片写入会话缓冲的次数
	FragmentsDuplicate int64 // 完全相同的重传分片次数
	FragmentsRejected  int64 // 被拒绝且未写入的分片次数（非法/越界/冲突/预算/关闭）

	// 报文维度
	Completed      int64 // 重组成功并交付 Message 的报文数
	Failed         int64 // 产生显式失败的报文/消息尝试数
	FailBadPacket  int64
	FailConflict   int64
	FailChecksum   int64
	FailIncomplete int64
	FailTimeout    int64
	FailLimit      int64 // 会话上限/内存预算/分片数或总长边界
	FailClosed     int64

	// 实时状态与资源
	ActiveSessions int
	ActiveSpans    int64
	BytesHeld      int64 // 当前会话缓冲占用的记账字节
	PeakBytes      int64 // 历史峰值 BytesHeld
	PeakSessions   int
}

// SessionError 是 Flush/Expire/Close 对单个未完成会话给出的明确错误。
type SessionError struct {
	MsgID uint64
	Err   error
}

// Reassembler 是并发安全的多报文分片重组器。
//
// 所有共享状态由同一把互斥锁保护：Accept 是临界区很短的 O(k) 操作
// （k 为单报文分片数，受 MaxFragments 上界约束），多 goroutine 并发喂片时
// 计数与会话状态严格一致。包内不启动后台 goroutine，TTL 采用惰性清扫，
// 因此长期运行不会产生 goroutine 泄漏。
type Reassembler struct {
	mu   sync.Mutex
	cfg  Config
	sess map[uint64]*session

	in        int64
	merged    int64
	duplicate int64
	rejected  int64

	completed      int64
	failed         int64
	failBadPacket  int64
	failConflict   int64
	failChecksum   int64
	failIncomplete int64
	failTimeout    int64
	failLimit      int64
	failClosed     int64

	heldBytes    int64
	peakBytes    int64
	peakSessions int
	closed       bool
}

// New 用题目场景默认配置（1500 MTU、128 片上限、32MiB 预算、强制 CRC）建重组器。
func New() *Reassembler { return NewWithConfig(DefaultConfig()) }

// NewWithConfig 用自定义边界建重组器；数值零值字段补默认，RequireChecksum 按 cfg。
func NewWithConfig(cfg Config) *Reassembler {
	cfg = cfg.normalize()
	return &Reassembler{cfg: cfg, sess: make(map[uint64]*session)}
}

// Config 返回当前配置的副本。
func (r *Reassembler) Config() Config {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.cfg
}

// Stats 返回全部计数器与资源状态的一致快照。
func (r *Reassembler) Stats() Stats {
	r.mu.Lock()
	defer r.mu.Unlock()

	var activeSpans int64
	for _, s := range r.sess {
		activeSpans += int64(len(s.spans))
	}
	return Stats{
		Closed:             r.closed,
		FragmentsIn:        r.in,
		FragmentsMerged:    r.merged,
		FragmentsDuplicate: r.duplicate,
		FragmentsRejected:  r.rejected,
		Completed:          r.completed,
		Failed:             r.failed,
		FailBadPacket:      r.failBadPacket,
		FailConflict:       r.failConflict,
		FailChecksum:       r.failChecksum,
		FailIncomplete:     r.failIncomplete,
		FailTimeout:        r.failTimeout,
		FailLimit:          r.failLimit,
		FailClosed:         r.failClosed,
		ActiveSessions:     len(r.sess),
		ActiveSpans:        activeSpans,
		BytesHeld:          r.heldBytes,
		PeakBytes:          r.peakBytes,
		PeakSessions:       r.peakSessions,
	}
}

// Accept 喂入一个分片。
//
//   - 收齐且 CRC 校验通过：返回 (*Message, nil)，会话随即删除，Data 归调用方；
//   - 完全相同的重传分片：返回 (nil, nil)，只计 Duplicates；
//   - 任何非法/冲突/损坏/越界/预算问题：返回 (nil, *ReasmError)，
//     失败会话已被清理，绝不会返回半成品或错误内容。
//
// 多个 goroutine 可并发调用同一 Reassembler；同一 MsgID 的分片也可并发到达，
// 锁保证会话状态与计数正确。
func (r *Reassembler) Accept(p Packet) (*Message, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.in++

	if r.closed {
		return r.rejectPreLocked(p, newError(KindClosed, p.MsgID, p.Off, ErrClosed, "重组器已关闭"))
	}
	if err := validatePacket(p, r.cfg); err != nil {
		return r.rejectPreLocked(p, err.(*ReasmError))
	}

	// 惰性 TTL 清扫：流量持续到达时，过期会话在此被明确计为超时失败。
	if r.cfg.TTL > 0 {
		r.sweepLocked(time.Now())
	}

	s := r.sess[p.MsgID]
	if s == nil {
		if len(r.sess) >= r.cfg.MaxSessions {
			return r.rejectPreLocked(p, newError(KindSessionLimit, p.MsgID, p.Off,
				ErrSessionLimit, "活跃会话数已达上限"))
		}
		s = &session{id: p.MsgID, lastSeen: time.Now()}
		r.sess[p.MsgID] = s
		if len(r.sess) > r.peakSessions {
			r.peakSessions = len(r.sess)
		}
	}
	s.lastSeen = time.Now()

	// 报文级 CRC 标签必须一致；首个携带 Sum 的分片确定标签。
	if p.Sum != 0 {
		if s.sum == 0 {
			s.sum = p.Sum
		} else if s.sum != p.Sum {
			return r.rejectFragmentLocked(s, newError(KindConflict, p.MsgID, p.Off,
				ErrConflict, "同一报文各分片携带的 CRC 标签不一致"))
		}
	}
	if r.cfg.RequireChecksum && s.sum == 0 {
		return r.rejectFragmentLocked(s, newError(KindBadPacket, p.MsgID, p.Off,
			ErrBadFragment, "配置要求 CRC32，但分片未携带校验标签"))
	}

	end := p.Off + len(p.Data)

	// 声明总长：首个携带 TotalLen 的分片触发精确预分配与记账。
	// 若会话此前已按偏移增长过缓冲（先到的分片没带 TotalLen），
	// 这里扩容到声明总长并保留已落位字节，记账只补差额。
	if p.TotalLen > 0 {
		if s.total == 0 {
			if p.TotalLen > r.cfg.MaxMessageSize {
				return r.rejectFragmentLocked(s, newError(KindMessageTooLarge, p.MsgID, p.Off,
					ErrMessageTooLarge, "TotalLen 超过单报文上限"))
			}
			if s.size > p.TotalLen {
				return r.rejectFragmentLocked(s, newError(KindConflict, p.MsgID, p.Off,
					ErrConflict, "声明 TotalLen 小于已接收分片的最高末端"))
			}
			grow := p.TotalLen - s.size
			if grow > 0 && !r.chargeLocked(grow) {
				return r.rejectFragmentLocked(s, newError(KindMemoryLimit, p.MsgID, p.Off,
					ErrMemoryLimit, "预分配报文缓冲将超过内存预算"))
			}
			if p.TotalLen > s.size {
				nb := make([]byte, p.TotalLen)
				copy(nb, s.buf)
				s.buf = nb
				s.size = p.TotalLen
			}
			s.total = p.TotalLen
		} else if s.total != p.TotalLen {
			return r.rejectFragmentLocked(s, newError(KindConflict, p.MsgID, p.Off,
				ErrConflict, "各分片声明的 TotalLen 不一致"))
		}
	}

	// Last 边界一致性：Last 末端必须等于已知总长，且全报文只有一个末端。
	if p.Last {
		if s.hasLast && s.lastEnd != end {
			return r.rejectFragmentLocked(s, newError(KindConflict, p.MsgID, p.Off,
				ErrConflict, "出现两个末端不同的 Last 分片"))
		}
		if s.total != 0 && s.total != end {
			return r.rejectFragmentLocked(s, newError(KindConflict, p.MsgID, p.Off,
				ErrConflict, "Last 末端与声明/已知总长不一致"))
		}
		s.hasLast = true
		s.lastEnd = end
		if s.total == 0 {
			s.total = end
		}
	}

	// 已知总长后，任何分片末端都不得超出报文总长（含非 Last 片越界）。
	if s.total > 0 && end > s.total {
		return r.rejectFragmentLocked(s, newError(KindConflict, p.MsgID, p.Off,
			ErrConflict, "分片末端超出已知报文总长"))
	}

	// 区间重叠/重复判定（先于分片数边界，保证重传不计入越界）。
	idx, sp, overlap := findOverlap(s.spans, p.Off, end)
	if overlap {
		if sp.off == p.Off && sp.end == end {
			// 完全同区间：与已落位字节逐字节比较。
			if bytes.Equal(s.buf[p.Off:end], p.Data) {
				r.duplicate++
				return nil, nil
			}
			return r.rejectFragmentLocked(s, newError(KindConflict, p.MsgID, p.Off,
				ErrConflict, "同一偏移的重传分片内容不一致（疑似损坏）"))
		}
		return r.rejectFragmentLocked(s, newError(KindConflict, p.MsgID, p.Off,
			ErrConflict, "分片区间与已接收区间重叠"))
	}

	// 分片数硬边界：已有 MaxFragments 个不同分片时，第 MaxFragments+1 个被拒。
	if s.count >= r.cfg.MaxFragments {
		return r.rejectFragmentLocked(s, newError(KindTooManyFragments, p.MsgID, p.Off,
			ErrTooManyFragments, "不同分片数超过上限"))
	}

	// 新区间落位：缓冲按最高末端精确增长，增量计入预算。
	if end > s.size {
		add := end - s.size
		if !r.chargeLocked(add) {
			return r.rejectFragmentLocked(s, newError(KindMemoryLimit, p.MsgID, p.Off,
				ErrMemoryLimit, "扩展重组缓冲将超过内存预算"))
		}
		nb := make([]byte, end)
		copy(nb, s.buf)
		s.buf = nb
		s.size = end
	}
	copy(s.buf[p.Off:end], p.Data)
	s.spans = insertSpan(s.spans, idx, span{off: p.Off, end: end})
	s.count++
	r.merged++

	// 收齐判定：有确定总长、有 Last 标记且区间并集完整覆盖 [0,total)。
	if s.hasLast && s.total > 0 && coversAll(s.spans, s.total) {
		return r.completeLocked(s)
	}
	return nil, nil
}

// AcceptFrag 是 Accept 的便捷封装：把骨架风格的 DataFrag 作为某报文的一片喂入。
func (r *Reassembler) AcceptFrag(msgID uint64, totalLen int, f DataFrag) (*Message, error) {
	return r.Accept(PacketFromDataFrag(msgID, totalLen, f))
}

// Flush 把所有仍未完成的会话按 MsgID 升序明确报错（KindIncomplete），并清空状态。
// 典型用法：一个报文的全部分片喂完后调用；返回的每个 SessionError 都是“重组失败明确报错”。
func (r *Reassembler) Flush() []SessionError {
	r.mu.Lock()
	defer r.mu.Unlock()

	ids := make([]uint64, 0, len(r.sess))
	for id := range r.sess {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })

	out := make([]SessionError, 0, len(ids))
	for _, id := range ids {
		s := r.sess[id]
		re := newError(KindIncomplete, id, 0, ErrIncomplete, incompleteDetail(s))
		r.failSessionLocked(s, re)
		out = append(out, SessionError{MsgID: id, Err: re})
	}
	return out
}

// Expire 清扫所有空闲超过 TTL 的会话，按 MsgID 升序返回超时错误。
// TTL<=0 时不清扫。now 由调用方传入（测试可注入固定时钟）。
func (r *Reassembler) Expire(now time.Time) []SessionError {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.sweepLocked(now)
}

// Close 标记重组器关闭并把残留会话按不完整收尾；幂等。关闭后 Accept 返回 KindClosed。
func (r *Reassembler) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil
	}
	r.closed = true
	ids := make([]uint64, 0, len(r.sess))
	for id := range r.sess {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	for _, id := range ids {
		s := r.sess[id]
		re := newError(KindIncomplete, id, 0, ErrIncomplete, incompleteDetail(s))
		r.failSessionLocked(s, re)
	}
	return nil
}

// chargeLocked 在预算内增加记账字节；调用时持有 r.mu。
func (r *Reassembler) chargeLocked(n int) bool {
	if r.heldBytes+int64(n) > r.cfg.MaxMemoryBytes {
		return false
	}
	r.heldBytes += int64(n)
	if r.heldBytes > r.peakBytes {
		r.peakBytes = r.heldBytes
	}
	return true
}

// rejectPreLocked 处理尚未建立/不属于任何会话的分片拒绝。
func (r *Reassembler) rejectPreLocked(p Packet, re *ReasmError) (*Message, error) {
	r.rejected++
	r.failed++
	r.countKind(re.Kind)
	return nil, re
}

// rejectFragmentLocked 计数一个未写入的触发分片，并终态化其会话。
func (r *Reassembler) rejectFragmentLocked(s *session, re *ReasmError) (*Message, error) {
	r.rejected++
	return r.failSessionLocked(s, re)
}

// failSessionLocked 删除会话、释放记账并累计报文级失败；调用时持有 r.mu。
func (r *Reassembler) failSessionLocked(s *session, re *ReasmError) (*Message, error) {
	if cur, ok := r.sess[s.id]; ok && cur == s {
		delete(r.sess, s.id)
		r.heldBytes -= int64(s.size)
		if r.heldBytes < 0 {
			r.heldBytes = 0
		}
	}
	r.failed++
	r.countKind(re.Kind)
	return nil, re
}

func (r *Reassembler) countKind(k ErrorKind) {
	switch k {
	case KindBadPacket:
		r.failBadPacket++
	case KindConflict:
		r.failConflict++
	case KindChecksum:
		r.failChecksum++
	case KindIncomplete:
		r.failIncomplete++
	case KindTimeout:
		r.failTimeout++
	case KindClosed:
		r.failClosed++
	case KindSessionLimit, KindMemoryLimit, KindTooManyFragments,
		KindMessageTooLarge, KindPacketTooLarge:
		r.failLimit++
	}
}

// completeLocked 校验 CRC 并交付报文；调用时持有 r.mu。
func (r *Reassembler) completeLocked(s *session) (*Message, error) {
	if r.cfg.RequireChecksum || s.sum != 0 {
		if s.sum == 0 {
			return r.failSessionLocked(s, newError(KindBadPacket, s.id, 0, ErrBadFragment,
				"重组完成但缺少 CRC 标签"))
		}
		got := crc32.ChecksumIEEE(s.buf[:s.total])
		if got != s.sum {
			// 关键底线：校验失败只报错并丢弃，绝不返回 buf。
			return r.failSessionLocked(s, newError(KindChecksum, s.id, 0, ErrChecksum,
				fmt.Sprintf("CRC got=%08x want=%08x", got, s.sum)))
		}
	}
	msg := &Message{
		ID:        s.id,
		Data:      s.buf[:s.total],
		Fragments: s.count,
		Checksum:  s.sum,
	}
	delete(r.sess, s.id)
	r.heldBytes -= int64(s.size)
	if r.heldBytes < 0 {
		r.heldBytes = 0
	}
	r.completed++
	return msg, nil
}

// sweepLocked 惰性过期；返回按 ID 排序的超时错误。调用时持有 r.mu。
func (r *Reassembler) sweepLocked(now time.Time) []SessionError {
	if r.cfg.TTL <= 0 || len(r.sess) == 0 {
		return nil
	}
	var expired []*session
	for _, s := range r.sess {
		if now.Sub(s.lastSeen) >= r.cfg.TTL {
			expired = append(expired, s)
		}
	}
	if len(expired) == 0 {
		return nil
	}
	sort.Slice(expired, func(i, j int) bool { return expired[i].id < expired[j].id })
	out := make([]SessionError, 0, len(expired))
	for _, s := range expired {
		re := newError(KindTimeout, s.id, 0, ErrTimeout,
			"空闲超过 TTL="+r.cfg.TTL.String())
		r.failSessionLocked(s, re)
		out = append(out, SessionError{MsgID: s.id, Err: re})
	}
	return out
}

func incompleteDetail(s *session) string {
	if s.total <= 0 {
		return "缺少 Last 分片，报文总长未知"
	}
	missing := countMissingBytes(s.spans, s.total)
	return "区间未覆盖 [0," + itoa(s.total) + ")，缺 " + itoa(missing) + " 字节"
}

func countMissingBytes(spans []span, total int) int {
	cur := 0
	covered := 0
	for _, sp := range spans {
		if sp.off > cur {
			covered += sp.off - cur
		}
		if sp.end > cur {
			cur = sp.end
		}
	}
	if cur < total {
		covered += total - cur
	}
	return covered
}

// validatePacket 做不依赖会话的分片合法性检查。
func validatePacket(p Packet, c Config) error {
	if len(p.Data) == 0 {
		return newError(KindBadPacket, p.MsgID, p.Off, ErrBadFragment, "分片载荷为空")
	}
	if p.Off < 0 {
		return newError(KindBadPacket, p.MsgID, p.Off, ErrBadFragment, "偏移为负")
	}
	if len(p.Data) > c.MTU {
		return newError(KindPacketTooLarge, p.MsgID, p.Off, ErrPacketTooLarge,
			"单片 "+itoa(len(p.Data))+" 字节超过 MTU="+itoa(c.MTU))
	}
	end := p.Off + len(p.Data)
	if end > c.MaxMessageSize {
		return newError(KindMessageTooLarge, p.MsgID, p.Off, ErrMessageTooLarge,
			"分片末端 "+itoa(end)+" 超过单报文上限 "+itoa(c.MaxMessageSize))
	}
	if p.TotalLen > 0 && p.TotalLen > c.MaxMessageSize {
		return newError(KindMessageTooLarge, p.MsgID, p.Off, ErrMessageTooLarge,
			"TotalLen="+itoa(p.TotalLen)+" 超过单报文上限")
	}
	if p.Count > 0 {
		if p.Count > c.MaxFragments {
			return newError(KindTooManyFragments, p.MsgID, p.Off, ErrTooManyFragments,
				"声明分片数 "+itoa(p.Count)+" 超过上限 "+itoa(c.MaxFragments))
		}
		if p.Index < 0 || p.Index >= p.Count {
			return newError(KindBadPacket, p.MsgID, p.Off, ErrBadFragment,
				"Index="+itoa(p.Index)+" 越界 Count="+itoa(p.Count))
		}
	}
	return nil
}

// findOverlap 在有序、互不重叠的 spans 中查找与 [off,end) 相交的区间。
// 返回插入位置 idx 与相交区间（overlap=true 时 sp 为该区间）。
func findOverlap(spans []span, off, end int) (idx int, sp span, overlap bool) {
	i := sort.Search(len(spans), func(i int) bool { return spans[i].off >= off })
	if i < len(spans) && spans[i].off < end {
		return i, spans[i], true
	}
	if i > 0 && spans[i-1].end > off {
		return i - 1, spans[i-1], true
	}
	return i, span{}, false
}

// insertSpan 在 idx 处插入 sp，保持有序。
func insertSpan(spans []span, idx int, sp span) []span {
	spans = append(spans, span{})
	copy(spans[idx+1:], spans[idx:])
	spans[idx] = sp
	return spans
}

// coversAll 判断有序区间并集是否完整覆盖 [0,total)。
func coversAll(spans []span, total int) bool {
	cur := 0
	for _, sp := range spans {
		if sp.off > cur {
			return false
		}
		if sp.end > cur {
			cur = sp.end
		}
		if cur >= total {
			return true
		}
	}
	return cur >= total
}

// itoa 是 strconv.Itoa 的零依赖小封装（热路径错误信息用，避免无谓 import 扩散）。
func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	neg := n < 0
	if neg {
		n = -n
	}
	var buf [24]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	if neg {
		i--
		buf[i] = '-'
	}
	return string(buf[i:])
}
