package fragment

import (
	"bytes"
	"fmt"
	"hash/crc32"
	"sort"

	"gonet/internal/model"
)

// SplitPayload 把完整载荷按 mtu 切成带数据与 CRC 标签的 DataFrag。
// 元数据 Off/Len/Last/ID 与骨架 Split 完全同口径；每个分片都填入指向载荷
// 对应区段的 Data（不额外拷贝），并携带整条报文的 CRC32-IEEE。
func SplitPayload(payload []byte, mtu int) ([]DataFrag, error) {
	if len(payload) == 0 || mtu <= 0 {
		return nil, model.ErrBadOption
	}
	meta, err := Split(len(payload), mtu)
	if err != nil {
		return nil, err
	}
	sum := crc32.ChecksumIEEE(payload)
	out := make([]DataFrag, len(meta))
	for i := range meta {
		f := meta[i]
		out[i] = DataFrag{
			Frag: f,
			Data: payload[f.Off : f.Off+f.Len],
			Sum:  sum,
		}
	}
	return out, nil
}

// PacketFromDataFrag 把单个 DataFrag 转成 Reassembler 输入 Packet。
// 骨架 Frag.ID 是 Split 给出的从 1 开始的分片序号，这里映射为 0 基 Index。
func PacketFromDataFrag(msgID uint64, totalLen int, f DataFrag) Packet {
	return Packet{
		MsgID:    msgID,
		Off:      f.Off,
		Last:     f.Last,
		Sum:      f.Sum,
		Data:     f.Data,
		TotalLen: totalLen,
		Index:    f.ID - 1,
	}
}

// PacketsFromDataFrags 把同一报文的 DataFrag 列表整体转换为 Packet 列表，
// 并用切片位置填入逻辑 Index/Count（应在乱序打乱之前调用）。
func PacketsFromDataFrags(msgID uint64, totalLen int, fs []DataFrag) []Packet {
	ps := make([]Packet, len(fs))
	for i, f := range fs {
		ps[i] = Packet{
			MsgID:    msgID,
			Off:      f.Off,
			Last:     f.Last,
			Sum:      f.Sum,
			Data:     f.Data,
			TotalLen: totalLen,
			Index:    i,
			Count:    len(fs),
		}
	}
	return ps
}

// Assemble 是 DataFrag 版本的无状态乱序重组：返回通过 CRC 校验的完整载荷。
func Assemble(fs []DataFrag) ([]byte, error) {
	ps := make([]Packet, len(fs))
	for i, f := range fs {
		ps[i] = Packet{
			Off:  f.Off,
			Last: f.Last,
			Sum:  f.Sum,
			Data: f.Data,
		}
	}
	return AssemblePackets(ps)
}

// ReassembleBytes 是 Assemble 的语义别名。
func ReassembleBytes(fs []DataFrag) ([]byte, error) { return Assemble(fs) }

// AssemblePackets 把同一报文的分片以任意到达顺序重组为完整载荷。
//
// 与骨架 Reassemble 的区别：后者要求 fs 已按 Off 严格顺序排列（乱序即报错，
// 用于元数据校验）；本函数内部按 Off 排序，因此乱序到达结果与顺序到达逐字节一致。
// 严格校验：恰好一个 Last；Len 与 Data 等长；偏移从 0 连续无缺口；
// 区间不得非平凡重叠；完全相同的重传片幂等；同偏移内容冲突报错；
// 携带非 0 Sum 时强制 CRC32 校验，不符返回 KindChecksum。
func AssemblePackets(ps []Packet) ([]byte, error) {
	if len(ps) == 0 {
		return nil, model.ErrBadOption
	}

	ordered := append([]Packet(nil), ps...)
	sort.SliceStable(ordered, func(i, j int) bool { return ordered[i].Off < ordered[j].Off })

	var sum uint32
	sumSet := false
	lastCount := 0
	for i := range ordered {
		p := &ordered[i]
		if len(p.Data) == 0 || p.Off < 0 {
			return nil, newError(KindBadPacket, 0, p.Off, ErrBadFragment, "存在空载荷或负偏移分片")
		}
		if p.Last {
			lastCount++
		}
		if p.Sum != 0 {
			if !sumSet {
				sum, sumSet = p.Sum, true
			} else if sum != p.Sum {
				return nil, newError(KindConflict, 0, p.Off, ErrConflict, "同一报文的 CRC 标签不一致")
			}
		}
	}
	if lastCount != 1 {
		return nil, newError(KindConflict, 0, 0, ErrConflict,
			"Last 分片数量="+itoa(lastCount)+"，必须恰好为 1")
	}

	// 总长由唯一 Last 的末端确定；任何分片不得超出该末端。
	total := 0
	for _, p := range ordered {
		if p.Last {
			total = p.Off + len(p.Data)
		}
	}
	if total <= 0 {
		return nil, newError(KindBadPacket, 0, 0, ErrBadFragment, "Last 分片长度非正")
	}
	for _, p := range ordered {
		if p.Off+len(p.Data) > total {
			return nil, newError(KindConflict, 0, p.Off, ErrConflict,
				"分片末端超出 Last 确定的报文总长")
		}
	}

	buf := make([]byte, total)
	cursor := 0 // 已连续拼接覆盖到的末端
	for i := range ordered {
		p := &ordered[i]
		off, end := p.Off, p.Off+len(p.Data)
		switch {
		case off == cursor:
			copy(buf[off:end], p.Data)
			cursor = end
		case off < cursor:
			// 与已拼接前缀相交：只允许完全包含的相同重传。
			if end > cursor {
				return nil, newError(KindConflict, 0, off, ErrConflict, "分片区间部分重叠")
			}
			if !bytes.Equal(buf[off:end], p.Data) {
				return nil, newError(KindConflict, 0, off, ErrConflict, "重叠分片内容不一致")
			}
		default: // off > cursor：存在缺口
			return nil, newError(KindConflict, 0, off, ErrConflict,
				"偏移缺口：期望从 "+itoa(cursor)+" 接续，实际 Off="+itoa(off))
		}
	}
	if cursor != total {
		return nil, newError(KindIncomplete, 0, 0, ErrIncomplete,
			"连续覆盖末端="+itoa(cursor)+" 与总长="+itoa(total)+" 不一致")
	}

	if sumSet {
		if got := crc32.ChecksumIEEE(buf); got != sum {
			return nil, newError(KindChecksum, 0, 0, ErrChecksum,
				fmt.Sprintf("CRC got=%08x want=%08x", got, sum))
		}
	}
	return buf, nil
}
