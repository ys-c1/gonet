// Package fragment 做报文分片与重组。
//
// 骨架保留的无载荷元数据接口（Frag/Split/Reassemble）维持原契约：
// Reassemble 按到达顺序严格校验偏移衔接，乱序直接返回 model.ErrConflict。
//
// 本包在此之上提供面向真实场景的载荷分片与并发重组能力：
//   - DataFrag/SplitPayload：带载荷、带整条报文 CRC32 标签的分片切分；
//   - AssemblePackets：无状态、任意到达顺序（乱序）的单报文重组，内部排序去重；
//   - Reassembler：多报文、并发安全的有状态重组器，按 MsgID 维护会话。
//
// 正确性底线：分片按偏移落位而不是按到达顺序拼接；偏移缺口、重叠、
// 同偏移内容冲突、Last 边界矛盾、分片数/总长/内存预算越界都返回明确的
// *ReasmError；CRC32 不符一律丢弃会话并报错，调用方永远拿不到“拼错的内容”。
package fragment

import (
	"errors"
	"fmt"
	"time"

	"gonet/internal/model"
)

// MTU 是题目场景的链路 MTU：1500 字节。沿用骨架 Split 的口径，
// 直接把 MTU 作为单个分片的载荷上限（最后一片可以更短）。
const MTU = 1500

// DefaultMaxFragments 是单个报文允许的最大分片数（题目中的“分片数最大边界”）。
const DefaultMaxFragments = 128

// DefaultMaxMessageSize 是单报文重组后的最大字节数：128*1500 = 192000。
const DefaultMaxMessageSize = DefaultMaxFragments * MTU

// DefaultMaxSessions 是同一时刻处于重组中的报文会话上限。
const DefaultMaxSessions = 1024

// DefaultMemoryLimit 是重组器为会话缓冲设定的硬内存预算：32MiB。
const DefaultMemoryLimit int64 = 32 << 20

// ErrorKind 是重组失败的机读类别，验收程序据此核对“6 个失败分别明确报错”。
type ErrorKind string

const (
	// KindBadPacket 分片本身非法：空载荷、长度不一致、序号矛盾、缺校验标签等。
	KindBadPacket ErrorKind = "bad_packet"
	// KindPacketTooLarge 单个分片载荷超过 Config.MTU。
	KindPacketTooLarge ErrorKind = "packet_too_large"
	// KindTooManyFragments 单个报文的不同分片数超过 Config.MaxFragments。
	KindTooManyFragments ErrorKind = "too_many_fragments"
	// KindMessageTooLarge 声明或重组总长超过 Config.MaxMessageSize。
	KindMessageTooLarge ErrorKind = "message_too_large"
	// KindSessionLimit 活跃会话数达到 Config.MaxSessions。
	KindSessionLimit ErrorKind = "session_limit"
	// KindMemoryLimit 会话缓冲总字节将超过 Config.MaxMemoryBytes 硬预算。
	KindMemoryLimit ErrorKind = "memory_limit"
	// KindConflict 偏移缺口/区间重叠/同偏移内容冲突/Last 末端不一致/标签不一致。
	KindConflict ErrorKind = "conflict"
	// KindChecksum 重组结果 CRC32 与报文标签不符（内容损坏或被篡改）。
	KindChecksum ErrorKind = "checksum_mismatch"
	// KindIncomplete 收尾（Flush/Close）时仍有分片缺失。
	KindIncomplete ErrorKind = "incomplete"
	// KindTimeout 会话空闲超过 Config.TTL 被惰性清扫。
	KindTimeout ErrorKind = "timeout"
	// KindClosed 重组器已经 Close，不再接受分片。
	KindClosed ErrorKind = "closed"
)

// 哨兵错误：可用 errors.Is 判定；与 model 层既有错误保持对齐。
var (
	ErrBadFragment      = errors.New("fragment: 非法分片")
	ErrPacketTooLarge   = errors.New("fragment: 分片载荷超过 MTU")
	ErrTooManyFragments = errors.New("fragment: 分片数超过单报文上限")
	ErrMessageTooLarge  = errors.New("fragment: 报文总长超过上限")
	ErrSessionLimit     = fmt.Errorf("%w: 重组会话数达上限", model.ErrFull)
	ErrMemoryLimit      = errors.New("fragment: 重组内存预算不足")
	ErrConflict         = fmt.Errorf("%w: 分片偏移或边界冲突", model.ErrConflict)
	ErrChecksum         = errors.New("fragment: 报文 CRC32 校验不匹配，错误内容已丢弃")
	ErrIncomplete       = errors.New("fragment: 分片不完整，无法重组")
	ErrTimeout          = errors.New("fragment: 重组会话超时")
	ErrClosed           = fmt.Errorf("%w: 重组器已关闭", model.ErrClosed)
)

// ReasmError 是所有重组失败的统一错误类型。
// Kind 供分类统计，Unwrap 指向哨兵错误，因此 errors.Is(err, model.ErrConflict) 成立。
type ReasmError struct {
	Kind   ErrorKind
	MsgID  uint64
	Offset int
	Detail string
	cause  error
}

func (e *ReasmError) Error() string {
	if e == nil {
		return "fragment: <nil>"
	}
	return fmt.Sprintf("fragment: msg=%d kind=%s off=%d: %s", e.MsgID, e.Kind, e.Offset, e.Detail)
}

// Unwrap 返回底层哨兵/model 错误。
func (e *ReasmError) Unwrap() error { return e.cause }

// AsReasmError 从 err 中提取 *ReasmError；不存在时返回 nil。
func AsReasmError(err error) *ReasmError {
	var re *ReasmError
	if errors.As(err, &re) {
		return re
	}
	return nil
}

func newError(kind ErrorKind, msgID uint64, off int, cause error, detail string) *ReasmError {
	return &ReasmError{Kind: kind, MsgID: msgID, Offset: off, Detail: detail, cause: cause}
}

// Packet 是一个带载荷的线上分片（内存表示）。
// 同一报文的所有分片共享 MsgID 与 Sum；Off 是 Data 在原始报文中的字节偏移。
type Packet struct {
	MsgID    uint64 // 报文标识，即重组会话键
	Off      int    // 本片载荷在原始报文中的字节偏移
	Last     bool   // 是否为最后一个分片
	Sum      uint32 // 整条原始报文的 CRC32-IEEE；同报文各片携带同一非 0 值
	Data     []byte // 分片载荷；len(Data) 即本片有效字节数
	TotalLen int    // 可选：原始报文总长（首部声明）；>0 时精确预分配并校验末端一致
	Index    int    // 可选：分片逻辑序号，从 0 开始
	Count    int    // 可选：该报文的分片总数
}

// DataFrag 是带载荷与校验标签的分片，内嵌骨架 Frag 的元数据字段。
// 内嵌而非修改 Frag，保证既有 Frag 的四字段结构与字面量契约不变。
type DataFrag struct {
	Frag
	Data []byte
	Sum  uint32
}

// Message 是重组完成且通过完整性校验的报文；Data 的所有权移交给调用方。
type Message struct {
	ID        uint64
	Data      []byte
	Fragments int
	Checksum  uint32
}

// Config 是 Reassembler 的边界配置。推荐用 DefaultConfig 取得题目场景默认值，
// 再按需覆盖个别字段；直接构造 Config 时数值零值会被 NewWithConfig 补默认。
type Config struct {
	MTU            int           // 单片载荷上限，默认 1500
	MaxFragments   int           // 单报文最大分片数，默认 128
	MaxMessageSize int           // 单报文最大字节数，默认 MaxFragments*MTU
	MaxSessions    int           // 同时活跃会话上限，默认 1024
	MaxMemoryBytes int64         // 全部会话缓冲的总字节硬预算，默认 32MiB
	TTL            time.Duration // 会话空闲超时；0 表示不过期，由 Flush/Close 收尾
	// RequireChecksum 为 true 时，报文必须携带非 0 CRC32 且重组后校验通过才交付。
	// DefaultConfig 设为 true；显式 NewWithConfig(Config{...}) 时以该字段为准。
	RequireChecksum bool
}

// DefaultConfig 返回题目场景的默认边界（1500 MTU / 128 片 / 32MiB / 强制 CRC）。
func DefaultConfig() Config {
	return Config{
		MTU:             MTU,
		MaxFragments:    DefaultMaxFragments,
		MaxMessageSize:  DefaultMaxMessageSize,
		MaxSessions:     DefaultMaxSessions,
		MaxMemoryBytes:  DefaultMemoryLimit,
		TTL:             0,
		RequireChecksum: true,
	}
}

// normalize 补齐非法/零值数值边界。布尔字段 RequireChecksum 原样保留。
func (c Config) normalize() Config {
	d := DefaultConfig()
	if c.MTU <= 0 {
		c.MTU = d.MTU
	}
	if c.MaxFragments <= 0 {
		c.MaxFragments = d.MaxFragments
	}
	if c.MaxMessageSize <= 0 {
		c.MaxMessageSize = c.MaxFragments * c.MTU
	}
	if c.MaxSessions <= 0 {
		c.MaxSessions = d.MaxSessions
	}
	if c.MaxMemoryBytes <= 0 {
		c.MaxMemoryBytes = d.MaxMemoryBytes
	}
	return c
}
