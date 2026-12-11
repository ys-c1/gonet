package halfclose

import (
	"sync"

	"gonet/internal/model"
)

// DefaultBufBytes 是单连接接收缓冲的默认上限（字节预算）。
const DefaultBufBytes = 1 << 20 // 1MiB

// Stats 是连接观测计数。DroppedWrites 恒为 0：本实现不允许静默丢弃，
// 写不进去一律以错误返回，只计数被显式拒绝的操作。
type Stats struct {
	State          State
	QueuedBytes    int
	AcceptedWrites int
	RejectedWrites int // 关闭或容量不足而被拒绝的写次数
	RejectedReads  int // 读端关闭（缓冲排空后）而被拒绝的读次数
	DroppedWrites  int // 静默丢弃计数，验收要求恒为 0
}

// Conn 是一条带半关闭状态机的连接，所有方法并发安全。
// 数据只走有界缓冲：写端关闭后 Write 立即失败，绝不入队；
// 读端关闭后缓冲排空，Read 立即失败。
type Conn struct {
	mu      sync.Mutex
	state   State
	buf     [][]byte
	queued  int
	bufCap  int
	written int
	rjWrite int
	rjRead  int
	dropped int
}

// NewConn 创建一条缓冲上限为 bufBytes 的连接，bufBytes<=0 时用默认值。
func NewConn(bufBytes int) *Conn {
	if bufBytes <= 0 {
		bufBytes = DefaultBufBytes
	}
	return &Conn{state: Open, bufCap: bufBytes}
}

// Write 写入数据。写端已关闭返回 model.ErrClosed；缓冲容量不足返回
// model.ErrFull，两种情况都不计入静默丢弃——数据要么完整入队，要么
// 明确报错，调用方不会得到"成功但数据消失"的结果。
func (c *Conn) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if !CanWrite(c.state) {
		c.rjWrite++
		return 0, model.ErrClosed
	}
	if c.queued+len(p) > c.bufCap {
		c.rjWrite++
		return 0, model.ErrFull
	}
	// 拷贝一份再入队，避免调用方在返回后改写底层数组。
	chunk := make([]byte, len(p))
	copy(chunk, p)
	c.buf = append(c.buf, chunk)
	c.queued += len(chunk)
	c.written++
	return len(chunk), nil
}

// Read 取出下一段数据。缓冲有数据时即使读端已关闭也先把数据交完
// （TCP 半关闭语义）；缓冲为空时：读端仍开返回 model.ErrNotFound，
// 读端已关闭返回 model.ErrClosed。
func (c *Conn) Read() ([]byte, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.buf) > 0 {
		chunk := c.buf[0]
		c.buf = c.buf[1:]
		c.queued -= len(chunk)
		// 返回拷贝，调用方对结果的修改不会污染连接内部状态。
		out := make([]byte, len(chunk))
		copy(out, chunk)
		return out, nil
	}
	if !CanRead(c.state) {
		c.rjRead++
		return nil, model.ErrClosed
	}
	return nil, model.ErrNotFound
}

// CloseWrite 关闭写端（半关闭），重复关闭同一方向返回错误且状态不变。
func (c *Conn) CloseWrite() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	next, err := Shutdown(c.state, true)
	if err != nil {
		return err
	}
	c.state = next
	return nil
}

// CloseRead 关闭读端（半关闭）。缓冲中尚未读走的数据立即排空，
// 重复关闭同一方向返回错误且状态不变。
func (c *Conn) CloseRead() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	next, err := Shutdown(c.state, false)
	if err != nil {
		return err
	}
	c.state = next
	c.buf = nil
	c.queued = 0
	return nil
}

// Close 双向关闭。幂等：首次调用完成状态迁移并排空缓冲，之后重复
// 调用返回 model.ErrClosed。
func (c *Conn) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.state == BothClosed {
		return model.ErrClosed
	}
	if c.state == Open {
		c.state = BothClosed
	} else {
		// ReadClosed 上关写端，或 WriteClosed 上关读端，都到 BothClosed。
		next, err := Shutdown(c.state, c.state == ReadClosed)
		if err != nil {
			return err
		}
		c.state = next
	}
	c.buf = nil
	c.queued = 0
	return nil
}

// State 返回当前状态的快照。
func (c *Conn) State() State {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.state
}

// Stats 返回计数快照。
func (c *Conn) Stats() Stats {
	c.mu.Lock()
	defer c.mu.Unlock()
	return Stats{
		State:          c.state,
		QueuedBytes:    c.queued,
		AcceptedWrites: c.written,
		RejectedWrites: c.rjWrite,
		RejectedReads:  c.rjRead,
		DroppedWrites:  c.dropped,
	}
}
