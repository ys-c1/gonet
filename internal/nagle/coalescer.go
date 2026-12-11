package nagle

import (
	"sync"

	"gonet/internal/model"
)

// Coalescer 合并小包并做字节守恒统计。
// 字节在入口计数，合并只改变报文数，不改变字节数：
// Bytes() 恒等于 已发出字节 + 缓冲中字节。
type Coalescer struct {
	mu   sync.Mutex
	mss  int
	buf  int   // 缓冲中未发出的字节
	pkts int64 // 已发出的报文数
	in   int64 // 累计接收字节
}

// NewCoalescer 建合并器，mss 为合并阈值（报文上限）。
func NewCoalescer(mss int) (*Coalescer, error) {
	if mss <= 0 {
		return nil, model.ErrBadOption
	}
	return &Coalescer{mss: mss}, nil
}

// Send 送入一个 size 字节的小包；缓冲凑满 mss 即发出一个报文。
func (c *Coalescer) Send(size int) {
	if size <= 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.in += int64(size)
	for size > 0 {
		room := c.mss - c.buf
		if size < room {
			c.buf += size
			return
		}
		// 填满当前报文并发出；恰好填满（size == room）也立即发出。
		c.buf = 0
		c.pkts++
		size -= room
	}
}

// Flush 把缓冲中不足一个报文的剩余字节发出。
func (c *Coalescer) Flush() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.buf > 0 {
		c.buf = 0
		c.pkts++
	}
}

// Stats 返回累计接收字节、已发出报文数、缓冲中字节。
// 守恒口径：bytes == 已发出字节 + buffered。
func (c *Coalescer) Stats() (bytes int64, packets int64, buffered int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.in, c.pkts, c.buf
}

// SentBytes 返回已发出字节（不含缓冲）。
func (c *Coalescer) SentBytes() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.in - int64(c.buf)
}
