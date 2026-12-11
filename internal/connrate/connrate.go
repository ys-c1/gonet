// Package connrate 做连接速率限制。
package connrate

import "gonet/internal/model"

// Bucket 是令牌桶。
type Bucket struct {
	Rate  int
	Burst int
	Toks  int
}

// New 建桶。
func New(rate, burst int) (*Bucket, error) {
	if rate <= 0 || burst <= 0 {
		return nil, model.ErrBadOption
	}
	return &Bucket{Rate: rate, Burst: burst, Toks: burst}, nil
}

// Allow 判断能否新建连接。
func (b *Bucket) Allow() bool {
	if b.Toks <= 0 {
		return false
	}
	b.Toks--
	return true
}

// Refill 补充令牌。
func (b *Bucket) Refill() {
	b.Toks += b.Rate
	if b.Toks > b.Burst {
		b.Toks = b.Burst
	}
}

// RejectRate 返回拒绝比例。
func RejectRate(total, rejected int) float64 {
	if total <= 0 {
		return 0
	}
	return float64(rejected) / float64(total)
}
