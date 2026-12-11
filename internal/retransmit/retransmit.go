// Package retransmit 管理重传队列与超时估算。
package retransmit

// Seg 是一个待确认段。
type Seg struct {
	Seq    int
	SentAt int
	Tries  int
}

// RTO 按平滑 RTT 与偏差估算超时。
func RTO(srtt, rttvar int) int {
	if srtt <= 0 {
		return 0
	}
	if rttvar < 0 {
		rttvar = 0
	}
	return srtt + 4*rttvar
}

// Due 返回已超时需重传的序号。
func Due(segs []Seg, now, rto int) []int {
	var out []int
	for _, s := range segs {
		if now-s.SentAt >= rto {
			out = append(out, s.Seq)
		}
	}
	return out
}

// Backoff 重传后退避，返回新的超时。
func Backoff(rto int) int {
	if rto <= 0 {
		return 1
	}
	return rto * 2
}
