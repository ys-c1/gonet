// Package fragment 做报文分片与重组。
package fragment

import "gonet/internal/model"

// Frag 是一个分片。
type Frag struct {
	ID    int
	Off   int
	Len   int
	Last  bool
}

// Split 按 mtu 切分载荷。
func Split(total, mtu int) ([]Frag, error) {
	if total <= 0 || mtu <= 0 {
		return nil, model.ErrBadOption
	}
	var out []Frag
	off := 0
	id := 1
	for off < total {
		n := mtu
		if off+n > total {
			n = total - off
		}
		out = append(out, Frag{ID: id, Off: off, Len: n, Last: off+n == total})
		off += n
		id++
	}
	return out, nil
}

// Reassemble 校验分片完整并返回总长。
func Reassemble(fs []Frag) (int, error) {
	if len(fs) == 0 {
		return 0, model.ErrBadOption
	}
	total := 0
	next := 0
	for _, f := range fs {
		if f.Off != next || f.Len <= 0 {
			return 0, model.ErrConflict
		}
		next += f.Len
		total += f.Len
	}
	if !fs[len(fs)-1].Last {
		return 0, model.ErrConflict
	}
	return total, nil
}
