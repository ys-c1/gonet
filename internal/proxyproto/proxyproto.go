// Package proxyproto 解析代理协议头。
package proxyproto

import "gonet/internal/model"

// Header 是解析结果。
type Header struct {
	Src, Dst string
	SrcPort  int
	DstPort  int
}

// Parse 解析最小可用形式 "PROXY TCP4 src dst sport dport"。
func Parse(line string) (Header, error) {
	var h Header
	fields := split(line)
	if len(fields) != 6 || fields[0] != "PROXY" {
		return h, model.ErrBadOption
	}
	h.Src = fields[2]
	h.Dst = fields[3]
	p1, ok1 := atoi(fields[4])
	p2, ok2 := atoi(fields[5])
	if !ok1 || !ok2 || p1 <= 0 || p2 <= 0 || p1 > 65535 || p2 > 65535 {
		return h, model.ErrBadOption
	}
	h.SrcPort, h.DstPort = p1, p2
	return h, nil
}

func split(s string) []string {
	var out []string
	cur := ""
	for _, c := range s {
		if c == ' ' {
			if cur != "" {
				out = append(out, cur)
				cur = ""
			}
			continue
		}
		cur += string(c)
	}
	if cur != "" {
		out = append(out, cur)
	}
	return out
}

func atoi(s string) (int, bool) {
	if s == "" {
		return 0, false
	}
	n := 0
	for _, c := range s {
		if c < '0' || c > '9' {
			return 0, false
		}
		n = n*10 + int(c-'0')
	}
	return n, true
}
