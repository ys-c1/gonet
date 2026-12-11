// Package proxyproto 解析代理协议头。
package proxyproto

import "gonet/internal/model"

// maxPort 是端口上限（16 位无符号整数）。
const maxPort = 65535

// fieldCount 是 v1 文本头固定字段数：PROXY、族、源地址、目的地址、源端口、目的端口。
const fieldCount = 6

// Header 是解析结果。
type Header struct {
	Src, Dst string
	SrcPort  int
	DstPort  int
}

// Parse 解析最小可用形式 "PROXY TCP4 src dst sport dport"。
//
// 字段必须恰好 6 列且均非空；端口必须是 1..65535 的十进制数字，
// 0、负数、带符号、非数字以及任意长度的溢出值一律返回 ErrBadOption。
// 行尾允许一个 CRLF 或 LF。解析过程不分配内存，可并发调用。
func Parse(line string) (Header, error) {
	line = trimEOL(line)

	var fields [fieldCount]string
	n := 0
	start := 0
	for i := 0; i <= len(line); i++ {
		if i < len(line) && line[i] != ' ' {
			continue
		}
		// 连续空格、行首/行尾空格都会产生空列，直接判非法，
		// 避免“缺一列”被空格折叠后悄悄解析成功。
		if i == start {
			return Header{}, model.ErrBadOption
		}
		if n == fieldCount {
			return Header{}, model.ErrBadOption
		}
		fields[n] = line[start:i]
		n++
		start = i + 1
	}
	if n != fieldCount || fields[0] != "PROXY" {
		return Header{}, model.ErrBadOption
	}

	sport, ok := parsePort(fields[4])
	if !ok {
		return Header{}, model.ErrBadOption
	}
	dport, ok := parsePort(fields[5])
	if !ok {
		return Header{}, model.ErrBadOption
	}

	return Header{
		Src:     fields[2],
		Dst:     fields[3],
		SrcPort: sport,
		DstPort: dport,
	}, nil
}

// trimEOL 去掉行尾的 CRLF、LF 或 CR。
func trimEOL(s string) string {
	if len(s) > 0 && s[len(s)-1] == '\n' {
		s = s[:len(s)-1]
	}
	if len(s) > 0 && s[len(s)-1] == '\r' {
		s = s[:len(s)-1]
	}
	return s
}

// parsePort 解析十进制端口。只接受纯数字，值域为 1..65535。
// 累计过程中一旦超过上限立即失败，任意长度的输入都不会溢出 int。
func parsePort(s string) (int, bool) {
	if s == "" {
		return 0, false
	}
	n := 0
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c < '0' || c > '9' {
			return 0, false
		}
		n = n*10 + int(c-'0')
		if n > maxPort {
			return 0, false
		}
	}
	if n == 0 {
		return 0, false
	}
	return n, true
}
