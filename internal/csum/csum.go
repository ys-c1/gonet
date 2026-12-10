// Package csum 计算并校验报文校验和。
package csum

// Sum 返回 16 位反码和。
func Sum(data []byte) uint16 {
	var s uint32
	for i := 0; i+1 < len(data); i += 2 {
		s += uint32(data[i])<<8 | uint32(data[i+1])
	}
	if len(data)%2 == 1 {
		s += uint32(data[len(data)-1]) << 8
	}
	for s>>16 != 0 {
		s = (s & 0xffff) + (s >> 16)
	}
	return ^uint16(s)
}

// Verify 校验和是否匹配。
func Verify(data []byte, want uint16) bool { return Sum(data) == want }

// Corrupt 翻转一个比特用于验证。
func Corrupt(data []byte, pos int) []byte {
	out := append([]byte(nil), data...)
	if pos >= 0 && pos < len(out) {
		out[pos] ^= 0x01
	}
	return out
}
