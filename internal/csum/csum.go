// Package csum 计算并校验报文校验和。
//
// 校验和采用 RFC 1071 的 16 位反码和：把报文按大端两字节切成 16 位字，
// 奇数长度时最后一个字节按高 8 位补齐，做反码（循环进位）累加后取反。
//
// Sum 与 SumParallel 对任意长度（含 0、奇数长度）都返回同一结果，且该结果
// 与不溢出的朴素实现逐位一致；内部用 64 位独立累加器加进位计数，避免旧实现
// 中 uint32 累加在长报文上回绕导致的错误校验。
package csum

import (
	"encoding/binary"
	"math/bits"
	"runtime"
	"sync"
)

const (
	// parallelThreshold 以下的数据不值得起 goroutine，直接串行计算。
	parallelThreshold = 64 << 10
	// maxWorkers 限制并行度：串行已远超吞吐目标，并行只作为可选加速，
	// 默认最多 4 条，避免在核多的机器上把 CPU 占用推高。
	maxWorkers = 4
)

// Sum 返回 16 位反码和。
func Sum(data []byte) uint16 {
	return ^uint16(sumFolded(data))
}

// SumParallel 与 Sum 结果完全相同，但可把数据切成偶数边界的块并行累加。
// workers <= 0 时取 GOMAXPROCS（上限 maxWorkers）；数据较小时自动退回串行。
// 结果与 workers 取值无关，可安全并发调用。
func SumParallel(data []byte, workers int) uint16 {
	n := len(data)
	if workers <= 0 {
		workers = runtime.GOMAXPROCS(0)
		if workers > maxWorkers {
			workers = maxWorkers
		}
	}
	if workers <= 1 || n < parallelThreshold {
		return Sum(data)
	}

	// 每块起点必须是偶数，保证块内 16 位字与整包对齐。
	step := n / workers
	step &^= 1
	if step == 0 {
		return Sum(data)
	}

	parts := make([]uint64, workers)
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		lo := w * step
		hi := lo + step
		if w == workers-1 {
			hi = n
		}
		wg.Add(1)
		go func(idx, lo, hi int) {
			defer wg.Done()
			parts[idx] = sumFolded(data[lo:hi])
		}(w, lo, hi)
	}
	wg.Wait()

	var total uint64
	for _, p := range parts {
		total = fold(total + p)
	}
	return ^uint16(fold(total))
}

// Verify 校验和是否匹配。
func Verify(data []byte, want uint16) bool { return Sum(data) == want }

// VerifyParallel 与 Verify 语义相同，只是并行计算校验和。
func VerifyParallel(data []byte, want uint16, workers int) bool {
	return SumParallel(data, workers) == want
}

// Corrupt 翻转一个比特用于验证。
func Corrupt(data []byte, pos int) []byte {
	out := append([]byte(nil), data...)
	if pos >= 0 && pos < len(out) {
		out[pos] ^= 0x01
	}
	return out
}

// sumFolded 返回整个切片的 16 位反码和的折叠值（未取反），值在 [0, 0xffff]。
// 返回值的折叠约定与朴素实现一致：总和为正且模 65535 为 0 时返回 0xffff，
// 总和恰为 0 时返回 0。这样并行分块再合并才能与串行逐位一致。
func sumFolded(data []byte) uint64 {
	n := len(data)
	var a, b, c, d, carry uint64
	i := 0

	// 主循环一次吞 32 字节，4 条独立累加链；每条链用 Add64 记下进位，
	// 使任意长的报文都不会在 uint64 上静默回绕。
	for ; i+32 <= n; i += 32 {
		var k1, k2, k3, k4 uint64
		a, k1 = bits.Add64(a, binary.BigEndian.Uint64(data[i:]), 0)
		b, k2 = bits.Add64(b, binary.BigEndian.Uint64(data[i+8:]), 0)
		c, k3 = bits.Add64(c, binary.BigEndian.Uint64(data[i+16:]), 0)
		d, k4 = bits.Add64(d, binary.BigEndian.Uint64(data[i+24:]), 0)
		carry += k1 + k2 + k3 + k4
	}

	// 余下的 8 字节整字继续累加到 a。
	for ; i+8 <= n; i += 8 {
		var k uint64
		a, k = bits.Add64(a, binary.BigEndian.Uint64(data[i:]), 0)
		carry += k
	}

	s := fold(a) + fold(b) + fold(c) + fold(d) + fold(carry)

	// 尾部不足 8 字节：先按 16 位字累加，必要时补最后一个字节的高 8 位。
	// 此处 i 已按 2 字节对齐（32、8 都是偶数），奇数长度只剩最后 1 字节走补位分支。
	for ; i+2 <= n; i += 2 {
		s += uint64(data[i])<<8 | uint64(data[i+1])
	}
	if i < n {
		s += uint64(data[i]) << 8
	}
	return fold(s)
}

// fold 做反码（循环进位）折叠，返回 [0, 0xffff] 内与 s 模 65535 同余的值。
func fold(s uint64) uint64 {
	for s > 0xffff {
		s = (s & 0xffff) + (s >> 16)
	}
	return s
}
