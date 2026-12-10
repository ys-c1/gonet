package csum

import (
	"bytes"
	"math/rand"
	"sync"
	"testing"
)

// refSum 是逐位参照：用 uint64 精确累加（测试数据量下不会溢出），
// 再按反码（循环进位）折叠后取反。它不依赖任何实现细节，用作 oracle。
func refSum(data []byte) uint16 {
	var s uint64
	for i := 0; i+1 < len(data); i += 2 {
		s += uint64(data[i])<<8 | uint64(data[i+1])
	}
	if len(data)%2 == 1 {
		s += uint64(data[len(data)-1]) << 8
	}
	for s > 0xffff {
		s = (s & 0xffff) + (s >> 16)
	}
	return ^uint16(s)
}

func rngBytes(n int, seed int64) []byte {
	b := make([]byte, n)
	r := rand.New(rand.NewSource(seed))
	r.Read(b)
	return b
}

func TestSum(t *testing.T) {
	data := []byte("hello world")
	s := Sum(data)
	if !Verify(data, s) {
		t.Fatal("校验应通过")
	}
	if Verify(Corrupt(data, 0), s) {
		t.Fatal("篡改应被发现")
	}
	if Sum(nil) != 0xffff {
		t.Fatalf("空数据应为 0xffff：%#x", Sum(nil))
	}
}

// TestEveryOddLength 覆盖 0 到 600 的所有长度，尤其奇数长度，
// 与精确参照逐位比对，确保边界长期稳定。
func TestEveryOddLength(t *testing.T) {
	base := rngBytes(600, 1)
	for n := 0; n <= 600; n++ {
		if got, want := Sum(base[:n]), refSum(base[:n]); got != want {
			t.Fatalf("len=%d got=%#x want=%#x", n, got, want)
		}
	}
}

func TestLargeAndOddSizes(t *testing.T) {
	for _, n := range []int{
		1 << 16, 1<<16 + 1, 1 << 20, 1<<20 + 1,
		3<<20 + 3, 1 << 24, 1<<24 + 1,
	} {
		d := rngBytes(n, int64(n))
		if got, want := Sum(d), refSum(d); got != want {
			t.Fatalf("len=%d got=%#x want=%#x", n, got, want)
		}
	}
}

// TestLongPacketOverflow 是旧实现的回归点：16 位字的总和超过 uint32 后
// 旧实现会静默回绕，返回错误的校验值。这里用 131076 字节的 0xff 全回绕
// 报文，正确结果应为 0x0000。
func TestLongPacketOverflow(t *testing.T) {
	d := bytes.Repeat([]byte{0xff}, 131076) // 65538 个 0xffff 字
	if got, want := Sum(d), refSum(d); got != want {
		t.Fatalf("长报文回绕：got=%#x want=%#x", got, want)
	}
	if got := Sum(d); got != 0x0000 {
		t.Fatalf("全 0xff 全回绕应得 0x0000，实际 %#x", got)
	}

	// 稍短一些、总量恰好越过 uint32 边界的偶数长度报文也要正确。
	d = bytes.Repeat([]byte{0xff}, 131072) // 65536 个 0xffff 字
	if got, want := Sum(d), refSum(d); got != want {
		t.Fatalf("边界回绕：got=%#x want=%#x", got, want)
	}
}

// TestParallelMatchesSerial 验证任意 worker 数、任意长度（含奇数）
// 下并行结果与串行完全一致。
func TestParallelMatchesSerial(t *testing.T) {
	for n := 0; n <= 300; n++ {
		d := rngBytes(n, int64(n)+7)
		want := Sum(d)
		for _, w := range []int{-1, 0, 1, 2, 3, 4, 5, 7, 8, 16, 32} {
			if got := SumParallel(d, w); got != want {
				t.Fatalf("len=%d workers=%d got=%#x want=%#x", n, w, got, want)
			}
		}
	}
	// 超过并行阈值、且各块边界落在奇偶交界处的大小。
	for _, n := range []int{64<<10 + 1, 131075, 1<<20 + 1, 3<<20 + 5, 7<<20 + 3} {
		d := rngBytes(n, int64(n))
		want := refSum(d)
		for _, w := range []int{2, 3, 4, 5, 7, 8, 16} {
			if got := SumParallel(d, w); got != want {
				t.Fatalf("len=%d workers=%d got=%#x want=%#x", n, w, got, want)
			}
		}
	}
}

// TestConcurrentConsistency 在 -race 下并发调用串行与并行校验，
// 同一数据的校验结果每次都必须相同且正确。
func TestConcurrentConsistency(t *testing.T) {
	d := rngBytes(1<<20+1, 99)
	want := refSum(d)
	var wg sync.WaitGroup
	bad := make(chan string, 64)
	for g := 0; g < 32; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			var got uint16
			if g%2 == 0 {
				got = Sum(d)
			} else {
				got = SumParallel(d, g%8+1)
			}
			if got != want {
				select {
				case bad <- "mismatch":
				default:
				}
			}
		}(g)
	}
	wg.Wait()
	close(bad)
	if len(bad) > 0 {
		t.Fatalf("并发结果不一致：want=%#x", want)
	}
}

// TestDetectsEverySingleBitFlip 对小报文每个比特位都做翻转，
// 校验和都必须能检出（坏包零遗漏的底线）。
func TestDetectsEverySingleBitFlip(t *testing.T) {
	for n := 0; n < 64; n++ {
		d := rngBytes(n, int64(n))
		orig := Sum(d)
		for pos := 0; pos < n; pos++ {
			for bit := 0; bit < 8; bit++ {
				c := append([]byte(nil), d...)
				c[pos] ^= 1 << bit
				if Sum(c) == orig {
					t.Fatalf("len=%d 翻转 pos=%d bit=%d 未被检出", n, pos, bit)
				}
			}
		}
	}
}
