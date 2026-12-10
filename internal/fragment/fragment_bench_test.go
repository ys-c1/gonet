package fragment

import (
	"testing"
)

// BenchmarkReassemble100 是题目基线场景的基准：100 条 1500-MTU 报文、
// 固定乱序排列，每次迭代新建 Reassembler 并喂完全部分片。
// 验收脚本用 -bench=BenchmarkReassemble100 取 ns/op 与 allocs/op。
func BenchmarkReassemble100(b *testing.B) {
	msgs := happyScene100(b)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		r := New()
		for _, m := range msgs {
			for _, p := range m.packets {
				msg, err := r.Accept(p)
				if err != nil {
					b.Fatalf("bench 场景出现错误：%v", err)
				}
				_ = msg
			}
		}
	}
}

// BenchmarkAssemblePacketsOOO 测量无状态乱序重组路径（含排序与 CRC）。
func BenchmarkAssemblePacketsOOO(b *testing.B) {
	msgs := happyScene100(b)
	var all [][]Packet
	for _, m := range msgs {
		all = append(all, m.packets)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for _, ps := range all {
			out, err := AssemblePackets(ps)
			if err != nil {
				b.Fatalf("AssemblePackets: %v", err)
			}
			_ = out
		}
	}
}

// BenchmarkMaxFragmentMessage 测量“分片数=最大边界 128”单报文的重组成本。
func BenchmarkMaxFragmentMessage(b *testing.B) {
	payload := patternPayload(42, DefaultMaxFragments*MTU)
	dfs, err := SplitPayload(payload, MTU)
	if err != nil {
		b.Fatal(err)
	}
	ps := PacketsFromDataFrags(1, len(payload), dfs)
	shufflePackets(ps, 4242)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		r := New()
		var msg *Message
		for _, p := range ps {
			m, err := r.Accept(p)
			if err != nil {
				b.Fatal(err)
			}
			if m != nil {
				msg = m
			}
		}
		if msg == nil {
			b.Fatal("未完成重组")
		}
	}
}
