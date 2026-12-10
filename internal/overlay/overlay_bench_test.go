package overlay

import "testing"

// BenchmarkResolveIncident1200 是题面验收规模：三层、1200 个删除标记。
// 目标量级是单次合并远低于 50ms（实测为百微秒级）。
func BenchmarkResolveIncident1200(b *testing.B) {
	layers := incidentLayers(incidentN)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := Resolve(layers); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkResolveSortedIncident1200 额外计入排序成本，
// 供需要确定性输出的调用方评估。
func BenchmarkResolveSortedIncident1200(b *testing.B) {
	layers := incidentLayers(incidentN)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := ResolveSorted(layers); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkResolveDuplicateBoundary 覆盖同层大量重复文件/重复标记的边界。
func BenchmarkResolveDuplicateBoundary(b *testing.B) {
	layers := duplicateBoundaryLayers()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, _, err := ResolveReport(layers); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkResolveScale120k 把事故规模放大 100 倍，验证线性复杂度与内存余量；
// 不作为 50ms 验收口径，仅用于观察扩展性。
func BenchmarkResolveScale120k(b *testing.B) {
	layers := incidentLayers(120_000)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := Resolve(layers); err != nil {
			b.Fatal(err)
		}
	}
}
