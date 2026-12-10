package imagecache

import (
	"fmt"
	"runtime"
	"testing"
)

// 稳态抖动下常驻堆内存必须有界（受 maxItems 约束，不随操作次数增长）。
func TestMemoryBoundedUnderChurn(t *testing.T) {
	const capBytes = int64(32 << 20) // 32MB 字节容量
	const maxItems = 4096
	c := NewWithLimit(capBytes, maxItems)

	var m0, m1 runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&m0)

	for i := 0; i < 2_000_000; i++ {
		d := fmt.Sprintf("layer-%d", i%20000)
		if _, ok := c.Get(d); !ok {
			c.Put(Layer{Digest: d, Size: int64(1 + i%8192)})
		}
	}
	runtime.GC()
	runtime.ReadMemStats(&m1)

	heapMB := float64(m1.HeapAlloc-m0.HeapAlloc) / (1 << 20)
	t.Logf("稳态常驻堆增量 %.2f MB（条目上限 %d，实际条目 %d）", heapMB, maxItems, c.Len())
	if c.Len() != maxItems {
		t.Fatalf("条目应收敛在上限 %d，实际 %d", maxItems, c.Len())
	}
	// 4096 条元数据理论上 <2MB，给 GC/碎片留余量，硬上界 16MB（256MB 预算的 1/16）。
	if m1.HeapAlloc-m0.HeapAlloc > 16<<20 {
		t.Fatalf("常驻堆内存无界增长：%.2f MB", heapMB)
	}
	if c.Used() > capBytes {
		t.Fatalf("超容：used=%d cap=%d", c.Used(), capBytes)
	}
}
