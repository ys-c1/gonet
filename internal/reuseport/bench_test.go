package reuseport

import (
	"sync"
	"testing"
)

// BenchmarkAdmit 单线程建连入表（容量足够，不复用）。
func BenchmarkAdmit(b *testing.B) {
	tab, err := NewTable(DefaultCapacity, []string{"L0", "L1", "L2", "L3"})
	if err != nil {
		b.Fatal(err)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		f := Flow{SrcIP: "10.1.2.3", SrcPort: i & 0xffff, DstIP: "10.9.9.9", DstPort: 443, Proto: 6}
		if _, err := tab.Admit(f); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkAdmitParallel 多线程建连，衡量锁竞争下的吞吐。
func BenchmarkAdmitParallel(b *testing.B) {
	tab, err := NewTable(MaxCapacity, []string{"L0", "L1", "L2", "L3"})
	if err != nil {
		b.Fatal(err)
	}
	var seq uint64
	var mu sync.Mutex
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			mu.Lock()
			seq++
			n := seq
			mu.Unlock()
			f := Flow{SrcIP: "10.1.2.3", SrcPort: int(n & 0xffff), DstIP: "10.9.9.9", DstPort: 443, Proto: 6}
			if _, err := tab.Admit(f); err != nil {
				b.Fatal(err)
			}
		}
	})
}

// BenchmarkRoute 无状态路由，不占表项。
func BenchmarkRoute(b *testing.B) {
	tab, err := NewTable(16, []string{"L0", "L1", "L2", "L3"})
	if err != nil {
		b.Fatal(err)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		f := Flow{SrcIP: "10.1.2.3", SrcPort: i & 0xffff, DstIP: "10.9.9.9", DstPort: 443, Proto: 6}
		if _, ok := tab.Route(f); !ok {
			b.Fatal("无监听者")
		}
	}
}

// BenchmarkSetMembers 成员变化时的重排（表内 1 万条连接）。
func BenchmarkSetMembers(b *testing.B) {
	tab, err := NewTable(DefaultCapacity, []string{"L0", "L1", "L2"})
	if err != nil {
		b.Fatal(err)
	}
	for i := 0; i < 10000; i++ {
		f := Flow{SrcIP: "10.1.2.3", SrcPort: i, DstIP: "10.9.9.9", DstPort: 443, Proto: 6}
		if _, err := tab.Admit(f); err != nil {
			b.Fatal(err)
		}
	}
	sets := [][]string{
		{"L0", "L1", "L2", "L3"},
		{"L0", "L1", "L2"},
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := tab.SetMembers(sets[i%2]); err != nil {
			b.Fatal(err)
		}
	}
}
