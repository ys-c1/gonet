package retention

import (
	"errors"
	"math"
	"sync"
	"testing"
	"time"

	"gonet/internal/model"
)

func TestExpired(t *testing.T) {
	segs := []Segment{{Base: 0, Size: 100, Age: 10}, {Base: 1, Size: 100, Age: 1}, {Base: 2, Size: 100, Age: 1}}
	idx := Expired(segs, 5, 0)
	if len(idx) != 1 || idx[0] != 0 {
		t.Fatalf("按时间应删第 1 段：%v", idx)
	}
	idx2 := Expired(segs, 0, 150)
	if len(idx2) != 2 || Freed(segs, idx2) != 200 {
		t.Fatalf("按大小应删两段：%v %d", idx2, Freed(segs, idx2))
	}
	if len(Expired(nil, 5, 5)) != 0 {
		t.Fatal("空集合应无结果")
	}
}

func TestExpiredOnlyOldestPrefix(t *testing.T) {
	segs := []Segment{
		{Base: 0, Size: 10, Age: 10},
		{Base: 1, Size: 10, Age: 1},
		{Base: 2, Size: 10, Age: 10},
	}
	if idx := Expired(segs, 5, 0); len(idx) != 1 || idx[0] != 0 {
		t.Fatalf("过期段后紧跟未过期段时不得跳删：%v", idx)
	}
	// 边界：恰好等于 maxAge 不算过期。
	if idx := Expired([]Segment{{Age: 5}, {Age: 5}}, 5, 0); len(idx) != 0 {
		t.Fatalf("等于保留边界不应删除：%v", idx)
	}
	if idx := Expired([]Segment{{Age: 6}}, 5, 0); len(idx) != 1 {
		t.Fatalf("超过保留边界应删除：%v", idx)
	}
	// 0 阈值分别表示关闭对应策略。
	if idx := Expired(segs, 0, 0); len(idx) != 0 {
		t.Fatalf("无阈值不应删除：%v", idx)
	}
}

func TestExpiredPinned(t *testing.T) {
	segs := []Segment{
		{Base: 0, Size: 10, Age: 10},
		{Base: 1, Size: 10, Age: 10},
		{Base: 2, Size: 10, Age: 10},
	}
	if idx := ExpiredPinned(segs, 5, 0, []int{1}); len(idx) != 1 || idx[0] != 0 {
		t.Fatalf("在读段及其后续都不得删除：%v", idx)
	}
	if idx := ExpiredPinned(segs, 5, 0, []int{0, 0, 9}); len(idx) != 0 {
		t.Fatalf("重复/不存在的 Pin 不应干扰：%v", idx)
	}
}

func TestFreedDedupAndBounds(t *testing.T) {
	segs := []Segment{{Base: 0, Size: 10}, {Base: 1, Size: 20}}
	idx := []int{0, 0, 1, 1, -1, 5, -100}
	if got := Freed(segs, idx); got != 30 {
		t.Fatalf("重复/越界下标应只计一次有效段：%d", got)
	}
	if got := Freed(segs, nil); got != 0 {
		t.Fatalf("空下标应释放 0：%d", got)
	}
}

func TestCleanerDeclaration(t *testing.T) {
	c := NewCleaner([]Segment{{Base: 0, Size: 10, Age: 10}, {Base: 1, Size: 10, Age: 1}, {Base: 2, Size: 10, Age: 10}})
	rep := c.Cleanup(5, 0, 0)
	if rep.Deleted != 1 || rep.FreedBytes != 10 || !rep.Complete {
		t.Fatalf("只应删除最旧一条过期段：%+v", rep)
	}
	if len(c.Segments()) != 2 {
		t.Fatalf("删除后应剩 2 段：%v", c.Segments())
	}
}

func TestCleanerProtectsReaders(t *testing.T) {
	segs := make([]Segment, 100)
	for i := range segs {
		segs[i] = Segment{Base: i, Size: 100, Age: 10}
	}
	c := NewCleaner(segs)
	if err := c.Pin(40); err != nil {
		t.Fatalf("Pin: %v", err)
	}
	rep := c.Cleanup(5, 0, 0)
	if rep.Deleted != 40 || rep.FreedBytes != 4000 {
		t.Fatalf("应停在第一个在读段之前：%+v", rep)
	}
	if !rep.BlockedByReaders || !rep.Complete {
		t.Fatalf("应标记为被读阻塞：%+v", rep)
	}
	if rep.ReclaimRatio != 1 {
		t.Fatalf("可回收部分应全部回收，实际回收率 %v", rep.ReclaimRatio)
	}
	got := c.Segments()
	if len(got) != 60 || got[0].Base != 40 {
		t.Fatalf("在读段不得删除：len=%d first=%d", len(got), got[0].Base)
	}
	if err := c.Unpin(40); err != nil {
		t.Fatalf("Unpin: %v", err)
	}
	rep2 := c.Cleanup(5, 0, 0)
	if rep2.Deleted != 60 || rep2.FreedBytes != 6000 {
		t.Fatalf("解 Pin 后应清理剩余过期段：%+v", rep2)
	}
	if s := c.Stats(); s.FreedSegments != 100 || s.FreedBytes != 10000 || s.RemainingSegments != 0 || s.RemainingBytes != 0 {
		t.Fatalf("累计统计错误：%+v", s)
	}
}

func TestCleanerMultipleReaders(t *testing.T) {
	c := NewCleaner([]Segment{{Base: 0, Size: 10, Age: 10}, {Base: 1, Size: 10, Age: 10}})
	if err := c.Pin(0); err != nil {
		t.Fatal(err)
	}
	if err := c.Pin(0); err != nil {
		t.Fatal(err)
	}
	if err := c.Unpin(0); err != nil {
		t.Fatal(err)
	}
	if rep := c.Cleanup(5, 0, 0); rep.Deleted != 0 {
		t.Fatalf("仍有一次读引用时不得删除：%+v", rep)
	}
	if got := c.PinnedBases(); len(got) != 1 || got[0] != 0 {
		t.Fatalf("Pin 集合错误：%v", got)
	}
	if err := c.Unpin(0); err != nil {
		t.Fatal(err)
	}
	if err := c.Unpin(0); !errors.Is(err, model.ErrNotFound) {
		t.Fatalf("多余 Unpin 应返回 ErrNotFound：%v", err)
	}
	if err := c.Pin(-1); !errors.Is(err, model.ErrNotFound) {
		t.Fatalf("Pin 不存在的段应返回 ErrNotFound：%v", err)
	}
}

func TestCleanerSizeRetention(t *testing.T) {
	segs := make([]Segment, 10)
	for i := range segs {
		segs[i] = Segment{Base: i, Size: 100}
	}
	c := NewCleaner(segs)
	// 保留边界是“总字节不超过 maxBytes”，删到恰好等于边界为止。
	rep := c.Cleanup(0, 400, 0)
	if rep.Deleted != 6 || rep.FreedBytes != 600 {
		t.Fatalf("按大小应删到 400 字节为止：%+v", rep)
	}
	if s := c.Stats(); s.RemainingBytes != 400 || s.RemainingSegments != 4 {
		t.Fatalf("剩余统计错误：%+v", s)
	}
}

func TestCleanerBudgetBounded(t *testing.T) {
	segs := make([]Segment, 10000)
	for i := range segs {
		segs[i] = Segment{Base: i, Size: 1, Age: 100}
	}
	c := NewCleaner(segs)
	rep := c.Cleanup(5, 0, time.Nanosecond)
	if rep.Complete {
		t.Fatalf("极小预算下应允许分多次完成：%+v", rep)
	}
	if rep.Elapsed > MaxCleanupLatency {
		t.Fatalf("单次清理超过硬上限：%v", rep.Elapsed)
	}
	for i := 0; i < 100 && !rep.Complete; i++ {
		rep2 := c.Cleanup(5, 0, time.Nanosecond)
		if rep2.Deleted < 0 {
			t.Fatalf("删除数不得为负：%+v", rep2)
		}
		if rep2.FreedBytes < 0 {
			t.Fatalf("释放字节不得为负：%+v", rep2)
		}
		rep.Complete = rep2.Complete
	}
	if s := c.Stats(); s.FreedBytes+s.RemainingBytes != 10000 {
		t.Fatalf("多次清理后字节统计应守恒：%+v", s)
	}
	// 默认/过大预算被收敛到硬上限。
	if got := clampBudget(0); got != MaxCleanupLatency {
		t.Fatalf("0 预算应收敛到上限：%v", got)
	}
	if got := clampBudget(time.Hour); got != MaxCleanupLatency {
		t.Fatalf("超长预算应收敛到上限：%v", got)
	}
}

func TestCleanerConcurrentCounts(t *testing.T) {
	const n = 5000
	segs := make([]Segment, n)
	for i := range segs {
		segs[i] = Segment{Base: i, Size: int64(i%7 + 1), Age: 3}
	}
	c := NewCleaner(segs)
	var want int64
	for _, s := range segs {
		want += s.Size
	}

	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for k := 0; k < 20; k++ {
				c.Cleanup(1, 0, 50*time.Microsecond)
			}
		}()
	}
	// 同时有读者反复 Pin/Unpin 尚未删除的段。Pin 失败意味着该段已被清理，
	// 属于正常竞争结果。
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(seed int) {
			defer wg.Done()
			base := seed * 37
			for k := 0; k < 200; k++ {
				base = (base + 13) % n
				if err := c.Pin(base); err == nil {
					time.Sleep(time.Microsecond)
					if err := c.Unpin(base); err != nil {
						t.Errorf("Unpin 应成功：%v", err)
					}
				}
			}
		}(g)
	}
	wg.Wait()

	s := c.Stats()
	if s.FreedBytes+s.RemainingBytes != want {
		t.Fatalf("并发清理重复计数：freed=%d remaining=%d want=%d", s.FreedBytes, s.RemainingBytes, want)
	}
	if s.FreedSegments+int64(s.RemainingSegments) != n {
		t.Fatalf("并发清理段数不守恒：%+v", s)
	}
	if len(s.PinnedBases) != 0 {
		t.Fatalf("所有读者退出后不应残留 Pin：%v", s.PinnedBases)
	}
	if s.Cleanups != 8*20 {
		t.Fatalf("清理次数统计错误：%d", s.Cleanups)
	}
}

func TestCleanerLongRunBoundary(t *testing.T) {
	c := NewCleaner(nil)
	base := 0
	for iter := 0; iter < 200; iter++ {
		batch := make([]Segment, 32)
		for i := range batch {
			batch[i] = Segment{Base: base + i, Size: 8, Age: 0}
			base++
		}
		c.Append(batch)
		c.AdvanceAge(1)
		if iter%5 == 0 {
			// 偶发 Pin 一个当前队首，验证长期运行不会越过在读段。
			if segs := c.Segments(); len(segs) > 0 {
				_ = c.Pin(segs[0].Base)
			}
			// 在读段挡住队首时，其后的过期段也不得被跳删；下一个周期解 Pin，
			// 保证最终仍能全部回收。
			for _, b := range c.PinnedBases() {
				if err := c.Unpin(b); err != nil {
					t.Fatalf("Unpin(%d): %v", b, err)
				}
			}
		}
		c.Cleanup(3, 0, 0)
	}
	// 最后一批的 Age 仍等于保留边界，需用容量策略将其清掉。
	c.Cleanup(0, 1, 0)
	s := c.Stats()
	if s.RemainingSegments != 0 || s.FreedSegments != int64(base) || s.FreedBytes != int64(base)*8 {
		t.Fatalf("长期运行后统计错误：%+v (want segs=%d bytes=%d)", s, base, int64(base)*8)
	}
	if cap(c.all)-c.head > 4*cleanupBatch {
		t.Fatalf("底层数组未压缩，长期运行会无限增长：cap=%d head=%d", cap(c.all), c.head)
	}
}

func TestCleanerOverflowSaturation(t *testing.T) {
	c := NewCleaner([]Segment{{Base: 0, Size: math.MaxInt64}, {Base: 1, Size: math.MaxInt64}})
	if s := c.Stats(); s.RemainingBytes != math.MaxInt64 {
		t.Fatalf("总字节应饱和而非溢出：%+v", s)
	}
	c.AdvanceAge(math.MaxInt32 - 1)
	c.AdvanceAge(math.MaxInt32 - 1)
	if s := c.Segments(); s[0].Age != math.MaxInt32 {
		t.Fatalf("Age 应饱和而非溢出：%d", s[0].Age)
	}
	rep := c.Cleanup(1, 0, 0)
	if rep.FreedBytes < 0 || c.Stats().RemainingBytes < 0 {
		t.Fatalf("饱和运算不得产生负数：%+v", rep)
	}
}
