package ordering

import "testing"

func TestOrdering(t *testing.T) {
	evs := []Event{{Seq: 1, Partition: 0}, {Seq: 2, Partition: 0}, {Seq: 3, Partition: 1}}
	if !PerPartitionOK(evs) {
		t.Fatal("应有序")
	}
	bad := append([]Event(nil), evs...)
	bad[1].Seq = 0
	if OutOfOrder(bad) != 1 {
		t.Fatalf("应发现 1 次乱序：%d", OutOfOrder(bad))
	}
	if got := Gaps([]Event{{Seq: 1, Partition: 0}, {Seq: 4, Partition: 0}}, 0); got != 2 {
		t.Fatalf("缺失应为 2：%d", got)
	}
}
