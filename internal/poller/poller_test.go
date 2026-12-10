package poller

import "testing"

func TestDispatch(t *testing.T) {
	evs := []Event{{FD: 1, Bytes: 100}, {FD: 2, Bytes: 10}}
	if got := Dispatch(evs, Level, 100); len(got) != 2 {
		t.Fatalf("水平触发应每次派发：%d", len(got))
	}
	if got := Dispatch(evs, Edge, 50); len(got) != 1 || got[0].FD != 1 {
		t.Fatalf("边沿触发只派发新数据：%v", got)
	}
	if !Drained(Event{Bytes: 10}, 10) {
		t.Fatal("读满应判空")
	}
	if Drained(Event{Bytes: 10}, 5) {
		t.Fatal("未读满不应判空")
	}
}
