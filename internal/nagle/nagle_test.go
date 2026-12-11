package nagle

import "testing"

func TestCanSend(t *testing.T) {
	if !CanSend(State{Unacked: 0, Pending: 10}, 1460) {
		t.Fatal("无未确认应立即发")
	}
	if CanSend(State{Unacked: 1, Pending: 10}, 1460) {
		t.Fatal("有未确认且包小应等待")
	}
	if !CanSend(State{Unacked: 1, Pending: 2000}, 1460) {
		t.Fatal("待发足够大应发送")
	}
	if Wait(State{Unacked: 1, Pending: 10}, 1460, 40) != 40 {
		t.Fatal("应等待 40ms")
	}
	if Merged([]int{100, 100, 100}, 1460) != 0 {
		t.Fatal("小包应合并没有额外包")
	}
}
