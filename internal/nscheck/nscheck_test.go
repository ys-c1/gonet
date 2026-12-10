package nscheck

import "testing"

func TestIsolated(t *testing.T) {
	a := Namespace{PID: "1", Net: "2", Mount: "3", UTS: "4"}
	b := Namespace{PID: "5", Net: "6", Mount: "7", UTS: "8"}
	if !Isolated(a, b) {
		t.Fatal("应完全隔离")
	}
	c := Namespace{PID: "1", Net: "6", Mount: "7", UTS: "8"}
	if Isolated(a, c) {
		t.Fatal("共享 pid 不应判隔离")
	}
	if got := Shared(a, c); len(got) != 1 || got[0] != "pid" {
		t.Fatalf("共享维度不对：%v", got)
	}
}
