package cgroup

import (
	"testing"

	"gonet/internal/model"
)

func TestCheck(t *testing.T) {
	l := Limit{MemoryMB: 128, CPUCores: 1.5}
	if over, dim := Check(l, Usage{MemoryMB: 100, CPUShare: 1}); over {
		t.Fatalf("不应超限：%s", dim)
	}
	if over, dim := Check(l, Usage{MemoryMB: 200}); !over || dim != "memory" {
		t.Fatalf("应超内存：%v %s", over, dim)
	}
	if over, dim := Check(l, Usage{CPUShare: 2}); !over || dim != "cpu" {
		t.Fatalf("应超 CPU：%v %s", over, dim)
	}
	if Headroom(l, Usage{MemoryMB: 100}) != 28 {
		t.Fatalf("余量不对：%d", Headroom(l, Usage{MemoryMB: 100}))
	}
	if Valid(Limit{}) {
		t.Fatal("空限额应判非法")
	}
	_ = model.ErrBadOption
}
