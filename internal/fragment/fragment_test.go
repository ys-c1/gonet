package fragment

import (
	"testing"

	"gonet/internal/model"
)

func TestSplitReassemble(t *testing.T) {
	fs, err := Split(100, 30)
	if err != nil {
		t.Fatal(err)
	}
	if len(fs) != 4 || !fs[3].Last {
		t.Fatalf("分片不对：%+v", fs)
	}
	if n, err := Reassemble(fs); err != nil || n != 100 {
		t.Fatalf("重组不对：%d %v", n, err)
	}
	bad := append([]Frag(nil), fs...)
	bad[1].Off = 99
	if _, err := Reassemble(bad); err != model.ErrConflict {
		t.Fatalf("乱序应报错：%v", err)
	}
	if _, err := Split(0, 10); err != model.ErrBadOption {
		t.Fatal("零长度应报错")
	}
}
