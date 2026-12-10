package main

import (
	"fmt"
	"os"

	"gonet/internal/model"
	"gonet/internal/ringbuf"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: gonet demo")
		os.Exit(2)
	}
	r, err := ringbuf.New(8)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	n, _ := r.Write([]byte("hello"))
	fmt.Println("wrote", n, "free", r.Free(), "err", model.ErrFull == nil)
}
