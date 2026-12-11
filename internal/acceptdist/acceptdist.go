// Package acceptdist 把新连接分给 worker。
package acceptdist

// Plan 返回每个 worker 应处理的连接数。
func Plan(conns, workers int) ([]int, error) {
	if conns < 0 || workers <= 0 {
		return nil, errBad()
	}
	out := make([]int, workers)
	for i := 0; i < conns; i++ {
		out[i%workers]++
	}
	return out, nil
}

// Balancing 返回需要从最忙搬到最闲的连接数。
func Balancing(counts []int) int {
	if len(counts) < 2 {
		return 0
	}
	sum, avg := 0, 0
	for _, c := range counts {
		sum += c
	}
	avg = sum / len(counts)
	move := 0
	for _, c := range counts {
		if c > avg {
			move += c - avg
		}
	}
	return move
}

type badErr struct{}

func (badErr) Error() string { return "参数非法" }
func errBad() error          { return badErr{} }
