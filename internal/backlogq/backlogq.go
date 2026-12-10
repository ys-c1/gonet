// Package backlogq 做积压检测与背压信号。
package backlogq

// Level 是背压等级。
type Level int

const (
	None Level = iota
	Warn
	Block
)

// Decide 依据积压条数与阈值给出背压等级。
func Decide(lag, warn, block int) Level {
	if block > 0 && lag >= block {
		return Block
	}
	if warn > 0 && lag >= warn {
		return Warn
	}
	return None
}

// DrainRate 估算按当前速率清空积压所需秒数。
func DrainRate(lag, perSec int) int {
	if perSec <= 0 || lag <= 0 {
		return 0
	}
	return (lag + perSec - 1) / perSec
}
