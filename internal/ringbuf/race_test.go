//go:build race

package ringbuf

func init() { raceEnabled = true }
