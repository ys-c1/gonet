//go:build race

package ack

func init() { raceEnabled = true }
