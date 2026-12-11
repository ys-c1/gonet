package epollshock

import "math"

// MeanHandled 返回各 worker 处理量的算术均值。
func MeanHandled(stats []Stat) float64 {
	n := len(stats)
	if n == 0 {
		return 0
	}
	sum := 0
	for _, s := range stats {
		sum += s.Handled
	}
	return float64(sum) / float64(n)
}

// HandledVariance 返回各 worker 处理量的总体方差（除以 n，不是 n-1）。
// 题面事故现场 8 个 worker 的处理量方差约为均值的 9 倍（Fano 离散指数≈9）。
func HandledVariance(stats []Stat) float64 {
	n := len(stats)
	if n == 0 {
		return 0
	}
	mean := MeanHandled(stats)
	v := 0.0
	for _, s := range stats {
		d := float64(s.Handled) - mean
		v += d * d
	}
	return v / float64(n)
}

// VarianceToMean 返回处理量的方差/均值（Fano 离散指数）。
//
// 验收口径要求它低于 0.20，即“线程间处理量方差低于均值的 20%”。
// 完全均分（各 worker 处理量相等）时为 0；事故向量 [11,1,0,0,0,0,0,0]
// 的值约为 8.67，与题面“方差是均值的 9 倍”一致。
//
// 均值为 0（没有任何处理）时返回 0；调用方若需要区分“无流量”与“完全均衡”，
// 应同时检查总处理量。
func VarianceToMean(stats []Stat) float64 {
	mean := MeanHandled(stats)
	if mean == 0 {
		return 0
	}
	return HandledVariance(stats) / mean
}

// FanoCounts 直接对一组处理量计数计算方差/均值。
func FanoCounts(counts []int) float64 {
	n := len(counts)
	if n == 0 {
		return 0
	}
	sum := 0
	for _, c := range counts {
		sum += c
	}
	mean := float64(sum) / float64(n)
	if mean == 0 {
		return 0
	}
	v := 0.0
	for _, c := range counts {
		d := float64(c) - mean
		v += d * d
	}
	return (v / float64(n)) / mean
}

// CoefficientOfVariation 返回处理量的标准差/均值（CV），作为辅助口径。
// 完全均分时为 0。
func CoefficientOfVariation(stats []Stat) float64 {
	mean := MeanHandled(stats)
	if mean == 0 {
		return 0
	}
	return math.Sqrt(HandledVariance(stats)) / mean
}

// WakeHandledRatio 返回全部 worker 的总唤醒次数 / 总处理次数。
//
// 验收口径要求小于 2。事故中 7 个饥饿 worker 合计唤醒 42000 次、
// 只处理 1200 次，该比值为 35（若把 8 个 worker 合计，则约 3.72）。
//
// 总处理为 0 时：有唤醒返回 +Inf（必然不达标），无唤醒返回 0。
func WakeHandledRatio(stats []Stat) float64 {
	wake, handled := 0, 0
	for _, s := range stats {
		wake += s.Wake
		handled += s.Handled
	}
	if handled == 0 {
		if wake == 0 {
			return 0
		}
		return math.Inf(1)
	}
	return float64(wake) / float64(handled)
}

// StarvedWakeRatio 只统计指定 worker 下标集合（通常是被惊群放大的空闲 worker）
// 的唤醒/处理比。题面中“其余 7 个”的口径即 42000/1200 = 35。
func StarvedWakeRatio(stats []Stat, indexes []int) float64 {
	wake, handled := 0, 0
	for _, i := range indexes {
		if i < 0 || i >= len(stats) {
			continue
		}
		wake += stats[i].Wake
		handled += stats[i].Handled
	}
	if handled == 0 {
		if wake == 0 {
			return 0
		}
		return math.Inf(1)
	}
	return float64(wake) / float64(handled)
}
