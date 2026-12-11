// Package pmtu 做路径 MTU 探测与分片规避。
package pmtu

import (
	"errors"
	"sync"

	"gonet/internal/model"
)

// 探测区间上下界（RFC 8201 二分搜索的起止范围）。
const (
	MinMTU = 576
	MaxMTU = 1500
)

// ErrLinkUnusable 表示连地板 MTU 都过不去，链路不可用。
var ErrLinkUnusable = errors.New("链路无可用 MTU")

// Probe 是一次探测。
type Probe struct {
	Size int
	OK   bool
}

// Best 返回探测成功的最大尺寸。
func Best(ps []Probe) int {
	best := 0
	for _, p := range ps {
		if p.OK && p.Size > best {
			best = p.Size
		}
	}
	return best
}

// Fits 判断报文是否可整包发出。
func Fits(size, mtu int) bool {
	if mtu <= 0 {
		return false
	}
	return size <= mtu
}

// Fragments 返回按 mtu 需要的分片数。
func Fragments(size, mtu int) int {
	if mtu <= 0 || size <= 0 {
		return 0
	}
	return (size + mtu - 1) / mtu
}

// Path 抽象一条可探测的路径。
// Probe 发探测包：过不去时网络层回 PTB（记为探测失败，不是数据丢包）；
// Pass 判断数据报文能否整包通过，Send 只在 Pass 成立时才发。
type Path interface {
	Probe(size int) bool
	Pass(size int) bool
}

// SimLink 是内存模拟链路，mtu 即真实链路 MTU。
// 探测被拒计入 ptb，数据报文超限才计入 drops。
type SimLink struct {
	mu    sync.Mutex
	mtu   int
	drops int
	ptb   int
}

// NewSimLink 构造一条真实 MTU 为 mtu 的模拟链路。
func NewSimLink(mtu int) *SimLink {
	return &SimLink{mtu: mtu}
}

// Probe 发探测包：尺寸不超过链路 MTU 即通过，否则收到 PTB、不算丢包。
func (l *SimLink) Probe(size int) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if size <= l.mtu {
		return true
	}
	l.ptb++
	return false
}

// Pass 只判断数据报文能否整包通过，不计数。
func (l *SimLink) Pass(size int) bool { return size <= l.mtu }

// SendData 尝试发数据报文，超限即丢弃并计入 drops——模拟未做 PMTUD 的旧行为。
func (l *SimLink) SendData(size int) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if size <= l.mtu {
		return true
	}
	l.drops++
	return false
}

// Drops 返回数据报文丢弃数；PTB 返回探测被拒次数；MTU 返回真实链路值。
func (l *SimLink) Drops() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.drops
}

// PTB 返回收到的 Packet Too Big 次数。
func (l *SimLink) PTB() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.ptb
}

// MTU 返回链路真实 MTU。
func (l *SimLink) MTU() int { return l.mtu }

// Discoverer 对一条路径做一次 PMTU 发现并缓存结果；
// 并发调用合并为同一次探测（singleflight），所有调用方拿到一致结果。
// 一个 Discoverer 对应一条路径，不复用于多条路径。
type Discoverer struct {
	floor int
	ceil  int

	mu      sync.Mutex
	cond    sync.Cond
	running bool
	done    bool
	mtu     int
	err     error
	probes  int
}

// NewDiscoverer 在 [floor, ceil] 区间内做二分探测。
func NewDiscoverer(floor, ceil int) (*Discoverer, error) {
	if floor <= 0 || ceil < floor {
		return nil, model.ErrBadOption
	}
	d := &Discoverer{floor: floor, ceil: ceil}
	d.cond.L = &d.mu
	return d, nil
}

// Discover 返回探测到的路径 MTU；首个调用方执行探测，其余并发调用方等结果。
func (d *Discoverer) Discover(p Path) (int, error) {
	d.mu.Lock()
	for d.running {
		d.cond.Wait()
	}
	if d.done {
		mtu, err := d.mtu, d.err
		d.mu.Unlock()
		return mtu, err
	}
	d.running = true
	d.mu.Unlock()

	mtu, err := d.search(p)

	d.mu.Lock()
	d.mtu, d.err, d.done, d.running = mtu, err, true, false
	d.cond.Broadcast()
	d.mu.Unlock()
	return mtu, err
}

// search 用 RFC 8201 上中点二分搜索收敛到精确 MTU。
// 不变量：lo 始终已确认可过，hi 为当前上界；size == 链路 MTU 时 Probe 为真，
// 因此结果正好停在链路值上，不会在边界退化为 mtu-1。
func (d *Discoverer) search(p Path) (int, error) {
	lo, hi := d.floor, d.ceil
	// 先确认地板值能过；过不去说明链路不可用，绝不带着猜测发数据。
	d.probes++
	if !p.Probe(lo) {
		return 0, ErrLinkUnusable
	}
	for lo < hi {
		mid := lo + (hi-lo+1)/2 // 上中点，保证区间每轮严格收缩
		d.probes++
		if p.Probe(mid) {
			lo = mid
		} else {
			hi = mid - 1
		}
	}
	return lo, nil
}

// Probes 返回本次发现实际发出的探测包数。
func (d *Discoverer) Probes() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.probes
}

// Confirmed 返回已确认的 MTU 及是否存在有效确认值；探测失败时 ok 为 false。
func (d *Discoverer) Confirmed() (int, bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.mtu, d.done && d.err == nil
}

// Send 按已确认 mtu 把 payload 分段发出。
// 每一段都先过 Pass 闸门：过不去就返回错误而不是硬发，因此数据丢弃恒为 0。
func Send(p Path, mtu, payload int) (int, error) {
	if mtu <= 0 || payload < 0 {
		return 0, model.ErrBadOption
	}
	n := Fragments(payload, mtu)
	if n == 0 {
		return 0, nil
	}
	last := payload - (n-1)*mtu // 最后一段可能不足 mtu
	for i := 0; i < n-1; i++ {
		if !p.Pass(mtu) {
			return 0, ErrLinkUnusable
		}
	}
	if !p.Pass(last) {
		return 0, ErrLinkUnusable
	}
	return n, nil
}
