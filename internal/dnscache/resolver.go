package dnscache

import (
	"context"
	"sync"
	"sync/atomic"
	"time"
)

// DefaultTTL 是题目中一直配置的 60 秒解析缓存 TTL。
const DefaultTTL = 60 * time.Second

// LookupFunc 是上游解析函数：返回 host 当前应指向的地址。
// 生产环境可包装 net.Resolver.LookupHost；验收测试用可控 stub
// 模拟“地址轮换 + 解析耗时 + 失败”。
type LookupFunc func(ctx context.Context, host string) (addr string, err error)

// Resolver 是带 TTL 缓存的解析器：
//   - 新鲜条目直接命中 Cache，不触碰单飞组与上游；
//   - 条目过期/缺失时，同一 host 的并发解析由 coalescer 合并成一次上游调用，
//     TTL 到期瞬间的 1200 并发不会打出 1200 次慢解析（旧链路耗时 3ms→900ms
//     的放大器就是过期风暴 + 无合并 + 锁内全表扫描）；
//   - 每次 Resolve 都恰好经过一次 Cache.Get，命中/未命中计数由 Cache 统一记账，
//     Resolver 报表与调用方独立采样必然一致；
//   - 失败的解析不写缓存，后续调用立即重试，不会把错误/旧地址固化。
type Resolver struct {
	cache  *Cache
	lookup LookupFunc
	ttlMS  int
	nowMS  func() int64

	group *coalescer

	// upstreamCalls 实际发生的上游解析次数（单飞合并后，每个 flight 一次）。
	upstreamCalls atomic.Int64
	// coalescedWaiters 搭车等待同一 flight 的调用数（观测合并效果用）。
	coalescedWaiters atomic.Int64
}

// ResolverMetrics 是解析器报表快照。
type ResolverMetrics struct {
	Cache            Metrics
	UpstreamLookups  int64         // 真正打到上游的解析次数
	CoalescedWaiters int64         // 被单飞合并的并发调用数
	TTL              time.Duration // 生效 TTL
}

// NewResolver 建解析器。ttl<=0 时使用 DefaultTTL（60s）。
func NewResolver(lookup LookupFunc, ttl time.Duration) *Resolver {
	return NewResolverWithCache(New(), lookup, ttl, nil)
}

// NewResolverWithCache 用指定 Cache 与毫秒时钟构造，主要供确定性验收测试注入虚拟时钟；
// nowMS 为 nil 时使用 time.Now().UnixMilli()。Cache 以毫秒为时间单位驱动
// （Put 的 ttl 由 time.Duration 折算成毫秒整数）。
func NewResolverWithCache(c *Cache, lookup LookupFunc, ttl time.Duration, nowMS func() int64) *Resolver {
	if c == nil {
		c = New()
	}
	if lookup == nil {
		lookup = func(context.Context, string) (string, error) { return "", ErrNoLookup }
	}
	if nowMS == nil {
		nowMS = func() int64 { return time.Now().UnixMilli() }
	}
	r := &Resolver{
		cache:  c,
		lookup: lookup,
		nowMS:  nowMS,
		group:  newCoalescer(),
	}
	r.SetTTL(ttl)
	return r
}

// SetTTL 调整 TTL；ttl<=0 归一到 DefaultTTL，亚毫秒 TTL 至少 1ms。
func (r *Resolver) SetTTL(ttl time.Duration) {
	if ttl <= 0 {
		ttl = DefaultTTL
	}
	ms := ttl.Milliseconds()
	if ms < 1 {
		ms = 1
	}
	r.ttlMS = int(ms)
}

// TTL 返回当前生效 TTL。
func (r *Resolver) TTL() time.Duration { return time.Duration(r.ttlMS) * time.Millisecond }

// Cache 返回底层缓存表（可用于 Len/Metrics/预置条目）。
func (r *Resolver) Cache() *Cache { return r.cache }

// Resolve 解析 host：新鲜缓存直接返回；否则刷新并合并并发请求。
// 任何情况下都不会返回已过期条目的旧地址——过期判定在 Cache.Get 内完成。
func (r *Resolver) Resolve(ctx context.Context, host string) (string, error) {
	// 唯一的决策与记账点：一次 Resolve 恰好一次 Get，hits/misses 不重不漏。
	if addr, ok := r.cache.Get(host, int(r.nowMS())); ok {
		return addr, nil
	}

	addr, err, shared := r.group.Do(ctx, host, func() (string, error) {
		addr, err := r.lookup(ctx, host)
		if err != nil {
			return "", err // 失败不写缓存
		}
		// 用写入时刻的时钟计算过期点，TTL 配置始终生效，与进程已运行多久无关。
		r.cache.Put(host, addr, int(r.nowMS()), r.ttlMS)
		r.upstreamCalls.Add(1)
		return addr, nil
	})
	if shared {
		r.coalescedWaiters.Add(1)
	}
	return addr, err
}

// Metrics 返回解析器报表。
func (r *Resolver) Metrics() ResolverMetrics {
	return ResolverMetrics{
		Cache:            r.cache.Metrics(),
		UpstreamLookups:  r.upstreamCalls.Load(),
		CoalescedWaiters: r.coalescedWaiters.Load(),
		TTL:              r.TTL(),
	}
}

// HitRate 返回调用口径的真实命中率（与 Cache.Stats 同源）。
func (r *Resolver) HitRate() float64 { return r.cache.HitRate() }

// StartJanitor 启动后台过期清理协程，每 interval 清理一次，ctx 取消即退出。
// interval<=0 时取 1 分钟。长驻服务应在启动时调用一次，避免过期条目长期占位。
func (r *Resolver) StartJanitor(ctx context.Context, interval time.Duration) {
	if interval <= 0 {
		interval = time.Minute
	}
	go r.runJanitor(ctx, interval)
}

func (r *Resolver) runJanitor(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			r.cache.Purge(int(r.nowMS()))
		}
	}
}

// ErrNoLookup 是未注入上游解析函数时的兜底错误。
var ErrNoLookup = &lookupError{"dnscache: 未配置 LookupFunc"}

type lookupError struct{ msg string }

func (e *lookupError) Error() string { return e.msg }

// flight 代表一个正在进行的同键刷新。
type flight struct {
	done    chan struct{}
	addr    string
	err     error
	waiters int // 已搭车的调用数（含计数同步用）
}

// coalescer 是 per-key 单飞合并器：同一 key 同一时刻只有一个 fn 执行，
// 其余调用等待同一个结果。
type coalescer struct {
	mu      sync.Mutex
	flights map[string]*flight
}

func newCoalescer() *coalescer {
	return &coalescer{flights: make(map[string]*flight)}
}

// Do 合并 key 上的并发执行。shared=true 表示本次是等待他人结果的搭车者。
// 等待者尊重自己的 ctx：ctx 取消时立即返回 ctx.Err()，不影响领导者继续刷新。
func (g *coalescer) Do(ctx context.Context, key string, fn func() (string, error)) (string, error, bool) {
	g.mu.Lock()
	if f, ok := g.flights[key]; ok {
		f.waiters++
		g.mu.Unlock()
		select {
		case <-f.done:
			return f.addr, f.err, true
		case <-ctx.Done():
			return "", ctx.Err(), true
		}
	}
	f := &flight{done: make(chan struct{})}
	g.flights[key] = f
	g.mu.Unlock()

	addr, err := fn()
	f.addr = addr
	f.err = err
	close(f.done)

	g.mu.Lock()
	delete(g.flights, key)
	g.mu.Unlock()
	return addr, err, false
}

// waiterCount 返回某 key 当前搭车等待数（验收测试做确定性同步用）。
func (g *coalescer) waiterCount(key string) int {
	g.mu.Lock()
	defer g.mu.Unlock()
	if f, ok := g.flights[key]; ok {
		return f.waiters
	}
	return 0
}

// flightExists 报告 key 是否有进行中的 flight（测试用）。
func (g *coalescer) flightExists(key string) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	_, ok := g.flights[key]
	return ok
}
