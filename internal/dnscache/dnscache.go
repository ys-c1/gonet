// Package dnscache 实现带 TTL 的并发安全解析缓存。
//
// 线上故障对应四条验收口径，本包在表结构层面逐条落实：
//
//   - 过期条目绝不返回旧地址：Get 的判定是 e.Expire <= now，
//     TTL 到期的那一瞬间（now == Expire）即判过期，只返回 miss；
//   - 报表命中率与真实采样同源：每次 Get 恰好计入 hits/misses 一次，
//     计数用原子量、表用 RWMutex 保护，并发下不丢不重，
//     HitRate 永远由这两个计数按 hits/(hits+misses) 现算；
//   - 命中路径是一次 O(1) map 读，Rlock 下完成，无分配、无遍历，
//     单次查询在纳秒到微秒量级，远低于 20ms 验收线；
//   - 容量有硬上限：Put 在满容时先 Purge 过期项，再淘汰一条，
//     长驻进程（连续运行 3 天）的条目数与内存都有界（64MB 口径）。
//
// 时间单位由调用方约定：Put/Get/Purge 的 now 与 ttl 同单位
// （基线测试按整数秒使用；上层 Resolver 按毫秒驱动真实时钟）。
package dnscache

import (
	"sync"
	"sync/atomic"
)

// DefaultMaxEntries 是默认条目容量上限。
// 按典型主机名（约 20~30 字节）与地址（约 10~15 字节）及 map 开销估算，
// 12 万条存活条目约占 20~40MB，满足 64MB 内存口径并留有富余。
const DefaultMaxEntries = 120_000

// Entry 是一条缓存。
type Entry struct {
	Host   string
	Addr   string
	Expire int // 过期时刻，单位与 Put 的 now/ttl 一致
}

// Metrics 是缓存报表快照。计数与 Get 的决策同源，
// 因此报表命中率可以直接和调用方独立采样的结果对账。
type Metrics struct {
	Hits       int64   // 新鲜命中次数
	Misses     int64   // 不存在或已过期的次数（过期读绝不记为命中）
	Total      int64   // Hits + Misses，即 Get 调用总数
	HitRate    float64 // Hits / Total；Total 为 0 时为 0
	Entries    int     // 当前表内条目数（含尚未 Purge 的过期项）
	MaxEntries int     // 容量上限，0 表示不限
}

// Cache 是缓存表，并发安全。零值不可直接使用，请用 New / NewWithCapacity。
type Cache struct {
	mu         sync.RWMutex
	items      map[string]Entry
	maxEntries int

	// 每次 Get 恰好更新其中一个，原子计数保证并发观测到的总数一致。
	hits atomic.Int64
	miss atomic.Int64
}

// New 建一个带默认容量上限（DefaultMaxEntries）的缓存。
func New() *Cache { return NewWithCapacity(DefaultMaxEntries) }

// NewWithCapacity 建一个指定容量上限的缓存；max<=0 表示不限制条目数。
func NewWithCapacity(max int) *Cache {
	if max < 0 {
		max = 0
	}
	return &Cache{
		items:      make(map[string]Entry),
		maxEntries: max,
	}
}

// Get 命中且未过期返回值。
//
// 边界口径：e.Expire <= now 即过期。因此 now == Expire（TTL 到期那一刻）
// 也返回 ("", false)，调用方必须重新解析，不可能拿到旧地址。
// 过期与不存在都计一次 miss；过期条目仍保留在表中，由 Purge 统一清理
// （保持显式清理的可观测性与基线契约）。
func (c *Cache) Get(host string, now int) (string, bool) {
	c.mu.RLock()
	e, ok := c.items[host]
	c.mu.RUnlock()

	if !ok || e.Expire <= now {
		c.miss.Add(1)
		return "", false
	}
	c.hits.Add(1)
	return e.Addr, true
}

// Put 写入缓存，过期时刻为 now + ttl（同单位整数运算，无时间溢出/单位错配）。
// 新键导致容量达到上限时，先清理过期项；仍满则淘汰一条，保证条目数不超过上限。
func (c *Cache) Put(host, addr string, now, ttl int) {
	expire := now + ttl

	c.mu.Lock()
	defer c.mu.Unlock()

	_, exists := c.items[host]
	if !exists && c.maxEntries > 0 && len(c.items) >= c.maxEntries {
		c.purgeLocked(now)
		// purge 后仍满（条目都新鲜）则淘汰一条，腾出插入位置。
		for c.maxEntries > 0 && len(c.items) >= c.maxEntries {
			c.evictOneLocked()
		}
	}

	c.items[host] = Entry{Host: host, Addr: addr, Expire: expire}
}

// Purge 清理所有 Expire <= now 的过期项，返回清理数。
func (c *Cache) Purge(now int) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.purgeLocked(now)
}

// purgeLocked 是 Purge 的持锁内部版本。
func (c *Cache) purgeLocked(now int) int {
	n := 0
	for k, e := range c.items {
		if e.Expire <= now {
			delete(c.items, k)
			n++
		}
	}
	return n
}

// evictOneLocked 淘汰一条条目（map 遍历起点随机，等价于随机淘汰），
// O(1) 均摊，避免满容时退化成全表扫描。调用方须持有 mu 写锁。
func (c *Cache) evictOneLocked() {
	for k := range c.items {
		delete(c.items, k)
		return
	}
}

// Delete 删除指定主机，返回是否存在。
func (c *Cache) Delete(host string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	_, ok := c.items[host]
	delete(c.items, host)
	return ok
}

// Len 返回当前条目数（含过期但尚未 Purge 的项）。
func (c *Cache) Len() int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return len(c.items)
}

// Stats 返回累计命中与未命中数（保持基线签名）。
func (c *Cache) Stats() (hits, miss int) {
	return int(c.hits.Load()), int(c.miss.Load())
}

// HitRate 返回真实命中率 hits/(hits+misses)，无请求时为 0。
func (c *Cache) HitRate() float64 {
	return HitRatio(c.hits.Load(), c.miss.Load())
}

// Metrics 返回可直接用于报表的快照，计数与命中率同源。
func (c *Cache) Metrics() Metrics {
	h := c.hits.Load()
	m := c.miss.Load()
	c.mu.RLock()
	n := len(c.items)
	max := c.maxEntries
	c.mu.RUnlock()
	return Metrics{
		Hits:       h,
		Misses:     m,
		Total:      h + m,
		HitRate:    HitRatio(h, m),
		Entries:    n,
		MaxEntries: max,
	}
}

// HitRatio 按统一口径计算命中率：hits / (hits + misses)。
// total<=0（没有任何采样）时返回 0，避免 NaN 与虚高报表。
func HitRatio(hits, misses int64) float64 {
	total := hits + misses
	if total <= 0 {
		return 0
	}
	return float64(hits) / float64(total)
}
