// Package dnscache 实现带 TTL 的解析缓存。
package dnscache

// Entry 是一条缓存。
type Entry struct {
	Host    string
	Addr    string
	Expire  int
}

// Cache 是缓存表。
type Cache struct {
	items map[string]Entry
	hits  int
	miss  int
}

// New 建缓存。
func New() *Cache { return &Cache{items: map[string]Entry{}} }

// Get 命中且未过期返回值。
func (c *Cache) Get(host string, now int) (string, bool) {
	e, ok := c.items[host]
	if !ok || e.Expire <= now {
		c.miss++
		return "", false
	}
	c.hits++
	return e.Addr, true
}

// Put 写入缓存。
func (c *Cache) Put(host, addr string, now, ttl int) {
	c.items[host] = Entry{Host: host, Addr: addr, Expire: now + ttl}
}

// Purge 清理过期项，返回清理数。
func (c *Cache) Purge(now int) int {
	n := 0
	for k, e := range c.items {
		if e.Expire <= now {
			delete(c.items, k)
			n++
		}
	}
	return n
}

// Stats 返回命中与未命中。
func (c *Cache) Stats() (int, int) { return c.hits, c.miss }
