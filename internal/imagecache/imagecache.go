// Package imagecache 管理镜像层缓存命中与淘汰。
package imagecache

// Layer 是一个镜像层。
type Layer struct {
	Digest string
	Size   int64
	Used   int
	seq    int // 插入序号：Used 相同时确定性地优先淘汰最早插入的层
}

// Cache 是定容缓存。
type Cache struct {
	cap   int64
	used  int64
	seq   int
	items map[string]*Layer
}

// New 建缓存。
func New(capBytes int64) *Cache {
	return &Cache{cap: capBytes, items: map[string]*Layer{}}
}

// Get 命中增加使用计数。
func (c *Cache) Get(d string) (*Layer, bool) {
	if l, ok := c.items[d]; ok {
		l.Used++
		return l, true
	}
	return nil, false
}

// Put 放入并在超容时淘汰使用最少的层。
func (c *Cache) Put(l Layer) (string, bool) {
	if l.Digest == "" || l.Size <= 0 {
		return "", false
	}
	if old, ok := c.items[l.Digest]; ok {
		c.used += l.Size - old.Size
		old.Size = l.Size
		return "", false
	}
	c.seq++
	c.items[l.Digest] = &Layer{Digest: l.Digest, Size: l.Size, seq: c.seq}
	c.used += l.Size
	first := ""
	for c.used > c.cap && len(c.items) > 0 {
		victim := ""
		min := -1
		minSeq := 0
		for d, x := range c.items {
			// Used 最少；Used 相同（典型如多个从未 Get 的新层）时按插入
			// 序号取最早者，避免依赖 Go map 的随机迭代顺序导致淘汰结果抖动。
			if min < 0 || x.Used < min || (x.Used == min && x.seq < minSeq) {
				min = x.Used
				minSeq = x.seq
				victim = d
			}
		}
		if victim == "" {
			break
		}
		c.used -= c.items[victim].Size
		delete(c.items, victim)
		if first == "" {
			first = victim
		}
	}
	return first, first != ""
}

// Used 返回已用字节。
func (c *Cache) Used() int64 { return c.used }
