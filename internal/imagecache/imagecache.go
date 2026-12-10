// Package imagecache 管理镜像层缓存命中与淘汰。
//
// 缓存按字节容量与条目数双重定容，淘汰策略为带老化的 LFU：
// 命中频次最低的层优先淘汰，同频次按最久未访问（LRU）裁决，
// 访问积累到阈值后对全体频次做减半老化，避免早期热点长期占座。
// 所有导出方法均为并发安全，Get/Put 为 O(1) 摊销复杂度。
package imagecache

import (
	"container/list"
	"sort"
	"sync"
)

// defaultMaxItems 是默认条目数上限。
// 单条元数据（map 项 + 链表元素 + digest 字符串）约 200 字节，
// 2^18 条对应元数据内存在 64MB 以内，为 256MB 内存预算留足余量。
const defaultMaxItems = 1 << 18

// agingMinInterval 是两次老化之间最少的采样次数，
// 实际间隔与条目数成比例（10 倍），保证老化的摊销成本为 O(1)。
const agingMinInterval = 64

// freqCap 是单层内部频次的饱和上限：受限的计数使老化最多
// log2(freqCap+1) 轮即可归零，热点轮转后的恢复时间有界。
const freqCap = 15

// Layer 是一个镜像层。
type Layer struct {
	Digest string
	Size   int64
	Used   int
}

// Stats 是缓存计数器快照。
type Stats struct {
	Hits        int64 // 命中次数
	Misses      int64 // 未命中次数
	Puts        int64 // 新层入库次数（不含更新与拒绝）
	Evictions   int64 // 淘汰层数
	Rejected    int64 // 因非法或超容量被拒绝的入库次数
	AgingRounds int64 // 频次老化轮次
	UsedBytes   int64 // 当前已用字节
	Items       int   // 当前条目数
	CapBytes    int64 // 字节容量
	MaxItems    int   // 条目数上限
}

// node 是缓存内部条目。
type node struct {
	layer Layer
	freq  int // 内部老化频次，决定淘汰优先级
	ele   *list.Element
}

// Cache 是定容缓存，零值不可用，须经 New 构造。
type Cache struct {
	mu      sync.Mutex
	cap     int64
	maxItem int
	used    int64
	items   map[string]*node
	buckets map[int]*list.List // 频次 -> 链表，队首 MRU、队尾 LRU
	minFreq int

	hits        int64
	misses      int64
	puts        int64
	evictions   int64
	rejected    int64
	agingRounds int64
	accesses    int64 // 距上次老化以来的 Get 采样数（命中与未命中均计入）
}

// New 建缓存，字节容量由 capBytes 限定，条目数取默认上限。
func New(capBytes int64) *Cache {
	return NewWithLimit(capBytes, 0)
}

// NewWithLimit 建缓存，同时限定字节容量与条目数；
// maxItems 非正时取默认上限，capBytes 为负时按 0 处理。
func NewWithLimit(capBytes int64, maxItems int) *Cache {
	if capBytes < 0 {
		capBytes = 0
	}
	if maxItems <= 0 {
		maxItems = defaultMaxItems
	}
	return &Cache{
		cap:     capBytes,
		maxItem: maxItems,
		items:   map[string]*node{},
		buckets: map[int]*list.List{},
	}
}

// Get 命中返回层的快照并增加使用计数，未命中返回 false。
// 命中与未命中都计入老化采样，保证流量切换到新工作集后
// 即使长时间没有命中，频次老化仍能推进。
func (c *Cache) Get(d string) (*Layer, bool) {
	c.mu.Lock()
	n, ok := c.items[d]
	if ok {
		c.bump(n)
		c.hits++
	} else {
		c.misses++
	}
	c.accesses++
	if c.accesses >= c.agingInterval() {
		c.age()
		c.accesses = 0
	}
	if ok {
		snap := n.layer
		c.mu.Unlock()
		return &snap, true
	}
	c.mu.Unlock()
	return nil, false
}

// Put 放入一层并在超容时淘汰。返回首个被淘汰层的摘要与是否发生淘汰。
// 空摘要、非正尺寸或单层即超过字节容量时拒绝入库且不淘汰任何层。
// 对已存在摘要做尺寸更新后同样保证不超容。
func (c *Cache) Put(l Layer) (string, bool) {
	if l.Digest == "" || l.Size <= 0 || l.Size > c.cap {
		c.mu.Lock()
		c.rejected++
		c.mu.Unlock()
		return "", false
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	if n, ok := c.items[l.Digest]; ok {
		// 已存在层：更新尺寸，差额计入已用容量，再统一做容量收敛。
		c.used += l.Size - n.layer.Size
		n.layer.Size = l.Size
		c.touch(n)
		victim, evicted := c.enforce()
		return victim, evicted
	}

	n := &node{layer: l}
	c.items[l.Digest] = n
	c.pushFront(0, n)
	c.used += l.Size
	c.puts++
	c.minFreq = 0

	victim, evicted := c.enforce()
	return victim, evicted
}

// Used 返回已用字节，始终不超过容量。
func (c *Cache) Used() int64 {
	c.mu.Lock()
	v := c.used
	c.mu.Unlock()
	return v
}

// Len 返回当前条目数。
func (c *Cache) Len() int {
	c.mu.Lock()
	n := len(c.items)
	c.mu.Unlock()
	return n
}

// Cap 返回字节容量。
func (c *Cache) Cap() int64 { return c.cap }

// MaxItems 返回条目数上限。
func (c *Cache) MaxItems() int { return c.maxItem }

// Contains 判断摘要是否在缓存中，不影响频次与统计。
func (c *Cache) Contains(d string) bool {
	c.mu.Lock()
	_, ok := c.items[d]
	c.mu.Unlock()
	return ok
}

// HitRate 返回累计命中率，无任何查询时返回 0。
func (c *Cache) HitRate() float64 {
	c.mu.Lock()
	rate := hitRate(c.hits, c.misses)
	c.mu.Unlock()
	return rate
}

// Stats 返回计数器快照。
func (c *Cache) Stats() Stats {
	c.mu.Lock()
	s := Stats{
		Hits:        c.hits,
		Misses:      c.misses,
		Puts:        c.puts,
		Evictions:   c.evictions,
		Rejected:    c.rejected,
		AgingRounds: c.agingRounds,
		UsedBytes:   c.used,
		Items:       len(c.items),
		CapBytes:    c.cap,
		MaxItems:    c.maxItem,
	}
	c.mu.Unlock()
	return s
}

// bump 处理一次命中：频次加一（饱和后不再增长）、使用计数加一，
// 并在同频次桶内置顶；饱和时仅更新 LRU 位置，不挪动频次桶。
func (c *Cache) bump(n *node) {
	old := n.freq
	c.removeFromBucket(n)
	if n.freq < freqCap {
		n.freq++
	}
	if old == c.minFreq && n.freq != old && c.buckets[old] == nil {
		c.minFreq = n.freq
	}
	n.layer.Used++
	c.pushFront(n.freq, n)
}

// touch 把节点在当前频次桶内置顶（更新尺寸视为一次近期访问，但不增频次）。
func (c *Cache) touch(n *node) {
	c.removeFromBucket(n)
	c.pushFront(n.freq, n)
}

// enforce 淘汰最低频次桶中队尾（同频次最久未访问）的层，
// 直到字节与条目数均不超限，返回首个受害者。
func (c *Cache) enforce() (string, bool) {
	first := ""
	for (c.used > c.cap || len(c.items) > c.maxItem) && len(c.items) > 0 {
		bucket := c.buckets[c.minFreq]
		if bucket == nil || bucket.Len() == 0 {
			// 理论上不可达：minFreq 与桶始终同步。防御性重新扫描。
			c.rebuildMinFreq()
			bucket = c.buckets[c.minFreq]
			if bucket == nil || bucket.Len() == 0 {
				break
			}
		}
		victim := bucket.Back().Value.(*node)
		d := victim.layer.Digest
		c.removeFromBucket(victim)
		delete(c.items, d)
		c.used -= victim.layer.Size
		c.evictions++
		if first == "" {
			first = d
		}
	}
	return first, first != ""
}

// age 对全体频次做减半老化并按原 MRU→LRU 顺序重建桶，
// 让工作集变化后旧热点能够自然下沉被淘汰。
func (c *Cache) age() {
	next := make(map[int]*list.List, len(c.buckets))
	min := -1
	// 按频次升序、桶内队首到队尾（MRU→LRU）遍历，PushBack 保持原顺序。
	freqs := make([]int, 0, len(c.buckets))
	for f := range c.buckets {
		freqs = append(freqs, f)
	}
	sort.Ints(freqs)
	for _, f := range freqs {
		for e := c.buckets[f].Front(); e != nil; e = e.Next() {
			n := e.Value.(*node)
			n.freq /= 2
			bucket := next[n.freq]
			if bucket == nil {
				bucket = list.New()
				next[n.freq] = bucket
			}
			n.ele = bucket.PushBack(n)
			if min < 0 || n.freq < min {
				min = n.freq
			}
		}
	}
	c.buckets = next
	if min < 0 {
		c.minFreq = 0
	} else {
		c.minFreq = min
	}
	c.agingRounds++
}

// agingInterval 返回两次老化之间的采样数间隔，随缓存规模放大以摊销重建成本。
func (c *Cache) agingInterval() int64 {
	n := int64(len(c.items)) * 10
	if n < agingMinInterval {
		return agingMinInterval
	}
	return n
}

// rebuildMinFreq 在防御路径上依据现存桶重算最低频次。
func (c *Cache) rebuildMinFreq() {
	min := -1
	for f, bucket := range c.buckets {
		if bucket != nil && bucket.Len() > 0 && (min < 0 || f < min) {
			min = f
		}
	}
	if min >= 0 {
		c.minFreq = min
	}
}

// pushFront 把节点放入指定频次桶队首。
func (c *Cache) pushFront(freq int, n *node) {
	bucket := c.buckets[freq]
	if bucket == nil {
		bucket = list.New()
		c.buckets[freq] = bucket
	}
	n.ele = bucket.PushFront(n)
}

// removeFromBucket 从频次桶移除节点，空桶删除并维持 minFreq 一致。
func (c *Cache) removeFromBucket(n *node) {
	bucket := c.buckets[n.freq]
	if bucket == nil {
		n.ele = nil
		return
	}
	bucket.Remove(n.ele)
	n.ele = nil
	if bucket.Len() == 0 {
		delete(c.buckets, n.freq)
	}
}

func hitRate(hits, misses int64) float64 {
	total := hits + misses
	if total == 0 {
		return 0
	}
	return float64(hits) / float64(total)
}
