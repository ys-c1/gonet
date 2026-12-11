package dnscache

import "testing"

func TestCacheTTL(t *testing.T) {
	c := New()
	c.Put("a", "1.1.1.1", 0, 10)
	if v, ok := c.Get("a", 5); !ok || v != "1.1.1.1" {
		t.Fatalf("应命中：%s %v", v, ok)
	}
	if _, ok := c.Get("a", 20); ok {
		t.Fatal("过期不应命中")
	}
	if n := c.Purge(20); n != 1 {
		t.Fatalf("应清理 1 条：%d", n)
	}
	h, m := c.Stats()
	if h != 1 || m != 1 {
		t.Fatalf("统计不对：%d %d", h, m)
	}
}
