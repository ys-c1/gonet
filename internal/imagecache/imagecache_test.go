package imagecache

import "testing"

func TestEvict(t *testing.T) {
	c := New(100)
	c.Put(Layer{Digest: "a", Size: 40})
	c.Put(Layer{Digest: "b", Size: 40})
	c.Put(Layer{Digest: "c", Size: 10})
	_, _ = c.Get("a")
	_, _ = c.Get("b")
	victim, evicted := c.Put(Layer{Digest: "d", Size: 30})
	if !evicted || victim != "c" {
		t.Fatalf("应淘汰最少使用的 c：%q %v", victim, evicted)
	}
	if c.Used() > 100 {
		t.Fatalf("不应超容：%d", c.Used())
	}
	if _, ok := c.Get("a"); !ok {
		t.Fatal("使用过的层应保留")
	}
	if _, ok := c.Put(Layer{Size: 10}); ok {
		t.Fatal("空摘要不应接受")
	}
}
