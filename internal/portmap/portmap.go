// Package portmap 管理主机端口映射与冲突。
//
// Table 的 map 读写由 RWMutex 保护：多个命名空间并发启动、或同一个
// （共享的）网络端口空间被并发绑定时，Add/Remove/Lookup 都可安全
// 并发调用；同协议同主机端口的冲突判定与写入在同一临界区内完成，
// 不会出现两个调用者都判定“空闲”后互相覆盖。
package portmap

import (
	"sync"

	"gonet/internal/model"
)

// Rule 是一条映射。
type Rule struct {
	HostPort  int
	Container int
	Proto     string
}

// Table 是映射表。
type Table struct {
	mu    sync.RWMutex
	rules map[string]Rule
}

// New 建表。
func New() *Table { return &Table{rules: map[string]Rule{}} }

func key(proto string, port int) string { return proto + "/" + itoa(port) }

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var b []byte
	for n > 0 {
		b = append([]byte{byte('0' + n%10)}, b...)
		n /= 10
	}
	return string(b)
}

// Add 添加映射，冲突返回 ErrConflict。
func (t *Table) Add(r Rule) error {
	if r.HostPort <= 0 || r.Container <= 0 || r.Proto == "" {
		return model.ErrBadOption
	}
	k := key(r.Proto, r.HostPort)
	t.mu.Lock()
	defer t.mu.Unlock()
	if _, ok := t.rules[k]; ok {
		return model.ErrConflict
	}
	t.rules[k] = r
	return nil
}

// Remove 删除映射。
func (t *Table) Remove(proto string, port int) error {
	k := key(proto, port)
	t.mu.Lock()
	defer t.mu.Unlock()
	if _, ok := t.rules[k]; !ok {
		return model.ErrNotFound
	}
	delete(t.rules, k)
	return nil
}

// Lookup 查找容器端口。
func (t *Table) Lookup(proto string, port int) (int, bool) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	r, ok := t.rules[key(proto, port)]
	return r.Container, ok
}
