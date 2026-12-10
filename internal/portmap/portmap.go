// Package portmap 管理主机端口映射与冲突。
package portmap

import "gonet/internal/model"

// Rule 是一条映射。
type Rule struct {
	HostPort int
	Container int
	Proto    string
}

// Table 是映射表。
type Table struct {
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
	if _, ok := t.rules[k]; ok {
		return model.ErrConflict
	}
	t.rules[k] = r
	return nil
}

// Remove 删除映射。
func (t *Table) Remove(proto string, port int) error {
	k := key(proto, port)
	if _, ok := t.rules[k]; !ok {
		return model.ErrNotFound
	}
	delete(t.rules, k)
	return nil
}

// Lookup 查找容器端口。
func (t *Table) Lookup(proto string, port int) (int, bool) {
	r, ok := t.rules[key(proto, port)]
	return r.Container, ok
}
