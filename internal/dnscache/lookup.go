package dnscache

import (
	"context"
	"fmt"
	"net"
)

// SystemLookup 是基于本机 net.DefaultResolver 的上游解析函数，
// 可直接传给 NewResolver：
//
//	r := dnscache.NewResolver(dnscache.SystemLookup, 60*time.Second)
//	addr, err := r.Resolve(ctx, "example.com")
//
// 它返回第一个地址；缓存层负责 TTL、合并与计数，真实 DNS 的慢/抖动
// 被单飞与缓存挡在热路径之外。
func SystemLookup(ctx context.Context, host string) (string, error) {
	addrs, err := net.DefaultResolver.LookupHost(ctx, host)
	if err != nil {
		return "", err
	}
	if len(addrs) == 0 {
		return "", fmt.Errorf("dnscache: host %q resolved without addresses", host)
	}
	return addrs[0], nil
}

// LookupHost 是 SystemLookup 的语义化别名，返回全部地址中第一个可用项的便捷封装。
var _ LookupFunc = SystemLookup
