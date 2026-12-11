# gonet

网络栈、消息队列与容器运行时骨架，共 20 个模块，每个模块可独立承载一道题。

| 组 | 模块 |
|---|---|
| 网络栈 | ringbuf、tcpwindow、backlog、zerocopy、poller、fragment、csum |
| 消息队列 | partition、offset、backlogq、dedup、ack、retention、ordering |
| 容器运行时 | overlay、cgroup、nscheck、imagecache、portmap、volumes |

## tlssession 会话票据（第二批）

`internal/tlssession` 管理 TLS 会话复用票：`Put` 签发票据（`Max` 为复用上限、
`Expire` 为整数时钟过期时刻），`Resume(id, now)` 在锁内原子完成“存在且未过期且
`Uses < Max`”的判断与自增，并发握手下同一张票恰好放行 `Max` 次。`Purge(now)`
批量清理过期票，`New(WithCap(n))` 提供 LRU 条数上限，`Stats()` 给出复用、
拒绝分类、淘汰与耗时的一致快照。

验收（全量测试、`-race -count=3`、基准、cap=2/过期 120/60ms/32MiB 门槛负载）：

```bash
make verify-tlssession   # 等价于 bash scripts/verify_tlssession.sh
# 或只跑量化门槛程序：
go run ./cmd/tlssessionverify -report reports/tlssession/accept.json
```

最近一次本机结果（Go 1.26.8 / linux-amd64）：256 路×256 次并发复用 Max=2
票据，成功恰好 2 次且 worker 观测、Store 总账、票据 Uses 三路一致；120 张过期票
加 120 次同票突发及真实 80ms TTL 并发全部被拒（成功 0）；65536 次 Resume 的
p99 为 1.21ms、端到端握手 p99 0.09ms（门槛 60ms）；十万级签发 churn 后进程
RSS 5.65MiB、VmHWM 11.98MiB（门槛 32MiB）；上限到顶后 4096 次并发突发零
放行，拒绝/成功串行吞吐比 0.98（边界不退化）。基线无锁交错回放稳定复现
“上限 2 放行 6 次、丢更新 5 次”。原始输出见 `reports/tlssession/verify.log`、
`reports/tlssession/accept.json` 与 `reports/tlssession/SUMMARY.md`。
