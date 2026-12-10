# gonet

网络栈、消息队列与容器运行时骨架，共 20 个模块，每个模块可独立承载一道题。

| 组 | 模块 |
|---|---|
| 网络栈 | ringbuf、tcpwindow、backlog、zerocopy、poller、fragment、csum |
| 消息队列 | partition、offset、backlogq、dedup、ack、retention、ordering |
| 容器运行时 | overlay、cgroup、nscheck、imagecache、portmap、volumes |

## backlog 连接等待队列

`internal/backlog` 对应内核 accept backlog：定容环形缓冲（默认上限 `DefaultCapacity = 128`），
`Push/Pop/Len/Rejected` 全部并发安全，丢弃按“满边界事件”精确计数，并区分
`RejectedNew`（满则拒新握手）与 `EvictedOld`（丢最旧策略挤出的连接），
`Stats()` 给出计数一致快照，`Latency()` 给出队列等待分布与超过 20ms 的样本数。

验收（全量测试、`-race`、基准、cap=128/burst=2000 的 SLO 负载）：

```bash
make verify-backlog   # 等价于 bash scripts/verify_backlog.sh
# 或只跑量化门槛程序：
go run ./cmd/backlogverify -report reports/backlog/accept.json
```

最近一次本机结果（Go 1.26.8 / linux-amd64）：2000 突发三轮全部 2000/2000 建连成功，
p99 时延最差 0.026ms（门槛 20ms），丢弃计数与调用方观测逐轮一致；
队列固定占用 4 KiB，验证进程 RSS 峰值约 4.6 MiB（门槛 16 MiB）；
两种溢出策略各 3 秒、数千万次操作的满边界长稳记账恒等式全部成立、无 goroutine 泄漏。
原始输出见 `reports/backlog/verify.log` 与 `reports/backlog/accept.json`。
