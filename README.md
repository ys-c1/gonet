# gonet

网络栈、消息队列与容器运行时骨架，共 20 个模块，每个模块可独立承载一道题。

| 组 | 模块 |
|---|---|
| 网络栈 | ringbuf、tcpwindow、backlog、zerocopy、poller、fragment、csum |
| 消息队列 | partition、offset、backlogq、dedup、ack、retention、ordering |
| 容器运行时 | overlay、cgroup、nscheck、imagecache、portmap、volumes |

## connpool 连接池

`internal/connpool` 把连接池的名额做成硬约束：存活连接（在用 + 空闲）恒 ≤ `New` 给定的
名额，空闲上限可配；`Get` 非阻塞（耗尽返回 `ErrFull`），`Acquire/AcquireTimeout`
在耗尽时排队，归还直接移交给队首等待者，不轮询、不惊群。`Put` 校验连接确实在用，
`Discard` 废弃失效连接并立刻顶替排队者。`Stats()` 给出 `Created/Discarded/Acquired/
Reused/Queued/...` 的一致快照与 `ReuseRatio()`、`AvgAcquireWait()` 口径。

验收（全量测试、`-race`、基准、名额 200 的 SLO 负载）：

```bash
make verify-connpool   # 等价于 bash scripts/verify_connpool.sh
# 或只跑量化门槛程序：
go run ./cmd/connpoolverify -report reports/connpool/accept.json
```

最近一次本机结果（Go 1.26.8 / linux-amd64）：250 路并发抢 200 名额持续 5s，
峰值存活/在用均为 200，复用率 0.999，窗口内新建 0 条（0/分钟，门槛 1200），
取用实测平均等待 0.74ms（门槛 5ms）；名额耗尽边界 64 个等待者逐个精确移交、
零重复发放，耗尽路径吞吐与名额充裕时相当（比值 0.94）；进程 RSS 约 10.2MiB（门槛 128MiB）。
原始输出见 `reports/connpool/verify.log` 与 `reports/connpool/accept.json`。
