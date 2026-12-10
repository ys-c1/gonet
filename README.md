# gonet

网络栈、消息队列与容器运行时骨架，共 20 个模块，每个模块可独立承载一道题。

| 组 | 模块 |
|---|---|
| 网络栈 | ringbuf、tcpwindow、backlog、zerocopy、poller、fragment、csum |
| 消息队列 | partition、offset、backlogq、dedup、ack、retention、ordering |
| 容器运行时 | overlay、cgroup、nscheck、imagecache、portmap、volumes |

## ordering 模块

`internal/ordering` 负责分区内严格有序交付。`Sequencer` 每个分区维护期望序号，
只交付连续序号；早到的更大序号进入有界缓冲，缺口补齐后立即按序释放。
默认单分区缓冲 65536 条、全局自有缓冲上限 64MiB（`MaxBufferBytes`），
超限返回 `model.ErrFull` 向上游背压，不丢事件。

验收：`./scripts/verify_ordering.sh`（全量测试、`-race`、基准与 SLO 负载），
量化结果写入 `reports/ordering/accept.json`。
