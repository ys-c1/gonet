# gonet

网络栈、消息队列与容器运行时骨架，共 20 个模块，每个模块可独立承载一道题。

| 组 | 模块 |
|---|---|
| 网络栈 | ringbuf、tcpwindow、backlog、zerocopy、poller、fragment、csum |
| 消息队列 | partition、offset、backlogq、dedup、ack、retention、ordering |
| 容器运行时 | overlay、cgroup、nscheck、imagecache、portmap、volumes |

## 积压告警与消费（backlogq）

针对"积压 200 万条才告警、消费端内存 3.2GB、告警时延 40 分钟"的事故，`backlogq` 提供：

- `Counter`：原子积压计数，并发生产/消费下 `生产-消费=积压` 精确（`-race` 验证）；
- `Monitor`：默认积压 10 万条告警、每 10 秒检查（告警时延 ≪ 1 分钟），带滞回（10 万告警 / 8 万恢复），阈值线附近长期振荡不告警风暴；
- `Pipeline`：固定容量有界缓冲，满则背压拒绝，内存 O(capacity) 与积压规模解耦（远低于 512MB）；批量消费实测约 100 万条/秒（要求 ≥ 5 万），消费路径 0 分配。
