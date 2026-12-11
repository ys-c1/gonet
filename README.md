# gonet

网络栈、消息队列与容器运行时骨架，共 20 个模块，每个模块可独立承载一道题。

| 组 | 模块 |
|---|---|
| 网络栈 | ringbuf、tcpwindow、backlog、zerocopy、poller、fragment、csum |
| 消息队列 | partition、offset、backlogq、dedup、ack、retention、ordering |
| 容器运行时 | overlay、cgroup、nscheck、imagecache、portmap、volumes |

## acceptdist 连接分发与惊群治理（8 worker 事故变体）

`internal/acceptdist` 处理这道题：8 个工作线程里 1 个处理 92% 的连接，其余 7 个
唤醒 42000 次却只处理 1200 次，线程间处理量方差是均值的 9 倍。根因是**分发粘连**
（亲和/游标坍缩到单个 worker）叠加**广播式惊群**（一个事件唤醒全部线程，多数唤醒
无活可干）。

修复在 `Pool`：每个 worker 拥有独立有界队列与容量 1 的**定向唤醒信号**（槽满合并），
`Dispatch` 持互斥锁按严格轮询把连接只投给一个 worker、只唤醒这一个线程；worker
被唤醒后 drain-to-empty 批量排空，因此 Wake ≤ Handled。队列有界、全满返回
`model.ErrFull` 背压；`WaitConns` 精确等待，`Close` 排空残留。`internal/epollshock`
新增 `VarianceToMean`（方差/均值 Fano）、`CoefficientOfVariation`、
`WakeHandledRatio`、`StarvedWakeRatio` 口径。事故基线由 `legacy.go` 确定性复现
（分布 `[11,1,0,0,0,0,0,0]` Fano=8.667；饥饿唤醒比 42000/1200=35；纯广播比=8），
与修复后的实测形成对照。

验收口径与本机结果（Go 1.26.8 / linux-amd64 / i7-13620H 16C，2026-12-12）：

| 口径 | 门槛 | 实测 |
|---|---|---|
| 线程间处理量方差/均值 | < 0.20 | **0**（40000 条精确均分为每 worker 5000，16 生产者并发） |
| 唤醒/处理之比 | < 2 | **0.000575**（23 次唤醒 / 40000 处理）；单连接边界恰为 1 |
| 单连接处理 | ≤ 0.5 ms | 8000 样本 p999 **0.000162 ms**、max **0.0107 ms**、超预算 0；处理器基准 ~25.6 ns/op |
| 内存 | ≤ 64 MB | VmRSS **4.5 MiB**、VmHWM **7.7 MiB**、rusage 峰值 **21.8 MiB** |
| 并发处理数一致 | 不丢/不重/计数一致 | accepted=handled=唯一 ID=40000，重复 0，错误 0 |
| 仅一个线程被唤醒的边界 | 不退化 | wake/handled 向量精确 `[1,0,…,0]`；再发 15 条后每 worker 恰 2 |
| worker 数=1 边界 | 不退化 | 2000 条全归单 worker，唤醒比 0.0005 |

验收（全量测试、`-race`、基准、40000 连接量化负载）：

```bash
make verify-acceptdist        # 等价 bash scripts/verify_acceptdist.sh
# 或只跑量化门槛程序：
go run ./cmd/acceptdistverify -report reports/acceptdist/accept.json
# 聚焦测试：
go test -v -count=1 ./internal/acceptdist ./internal/epollshock
```

原始输出见 `reports/acceptdist/verify.log`、`reports/acceptdist/accept.json` 与
`reports/acceptdist/SUMMARY.md`。脚本全流程退出码 0，`go test -count=1 ./...`
全部 42 个包通过，`-race` 与重复压测稳定。
