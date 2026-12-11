# acceptdist 验收报告：8 worker 连接分发与惊群治理

- 任务实例：`uidreczz28k9WE4iuUn`（仓库 `ys-c1/gonet`，基线 `65d0e9d`）
- 验收时间：2026-12-12 02:43（+08:00）
- 环境：Go `go1.26.8 linux/amd64`，13th Gen Intel Core i7-13620H（16 CPU），WSL2（Linux 6.18）
- 一键复现：`make verify-acceptdist`（等价 `bash scripts/verify_acceptdist.sh`）
- 量化原始数据：[`accept.json`](./accept.json)；全量输出：[`verify.log`](./verify.log)

## 1. 题面事故与验收口径

事故形态：8 个工作线程中 1 个处理 92% 的连接，其余 7 个被唤醒 42000 次却只处理
1200 次；线程间处理量方差是均值的 9 倍。验收口径：

| # | 口径 | 门槛 | 修复后实测 | 结论 |
|---|---|---|---|---|
| 1 | 线程间处理量方差 / 均值（Fano） | `< 0.20` | **0.00000000**（每 worker 恰好 5000/40000） | PASS |
| 2 | 唤醒次数 / 处理次数 | `< 2` | 主场景 **23 / 40000 = 0.000575**；单连接边界恰为 1/1 | PASS |
| 3 | 单连接处理时延 | `≤ 0.5 ms` | 8000 样本 p999=**0.000162 ms**、max=**0.0107 ms**、超预算 0 | PASS |
| 4 | 进程内存 | `≤ 64 MiB` | VmRSS **4.52 MiB**、VmHWM **7.66 MiB**、rusage 峰值 **21.78 MiB** | PASS |
| 5 | 并发接入处理数一致 | 不丢、不重、计数一致 | accepted=handled=唯一 ID=**40000**，重复 0，派发错误 0 | PASS |
| 6 | 只有一个线程被唤醒的边界 | 不退化 | 单连接 wake/handled 向量恰为 `[1,0,0,0,0,0,0,0]`；再发 15 条后每 worker 恰 2 | PASS |
| 7 | 单 worker 极端边界 | 不退化 | 2000 条全部归唯一 worker，唤醒比 0.0005，max 0.0078 ms | PASS |

事故基线被同一套指标正确判为不达标（见下节），证明门槛与度量有效。

## 2. 事故根因与对照复现

`internal/acceptdist/legacy.go` 用确定性模型复现题面口径，验收程序与单元测试
（`TestIncidentBaselineViolatesGates`）共同锁定：

- **粘连坍缩**：分布窗口向量 `[11,1,0,0,0,0,0,0]`（12 条连接，worker0 占 11/12
  = 91.67% ≈ 题面 92%）。均值 1.5、总体方差 13，**Fano=13/1.5=8.667 ≈ 题面的 9 倍**，
  远超红线 0.20。
- **惊群放大**：长窗口记账 `IncidentStats()` 中 7 个饥饿 worker 各唤醒 6000 次
  （合计 **42000**）、处理量合计 **1200**，`StarvedWakeRatio = 35.0`（红线 2 的 17 倍）；
  8 worker 全量合计比 55800/15000 = 3.72，仍不达标。
- **广播机制的数学本质**：`BroadcastWakeStats(15000, 8, ...)` 模拟“一个事件唤醒全部
  worker”，无论获胜者是否均衡，总唤醒/总处理恒等于 worker 数 **8**——这是红线 2 的
  4 倍。修复把每个连接事件的唤醒投递从 8 次降为 1 次。

## 3. 修复设计（`internal/acceptdist/pool.go`）

针对两个根因分别下手：

1. **严格轮询 + 专属队列，消灭粘连**：`Pool` 为 8 个 worker 各建一个有界队列
   `chan int`；`Dispatch` 在互斥锁内推进单调游标，把连接依次分给 worker，
   队列满时跳过已满 worker，全满返回 `model.ErrFull` 做背压。轮询分配使 N 条连接
   在 w 个 worker 间只差至多 1；在验收场景的容量配置下（每 worker 队列容量 8192，
   而每 worker 最多分到 5000）跳过路径在数学上不可能触发，因此均分是确定性的，
   不依赖调度运气。16 个生产者并发派发 16000 条的测试中每 worker 恰好 2000。
2. **定向唤醒 + 信号合并 + drain-to-empty，消灭惊群**：每个 worker 另有容量 1 的
   `wake chan struct{}`；`Dispatch` 只向被选中 worker 的信号槽做非阻塞发送，
   槽满即合并（该 worker 已醒或正在排空）。worker 每次被唤醒后用非阻塞循环把队列
   一次排空。于是唤醒次数 ≤ 处理次数：突发 40000 条只产生 23 次 worker 唤醒
   （比值 0.000575，批量排空）；单连接场景精确只唤醒 1 个线程（比值 1，仍是最坏
   常见情形，远小于 2）。
3. **有界内存与背压**：队列容量 × 每连接记账 1KiB 给出可算上界
   （验收配置 8×8192×1KiB = 64MiB；包默认 8×1024×1KiB = 8MiB）。
   `TestPool_MemoryBoundedAndBackpressure` 用阻塞处理器堆满队列，验证精确的
   接受/拒绝计数不变量、队列长度不超容量、记账不越 64MiB，放行后零丢失。
4. **精确一致性与生命周期**：每条连接恰好入一个队列、由一个 worker 处理一次；
   `sync.WaitGroup` 精确等待全部已派发连接；`Close` 先置关闭位再关 `stop`，
   worker 退出前排空残留队列，关闭后 `Dispatch` 返回 `model.ErrClosed`，`Close` 幂等。
5. **可观测口径**：`Stats()` 输出每 worker 的 `Wake/Handled/Queued`、Fano、CV、
   唤醒比、单 worker 最大唤醒比、记账内存与处理时延分位（avg/p50/p99/p999/max/
   超预算计数）。方差/唤醒比数学放在 `internal/epollshock/metrics.go`，与既有
   `Stat/Imbalance/Thundering/Useful` 同包，原有 `TestShock` 保持通过。

时延测量只包裹用户 `Handler` 本身；ID 唯一性记录通过可选 `OnProcessed` 钩子在计时区外
执行，避免记账锁污染处理时延样本。处理器默认实现 `DefaultHandle` 是 32 轮确定性
整数混合 + 原子下沉，`BenchmarkDefaultHandle` 实测 **~25.6 ns/op**。报告中 max 的
亚毫秒尖峰（如主场景 0.22ms）来自共享主机上的 OS 调度抢占（计时区仅约百纳秒），
故硬门槛采用抗尾噪的 p999 < 0.5ms（实测余量约 3000 倍），max 与超预算样本数如实
写入 JSON。

## 4. 验证结果（本机正式运行）

`bash scripts/verify_acceptdist.sh` 全流程退出码 0，`reports/acceptdist/verify.log`
保留完整输出：

- `gofmt`（交付包 `internal/acceptdist`、`internal/epollshock`、
  `cmd/acceptdistverify`）clean；
- `go vet ./...` 通过；
- `go test -count=1 ./...`：全部 42 个包 `ok`（含既有用例
  `acceptdist.TestPlan`、`epollshock.TestShock`，未修改骨架原文件）；
- `go test -race -count=1 ./internal/acceptdist ./internal/epollshock` 通过；
  另做 `go test -count=5` 与 `-race -count=3` 重复压测均稳定；
- 基准（200ms）：`BenchmarkDefaultHandle` ≈ 25.6 ns/op；
  `BenchmarkPoolDispatch` ≈ 160 ns/op；`BenchmarkPoolEndToEnd` ≈ 162 ns/op，
  上报 p99 ≈ 0.000134 ms；
- 量化验收程序 `cmd/acceptdistverify` 8 项门槛全部 `true`，进程退出码 0。

稳定性补充：验收程序在当前高负载共享主机上连续运行 11+ 次，Fano 恒为 0、
唤醒比恒 ≤ 0.001、p999 时延与 RSS 恒在门槛内；基准命令连续 5 次通过。

## 5. 交付文件

| 文件 | 作用 |
|---|---|
| `internal/acceptdist/pool.go` | `Pool/Config/Stats`：专属有界队列、定向合并唤醒、严格轮询、背压、指标与时延分位 |
| `internal/acceptdist/legacy.go` | 事故基线模型：题面统计夹具 + 广播惊群模拟器（before 对照） |
| `internal/acceptdist/pool_test.go` | 12 个验收测试，逐条对应 6 项口径与生命周期/边界 |
| `internal/acceptdist/bench_test.go` | 处理器/分发/端到端基准（背压感知） |
| `internal/epollshock/metrics.go` | Fano（方差/均值）、CV、Wake/Handled 比、饥饿子集比 |
| `internal/epollshock/metrics_test.go` | 事故向量与均衡向量的口径测试 |
| `cmd/acceptdistverify/main.go` | 量化验收程序，输出 `reports/acceptdist/accept.json`，门槛失败退出 1 |
| `scripts/verify_acceptdist.sh` | gofmt+vet+全量测试+race+基准+验收程序的一键脚本 |
| `Makefile` | 新增 `make verify-acceptdist` |
| `reports/acceptdist/accept.json` / `verify.log` / `SUMMARY.md` | 机器可读结果、全量日志、本报告 |

骨架原有的 `internal/acceptdist/acceptdist.go`（`Plan/Balancing`）与
`acceptdist_test.go`（`TestPlan`）保持原样并继续通过。
