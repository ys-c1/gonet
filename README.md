# gonet

网络栈、消息队列与容器运行时骨架，共 20 个模块，每个模块可独立承载一道题。

| 组 | 模块 |
|---|---|
| 网络栈 | ringbuf、tcpwindow、backlog、zerocopy、poller、fragment、csum |
| 消息队列 | partition、offset、backlogq、dedup、ack、retention、ordering |
| 容器运行时 | overlay、cgroup、nscheck、imagecache、portmap、volumes |

## 命名空间网络隔离整改（nscheck + portmap + cmd/nsverify）

事故：四个容器名义上分属四个命名空间，但 `Net` 维度共用同一个标识，
四个容器落在同一网络端口空间，同端口绑定累计冲突 120 次；旧的
`Isolated/Shared` 只能逐对比较、没有报告，定位花了两小时；旧启动路径
约 300ms。验收线：隔离可检出、共享维度为 0、启动 ≤100ms、内存 ≤16MB、
并发启动检测一致、命名空间边界长期运行不异常。

### 改动落点

- `internal/nscheck`
  - `report.go`：纯函数 `Audit([]Named) Report` 做全量两两比对，输出
    精确到“维度 + 共享标识 + 涉事名字”的 `Violation`、逐对 `PairResult`、
    计数与确定性 `Canonical()`/中文 `Text()`。相同输入结论逐字一致，
    可并发调用。事故拓扑（4 个 Net 同为 `net-shared`）一次审计即定位
    唯一 net 共享组、成员 4 个、6 对组合全部命中。
  - `manager.go`：并发安全（RWMutex）的身份分配/注册中心。`Provision`
    为每个容器分配四维各自唯一的标识（`ns-{pid,net,mount,uts}-NNNNNN`，
    模拟 `/proc/<pid>/ns/<type>` inode 身份），`Register` 对自带标识做
    四维非空与全局唯一准入；`Release` 清除记录与唯一索引。所有成功注册
    的拓扑共享维度恒为 0。`Snapshot` 按 ID 排序保证审计输入确定。
  - `rss_linux.go`：读取 `/proc/self/status` 的 VmRSS，供内存口径验收。
  - 测试：`report_test.go`（检出/零值/排序/确定性）、`manager_test.go`
    （生命周期/冲突/索引释放）、`concurrency_test.go`（64 worker 并发
    启动 + 启动期读者 + 32 路稳定审计逐字一致）、`soak_test.go`
    （3000 轮边界 churn + 并发读者 + 计数/泄漏/退化断言）、
    `requirements_test.go`（100ms 启动预算、核心内存、题面数字回归）、
    `bench_test.go`。
- `internal/portmap/portmap.go`：map 表加 `sync.RWMutex`，
  Add/Remove/Lookup 并发安全；冲突判定与写入在同一临界区，不静默覆盖。
  `concurrency_test.go` 覆盖同端口抢占（恰好 1 胜）、异端口并发增查、
  增删 churn。骨架原有 `portmap_test.go` 行为不变。
- `cmd/nsverify/main.go`：端到端验收工具，重演事故并逐项核对七条口径，
  全部 PASS 退出码 0，任一 FAIL 退出码 1。参数：
  `-workers`、`-startup-runs`、`-soak`、`-startup-ms`、`-memory-mb`。
  配套 `main_test.go` 用缩小参数跑完整流水线。
- `Makefile` 增加 `race`、`verify-ns`、`bench-ns` 目标。

### 一键验收

```bash
make verify-ns                 # = go run ./cmd/nsverify，默认参数，退出码即结论
go test ./...                  # 全模块测试
go test -race -count=1 ./...   # 全模块竞态检测（已通过）
go test -bench=. -run='^$' ./internal/nscheck/... ./internal/portmap/...
```

本机实测（WSL2 Ubuntu，Go 1.26.8，16 CPU，普通构建）：

| 验收项 | 要求 | 实测 |
|---|---|---|
| 事故拓扑检出 | 精确定位 net 共享 | 1 个 net 共享组，成员 web-1..4，6 对命中 |
| 120 次端口冲突 | 全部 ErrConflict、零覆盖 | 顺序重演冲突=120，原映射 80→80 完好；64 路抢占 1 胜 63 冲突 |
| 整改后共享维度 | = 0 | `Audit` Isolated=true、groups=0；4 张独立端口表同绑 8080 全成功 |
| 单次引导耗时 | ≤ 100ms | 冷启动 81µs，100 次采样中位 12µs、p99/max 40µs |
| 进程内存 | ≤ 16MiB | 验收进程稳态 VmRSS=4MiB（二进制 2.8MB） |
| 并发启动检测 | 结论一致 | 32/64 worker 栅栏并发启动零失败，启动期审计零脏快照，32 路 Canonical 一致 |
| 边界长期运行 | 不异常 | 5000 轮（2 万次 Provision/Release + 1.1 万次并发审计）计数全自洽、堆增长 0、goroutine 不泄漏、单轮中位 6.1µs→4.2µs 不退化；加重到 20000 轮三次重复同样全过 |

默认验收进程整体墙钟约 51ms（含 Go 启动与全部场景）。
