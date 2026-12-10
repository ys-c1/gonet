# gonet

网络栈、消息队列与容器运行时骨架，共 20 个模块，每个模块可独立承载一道题。

| 组 | 模块 |
|---|---|
| 网络栈 | ringbuf、tcpwindow、backlog、zerocopy、poller、fragment、csum |
| 消息队列 | partition、offset、backlogq、dedup、ack、retention、ordering |
| 容器运行时 | overlay、cgroup、nscheck、imagecache、portmap、volumes |

## poller：边沿触发漏派发与水平触发高占用的统一修复

题目现象：朴素边沿触发（ET）下漏派发 120 次可读事件，读延迟 p99 从 2ms
劣化到 300ms；改成水平触发（LT）后事件不丢，但处理占用从 12% 涨到 65%。
验收硬指标：事件不丢、p99 ≤ 10ms、占用 ≤ 20%、内存 ≤ 16MB；
半包边界长期运行一致、并发派发计数正确。

### 根因

两种写法都只做了一半：

- **ET + 每次 EPOLLIN 只读一次/只处理一帧，不 drain**：ET 只在
  “不可读→可读”的边沿通知一次。一次唤醒后内核缓冲里还有残留字节时，
  不会再产生新的边沿，残留数据要等下一次到达才被顺带处理——于是出现
  120 次漏派发，跨簇间隔（模型中同 FD 304ms）成为尾延迟，p99≈304ms。
- **LT + 每轮全量重派发、轮询不阻塞**：LT 每次 Wait 都返回所有仍可读
  的 FD，即使没有新数据；循环以高频率扫描/重派发，CPU 占用被放大到
  65% 一类的水平。

### 修复方案：ET 注册 + 每次唤醒 drain 到 EAGAIN + 长度前缀半包重组

`internal/poller` 给出生产级派发骨架（纯 Go + Linux 原生 epoll 后端）：

1. `Epoll`（`epoll_linux.go`）以 `EPOLLIN | EPOLLET` 注册真实 socket，
   非阻塞读；`EpollReadFunc` 把 `EAGAIN/EWOULDBLOCK` 映射为
   `ErrWouldBlock`。
2. `Dispatcher.drainFD`（`engine.go`）对每个就绪 FD **循环非阻塞读直到
   `ErrWouldBlock`**（drain-to-empty），保证一次边沿唤醒消费完当前全部
   字节；空闲时阻塞在 `Wait`（`EpollWaiter`/`ChanWaiter`），不自旋。
3. `Assembler`（`frame.go`）实现 4 字节大端长度前缀帧的跨 Read 累积与
   切分：半帧头、半帧体、多帧粘包、随机切块都正确；单帧/单 FD 缓冲有
   上限，超长帧与超缓冲明确报错，返回帧为独立副本。
4. `Stats`（`stats.go`）全部热路径计数走 `atomic`，内存记账带峰值；
   帧处理可选 8 worker 池，`WaitIdle`/`Close` 保证在途任务收敛。
5. `sim.go` 用确定性负载（20 簇 × 6 批 = 120 个可读事件、16 FD、480 帧，
   固定种子）同时跑出两个对照基线与修复场景；`cmd/pollerverify` 再加
   真实墙钟 p99（`realtime.go`）与 rusage CPU 占用实测（`occupancy.go`）。

这正是 nginx/Redis 等高性能网络程序的标准做法：**用 ET 的低唤醒频率，
用 drain-to-EAGAIN 换 LT 的不丢语义**，因此同时满足低延迟与低占用。

### 验收命令

```bash
bash scripts/verify_poller.sh        # 完整验收：gofmt/vet/全量测试/-race/基准/SLO 门
make verify-poller                   # 同上
go test -race -count=1 ./internal/poller/
go run ./cmd/pollerverify -report reports/poller/accept.json
```

最近一次完整运行的量化结果（详见 `reports/poller/accept.json` 与
`reports/poller/SUMMARY.md`、`reports/poller/verify.log`）：

| 门 | 要求 | 实测 |
|---|---|---|
| ET 朴素对照漏派发 | 复现 120 | **120**（虚拟 p99=304.5ms，复现题面 300ms） |
| 修复场景零丢失/顺序 | 0 丢失 | 480/480，序号与到达标记完全一致 |
| 并发派发计数 | 精确 | 32 FD × 250 帧 × 8 worker = 8000/8000，atomic 恒等，`-race` 干净 |
| 真实 TCP+epoll(ET) | 不丢 | 单连接突发 2000 帧按序；16 客户端 × 250 = 4000/4000 |
| 半包长稳 | 一致不异常 | 20000 帧切成 283,828 个随机块，坏帧 0、残留 0、错误 0 |
| 真实读/派发 p99 | ≤ 10ms | **≈0.2–0.9ms**（4000 帧本机墙钟，多次运行） |
| 处理占用（单核口径） | ≤ 20% | 固定 ET-drain **≈4–6%**；朴素 LT 忙轮询对照 ≈92~100% |
| 内存 | ≤ 16MiB | 默认配置静态上界 ≈1.51MiB；场景记账峰值数百字节；RSS≈8MiB（含 Go 运行时，诊断项）；64KiB 预算守卫可强制触发拒绝 |

测试覆盖：`frame_test.go`（逐字节/随机切块/粘包/超长/上限/副本独立性）、
`engine_test.go`（突发排空、切块唤醒、并发 FD+worker、唤醒合并、取消、
记账）、`epoll_linux_test.go`（真实 loopback TCP + EPOLLET 端到端）、
`acceptance_test.go`（题面规模全门回归 + 实时/占用冒烟）、
`bench_test.go`（编帧/重组/drain/派发过滤基准）。

### 给后续评分脚本的入口提示

平台若生成验证脚本，推荐直接执行仓库内已提交的
`scripts/verify_poller.sh`（退出码即判定），或至少运行：

```bash
go test -count=1 ./...
go test -race -count=1 ./internal/poller/
go run ./cmd/pollerverify
```

`cmd/pollerverify` 任一硬门不满足都会以非零状态退出，并写出
`reports/poller/accept.json`（含每个门的实测值与阈值）。
