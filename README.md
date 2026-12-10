# gonet

网络栈、消息队列与容器运行时骨架，共 20 个模块，每个模块可独立承载一道题。

| 组 | 模块 |
|---|---|
| 网络栈 | ringbuf、tcpwindow、backlog、zerocopy、poller、fragment、csum |
| 消息队列 | partition、offset、backlogq、dedup、ack、retention、ordering |
| 容器运行时 | overlay、cgroup、nscheck、imagecache、portmap、volumes |

## dedup：滑动去重窗口（本题模块）

`internal/dedup` 解决消息重复投递的幂等判定。题面事故是同一批消息重复投递
1200 次窗口内一次没拦住、进程重启后窗口清空又放过 8000 条。基线实现只有
一张 `map[string]int`，无锁、无持久化、过期键靠调用方手动全表扫描。

实现要点：

- 边界口径与原 `TestWindow` 完全一致：`now-at < ttl` 判重，`now-at == ttl`
  即过期；重复投递不刷新首次时间戳，过期后再投开启新纪元。
- 16 个 FNV-1a 哈希分片，每片独立 `sync.Mutex`、精确映射
  `map[string]int64` 与 FIFO 纪元队列。判定热路径只有哈希、一次加锁映射
  查询和原子计数，基准约 27ns/op、0 分配。
- 过期淘汰沿队列队首增量进行，单次 `Seen` 有 32 个节点的预算，`Prune`
  排空全部过期纪元；队列带 head 压缩，长跑下键数与内存稳定在 ttl 量级，
  不随投递步数增长。
- `Checks/Accepted/Duplicates/Pruned` 用原子计数维护，并发投递后与各调用方
  返回值聚合逐项一致；`go test -race` 覆盖 16 worker 并发场景。
- 持久化：`NewFile(ttl, path)` / `LoadFile(path)` / `Save` / `Close` 读写
  带魔数 `GONETDUP`、版本号、CRC32-IEEE 的二进制快照，临时文件 + fsync +
  原子 rename；损坏或截断直接报错而不是静默清空。重启后 `LoadFile` 恢复
  时间戳并按 at 重建淘汰队列，窗口内重复依然全拦。

API 保持基线签名不变：`New(ttl int) (*Window, error)`、
`Seen(key string, now int) bool`、`Prune(now int) int`、`Len() int`，
另加 `Stats()` 与持久化方法。`now` 与 `ttl` 共用同一种单调逻辑时间单位。

一键验收（仓库内脚本，所有断言与指标门禁都在其中，失败返回非零）：

```bash
make dedup-check          # 等价于 bash scripts/dedup-check.sh
```

脚本依次执行 `go vet`、`go test -race -count=1 ./internal/dedup/...`、
benchmark、`go run ./cmd/dedupdemo all`（1200 次事故复现、重启 8000、
延迟分位、64MiB 内存门禁、16 worker 计数、长跑与朴素 map 对照），最后用
两个独立进程做真实重启验证：

```bash
make dedup-restart        # seed 进程写快照退出，verify 新进程加载并拦 8000 条
```

也可以单独跑：

```bash
go test -count=1 -v ./internal/dedup/          # 全部需求测试
go test -race -count=1 ./internal/dedup/        # 竞态检测
go test -run '^$' -bench=. -benchtime=300ms ./internal/dedup/
go run ./cmd/dedupdemo all                      # 指标与门禁演示
```

本机实测（Intel i7-13620H / Go 1.26.8 / WSL2，来自 `scripts/dedup-check.sh`
的一次完整运行，脚本可重复跑出同口径结果）：20000 键 × 1200 轮共 2400 万次
判定约 0.67s（约 3557 万次/秒），放行 20000、拦截 23,980,000，计数精确；
seed/verify 两个独立进程验证重启后 8000 条重复全部拦截；重复命中延迟
avg=57ns、p99=122ns、max=53.8µs，远低于 1ms（benchmark 热路径约 27ns/op、
0 分配）；20 万存活键强制 GC 后进程 VmRSS=21.66MiB（HeapAlloc 15.21MiB），
低于 64MiB；16 worker 32 万次并发计数与返回值聚合完全一致；10 万步长跑
Len 峰值稳定在 1000（ttl），前后段单步耗时比 0.76x，朴素无淘汰 map 增长
到 100000 且末尾全表 Prune 约 3.54ms，本实现队列增量排空约 2.6µs。

