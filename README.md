# gonet

网络栈、消息队列与容器运行时骨架，共 20 个模块，每个模块可独立承载一道题。

| 组 | 模块 |
|---|---|
| 网络栈 | ringbuf、tcpwindow、backlog、zerocopy、poller、fragment、csum |
| 消息队列 | partition、offset、backlogq、dedup、ack、retention、ordering |
| 容器运行时 | overlay、cgroup、nscheck、imagecache、portmap、volumes |

## offset：消费位点提交（本题模块）

`internal/offset` 管理消费者提交的消费位点。题面事故是并发/乱序提交下
位点回退 1200 次，每次把一个 200 条批次重新消费，合计 24 万条重复消费；
提交往返从 2ms 劣化到 90ms。基线实现只有一张无锁 `map[string]int`，
“比较当前值再写入”不是原子操作：并发提交存在 data race（甚至触发
concurrent map writes 崩溃）与 TOCTOU 丢更新，旧值可以最后写入覆盖新高
水位；且没有任何并发读一致性保证。

实现要点（验收口径逐条对应）：

- **位点只增不减**：16 个 FNV-1a 哈希分片，每片一把 `sync.RWMutex` 与
  精确映射 `map[string]int`。`Commit` 的“比较 + 写入”在同一把分片写锁
  内一次完成：`off < cur` 原子拒绝并返回基线哨兵 `model.ErrConflict`
  （恒等返回，既有 `TestCommit` 用 `==` 断言），`off == cur` 幂等成功，
  `off > cur` 推进。任何并发/乱序/迟到提交都不可能让表内位点倒退。
- **重复消费 0 条**：`offset_acceptance_test.go` 与 `cmd/offsetdemo` 用
  题面固定数字跑确定性事件脚本——1200 轮、每轮一个 200 条批次并注入上一边界
  的迟到陈旧提交：修复后 240000 条消息每条恰好投递一次、重复 0、1200 次
  陈旧提交全部拒绝；同一脚本对“提交即覆盖”的朴素对照精确复现
  1200 次回退 / 240000 条重复，证明场景有区分度。
- **并发一致**：`Committed/Lag/Snapshot` 走读锁，读到的总是某个完整提交后
  的值；16 writer × 2 万全局递增序列 + 8 reader 持续读（约 295 万次）
  观测零倒退，`go test -race` 干净；另有 64 topic 多分片终值一致性测试。
- **提交往返 ≤ 5ms**：热路径只有一次哈希、一次加锁映射访问，基准
  `BenchmarkCommitExistingKey` ≈ 40ns/op、**0 allocs/op**；16 worker
  并发 160 万次 Commit 实测 avg≈0.9µs、p99≈1.8µs（预算 5ms，余量约
  2800 倍）。无历史提交记录、无后台队列、无每提交分配。
- **内存 ≤ 32MB**：表只存每个 topic 的当前位点，内存只随键数增长。
  独立进程装入 20 万键并强制 GC：`HeapAlloc≈11.6MiB`、`VmRSS≈17.4MiB`，
  双指标均低于 32MiB；10 万键 `HeapAlloc≈6.0MiB`。
- **边界长跑不退化**：400 万次边界提交（86% 按 200 批次前推、14% 陈旧
  边界）16 worker 实测前后窗口单 op 耗时退化比 0.75x（缓存预热后更快），
  键数恒为 64、长跑后 `HeapAlloc≈0.4MiB`；200 万次单线程对照退化比
  1.02x。
- **重启重建**：`Snapshot()` 返回逐分片拷贝的一致副本，`Restore()` 在新
  `Store`（等价新进程）中逐键恢复并继续单调提交；`cmd/offsetdemo seed/verify`
  是两个真实进程，JSON 快照跨进程恢复后再扛 8000 次并发陈旧提交，位点
  纹丝不动。

API 保持基线签名不变：`New() *Store`、`Commit(topic string, off int) error`、
`Committed(topic string) (int, bool)`、`Lag(topic string, high int) int`，
另加 `Len()`、`Stats()`、`Snapshot()`、`Restore()`。

一键验收（脚本内所有断言与指标门禁失败即非零退出）：

```bash
make offset-check        # 等价 bash scripts/offset-check.sh
```

脚本依次执行 `go vet`、`go test -race -count=1 ./internal/offset/...`
（事故复现/并发一致/边界长跑/32MB 内存/5ms SLA）、benchmark、
`go run ./cmd/offsetdemo all`（六阶段实测 + 朴素对照）、独立进程
`offsetdemo mem` 双 32MiB 门禁，以及 seed/verify 两个进程的真实重启验证。

也可以单独跑：

```bash
go test -count=1 -v ./internal/offset/        # 全部需求测试（含既有 TestCommit）
go test -race -count=1 ./internal/offset/     # 竞态检测
go test -run '^$' -bench=. -benchtime=300ms ./internal/offset/
go run ./cmd/offsetdemo all                   # 指标与门禁演示
make offset-restart                           # 跨进程快照重启验证
```

最近一次完整运行日志见 `artifacts/offset-check-run1.log` 与
`artifacts/offset-demo-run1.log`（全部门禁 PASS，结尾 `OFFSET_CHECK_OK`）。
