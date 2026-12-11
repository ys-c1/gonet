# tlssession 会话票据修复与验收报告

题目现象：会话票据复用上限 2 次，实际复用了 6 次；过期票据仍握手成功 120 次；
握手耗时从 30ms 涨到 400ms。验收口径：复用次数不超过票据上限、过期票据被拒、
握手 60 毫秒以内、内存 32MB 以内；并发握手观测到的复用数一致；票据次数到上限
这一边界上不退化。

## 验收结果（`make verify-tlssession`，退出码 0）

下表数字取自 2026-12-12 02:34 那次完整 `make verify-tlssession`，控制台全量
输出在 `reports/tlssession/verify.log`（含同一轮 `accept.json` 的门槛回读
`pass = True`）；机器可读报告 `reports/tlssession/accept.json` 由验收程序每次
运行重写，重跑时时延/内存样本有正常调度抖动，但六个门槛恒为 true。环境为
Go 1.26.8 / linux-amd64，CPU 为 13th Gen Intel Core i7-13620H（当时另有
多个并行验收会话在跑）。

| 验收口径 | 门槛 | 实测 | 结论 |
|---|---|---|---|
| 复用次数不超过上限 | 同票成功复用 ≤ Max=2 | 256 路 goroutine 各打 256 次（65536 次 Resume），成功恰好 2 次；`Stats.Reused=2`、票据 `Uses=2`、worker 观测合计 2，三路相等 | PASS |
| 并发观测复用数一致 | worker 观测 == Store 总账 == 票据 Uses | 单票场景三路均为 2；另有 32 张票各限 2、128 路并发各打 200 次：观测 64、总账 64、逐票 `Uses` 全部恰为 2；`go test -race -count=3` 干净 | PASS |
| 过期票据被拒 | 过期握手成功 = 0 | 120 张过期票各并发试一次 + 同一张过期票并发 120 次，成功 0，`RejectExpired=240`；真实墙钟场景 80ms TTL、sleep 120ms 后 64 路并发恢复，成功 0，`Uses` 停在 TTL 内那 1 次；`Expire==now` 边界也判拒 | PASS |
| 握手时延 | p99 ≤ 60ms | 上限风暴内 65536 次 Resume：p50 0.00015ms、p99 1.21ms、max 7.62ms（含 256 路争锁与调度）；16 路×1000 次端到端握手（Resume + 两轮 SHA-256 票据 MAC 校验模拟）p99 0.092ms、max 0.80ms；基准单路 Resume 62.5ns/op、16 路并发 128.9ns/op、0 allocs | PASS（约 50 倍余量） |
| 内存 | 进程 RSS 与峰值 HWM ≤ 32MiB | 十万次唯一签发压 LRU cap=10000（表内恒 10000、淘汰 90000）+ 3 轮×20000 张 50ms TTL 票 churn 后 `Purge` 清空 60000 张：HeapAlloc 0.60MiB、HeapSys 14.28MiB、RSS 5.65MiB、VmHWM 11.98MiB | PASS（HWM 约 2.7 倍余量） |
| 上限边界不退化 | 到顶后零超额、拒绝路径吞吐不显著低于成功路径 | Max=2 的票到顶后，串行第 3 次被拒，64×64 并发突发成功 0，`Uses` 恒为 2，`RejectMaxUses=4097`（1 次串行 + 4096 突发）；各跑 20 万次串行：成功路径 1637 万 ops/s，到顶拒绝路径 1611 万 ops/s，比值 0.984（门槛 0.5）；基准到顶拒绝 64.0ns/op，与命中 62.5ns/op 同速 | PASS |

额外的基线事故回放（`cmd/tlssessionverify/naive_baseline.go` 的
`RunNaiveIncident`，诊断对照、不参与门槛）按基线源码的无锁
“读副本—判断—自增—写回”相位，编排了题面那类典型交错：6 个调用的读-判断
全部先于写回，Max=2 下 6 次判断全通过（`naiveReuses=6`），随后旧副本写回
互相覆盖，最终存储 `Uses=1`、丢更新 5 次，`incidentFidelity=true`。
这正是题面“上限 2 实际复用 6”的机制；修复后的加锁 Store 在同等规模真实
并发下每次都恰好放行 2 次。

## 基线实现的根因

改动前 `internal/tlssession/tlssession.go` 只有 49 行，对应题面三类现象：

1. **check-then-act 无同步，上限是软约束。** `Resume` 从 map 取出 `Ticket`
   值副本，判断 `t.Uses >= t.Max` 后 `t.Uses++` 再写回 map，`Store` 没有任何
   锁。并发握手时多个 goroutine 读到同一个旧 `Uses`，各自放行并写回，
   自增丢失，成功次数可以远超 `Max`（题面 2→6）；`-race` 下对 map 的并发
   读写本身也是数据竞争。
2. **过期与计数缺少可验证的闭环。** `Expire <= now` 的比较在整数虚拟时钟下
   方向正确，但没有并发过期压测、没有真实时间 TTL 路径、也没有按
   missing/expired/max 分类的拒绝计数，无法证明“过期票 120 次握手成功”这类
   现象被消灭；调用方也看不到表内票据数与复用总账。
3. **表只增不回收，热点路径与清理耦合的风险。** `Put` 对每个新 ID 直接写入
   map，唯一票据无限累积，内存随签发量线性增长，没有容量上限也没有过期清扫
   入口；一旦为清理引入全表扫描并放在握手路径上，O(n) 扫描叠加竞争就会把
   握手时延从几十毫秒推到数百毫秒（题面 30ms→400ms 的退化类别）。

## 修复做法（`internal/tlssession/tlssession.go`）

- **一把互斥锁包住整个判定与自增。** `Resume` 在锁内完成 map 查找、过期判断、
  上限判断、`Uses++`、LRU 刷新与计数，check-then-act 成为原子临界区；同一张
  票的成功复用严格等于 `Max`。临界区只做 O(1) 操作，实测 62ns 量级、零分配。
- **保留原 API 与时钟口径。** `Ticket{ID,Uses,Max,Expire}`、`New()`、
  `Put(Ticket) error`（同样的非法参数返回 `model.ErrBadOption`）、
  `Resume(id string, now int) bool`（仍是 `Expire <= now` 判过期、
  `Uses >= Max` 判到顶）、`ReuseRatio` 全部不变；既有 `TestTicket` 原样通过。
  `New` 改为可变参数 `New(opts ...Option)`，`New()` 调用不受影响。
- **过期语义覆盖边界与真实时钟。** 整数 `now` 时钟保持确定性（测试覆盖
  `Expire==now` 即拒）；验收程序与测试用 `time.Now().UnixMilli()` 作为
  毫秒时钟、`Expire=now+ttl` 验证真实 TTL 过期。过期拒绝只计数、不改 `Uses`。
- **有界内存，回收不进热点。** 新增 `Purge(now int) int` 做 O(n) 过期清扫
  （文档明确要求后台周期调用，不放进握手热路径）；`New(WithCap(n))` 启用
  `container/list` 的 LRU 条数上限，`Put` 超容时 O(1) 淘汰最久未用票，
  `Resume` 成功才把票刷新到链表前端。十万级 churn 下表条数恒定。
- **可观测记账。** `Stats()` 在同一把锁内给出 `Tickets/Cap/Issued/Resumes/
  Reused/UsesSum/RejectMissing/RejectExpired/RejectMaxUses/Evicted/Purged/
  ResumeLatency/ResumeMax` 快照与 `Consistent()` 恒等式；`UsesOf(id)` 供
  三方计数核对；`Stats.AvgResumeLatency()` 给平均握手校验耗时。

## 验证资产

- `internal/tlssession/tlssession_acceptance_test.go`：上限 1/2/3/5 的 128 路
  精确放行、32 票×64 路计数一致、120 过期票与 120 突发全拒、过期边界、
  真实墙钟 TTL、到顶边界并发零超额 + 20 万次拒绝路径耗时 sanity、`Purge`、
  LRU 淘汰与访问刷新、`Put` 参数校验、16 worker 混合 Put/Resume 压测、
  `ReuseRatio` 边界。
- `internal/tlssession/bench_test.go`：单路命中、16 路并发争用、到顶拒绝边界、
  带 LRU 的签发淘汰四个基准。
- `cmd/tlssessionverify/main.go` + `naive_baseline.go` +
  `naive_baseline_test.go`：量化验收程序，场景为上限并发、多票一致、过期拒绝、
  墙钟 TTL、边界吞吐对比、握手时延、内存 churn，外加基线事故确定性回放；
  任一门槛失败退出码非零，报告写 `reports/tlssession/accept.json`。
- `scripts/verify_tlssession.sh` 与 Makefile 的 `verify-tlssession` 目标：
  `go vet ./...`、`go build ./...`、`go test -count=1 ./...`、
  `go test -race -count=3 ./internal/tlssession/`、基准、验收程序、JSON 门槛
  回读，全量输出到 `reports/tlssession/verify.log`。

## 一处仓库级连带修复

全量 `go test ./...` 在基线快照上有一个与本题无关的 flaky 失败：
`internal/imagecache` 的 `TestEvict` 在多个 `Used=0` 的层之间依赖 Go map
随机迭代顺序选受害者，`c` 与刚插入的 `d` 同为零使用时可能误淘汰 `d`
（首次全量跑即复现一次 `应淘汰最少使用的 c："d" true`，随后单包连跑 5 次
全过）。给 `Layer` 加插入序号 `seq`、淘汰并列时取最早插入者后，
`go test -count=30 ./internal/imagecache/` 与 `go test -count=5 ./...`
均稳定通过。改动只涉及 `internal/imagecache/imagecache.go` 的淘汰并列规则，
API 不变。

## 复现

```bash
cd /home/ys/feedback/uidreczz28k9WE4kqAJ
make verify-tlssession          # 完整验收，产物在 reports/tlssession/
go test -race -count=3 ./internal/tlssession/
go run ./cmd/tlssessionverify   # 只跑量化门槛，重写 reports/tlssession/accept.json
```
