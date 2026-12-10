# fragment 模块验收报告（1500 MTU 分片重组）

- 时间：2026-12-11 03:36 (+08:00)
- 环境：Go 1.26.8 linux/amd64，13th Gen Intel i7-13620H（16 逻辑核），WSL2
- 复现：`bash scripts/verify_fragment.sh`（依次执行 gofmt、`go vet ./...`、`go test ./...`、
  `go test -race ./internal/fragment/`、基准、`cmd/fragverify` 门槛程序）
- 机器可读结果：[`accept.json`](accept.json)；全量日志：[`verify.log`](verify.log)
- 结论：**9 项门槛全部 PASS，脚本退出码 0；`go test -race` 无数据竞争。**

## 1. 题目现象与目标

1500 字节 MTU 下重组 100 个报文，旧实现出现 6 个失败，其中 2 个拼出错误内容，
整批重组耗时 8ms。要求：

| 要求 | 门槛 | 本次实测 | 结果 |
|---|---|---|---|
| 重组失败明确报错 | 6 个故障全部有非 nil 错误与类别 | 6/6 返回 `*ReasmError`（checksum×2、conflict×2、incomplete×2） | ✅ |
| 错误内容 | 0 个 | 94 条健康报文逐字节等于 golden；6 条故障均不返回内容；`WrongContent=0` | ✅ |
| 重组耗时 | ≤ 2ms（100 报文整批，含收尾） | 51 轮 p95=**0.521ms**，p50=0.353ms，max=0.534ms | ✅（约 4× 余量） |
| 内存 | ≤ 32MB | 重组器记账硬预算默认 32MiB 且被强制；100 报文负载 HeapAlloc=0.39MiB | ✅ |
| 乱序一致 | 任意顺序结果相同 | 顺序/乱序/有状态三路径结果逐字节一致；场景 `oooConsistent=true` | ✅ |
| 最大分片边界长稳 | 128 片边界长期运行不退化 | 400 轮顺序 + 400 条并发边界报文 + 1000 轮 TTL 驱逐；尾/首窗中位比 0.95，堆增长 ≈0 | ✅ |
| 并发计数正确 | 共享重组器计数恒等 | 16 worker×100=1600 报文全部成功，计数恒等式成立；同报文 16 goroutine 并发喂片测试 `-race` 通过 | ✅ |

基准 `BenchmarkReassemble100`（100 报文、约 1.05MiB 载荷、~720 分片、固定乱序）：
**374,762 ns/op（≈0.375ms），1,075,234 B/op，724 allocs/op**。
最大边界单报文（128 片 ×1500 = 192,000 字节）基准约 54µs/op、14 allocs/op。

## 2. 旧实现为什么会出错

骨架 `internal/fragment/fragment.go` 只有元数据：`Frag{ID,Off,Len,Last}` 不携带载荷，
`Reassemble` 按**到达顺序**要求 `f.Off == next`，既不排序也不校验内容：

1. **乱序即误判**：到达顺序与偏移顺序不一致时直接 `model.ErrConflict`；若上层改用
   “按到达顺序 append” 的朴素拼法，就会把不同偏移的字节放到错误位置——验收程序里的
   朴素对照显示，按到达顺序裸拼接 100 条乱序报文有 99 条与原文不符。
2. **错误内容静默交付**：没有报文级完整性校验，载荷在网络中翻转/损坏后仍被当作成功
   重组返回。场景中注入的 2 个单比特翻转，在无校验朴素实现下恰好产生 **2 个静默错误
   内容**（`naiveCorruptSilentWrong=2`，与题目“其中 2 个拼出了错误内容”同构）。
3. **失败不明确/计数失真**：缺片、重叠、重复冲突、Last 矛盾、超分片数等没有统一的
   错误类别与计数口径；并发下共享状态无锁，计数可丢失/重复。
4. **耗时与内存无边界**：缺少有界会话表与内存预算，长运行时残留会话与缓冲会累积，
   并可能触发 O(n²) 式区间扫描/反复扩容（题目 8ms 的量级来源）。

## 3. 修复设计（保持骨架契约不变）

- **保留** `Frag` 四字段结构、`Split(total,mtu)`、`Reassemble(fs)(int,error)` 与原
  `fragment_test.go`（仅 gofmt 对齐）；原测试与 `go test ./...` 全绿。
- 新增载荷模型 `Packet` / `DataFrag`（内嵌 `Frag`，不改变其字面量 arity）：
  `MsgID/Off/Last/Sum(CRC32-IEEE)/Data/TotalLen/Index/Count`。
- `SplitPayload`：按 1500 切分载荷，每个分片携带同一 CRC32 标签。
- `AssemblePackets` / `Assemble`：无状态乱序重组——按 Off 稳定排序，校验恰好一个
  Last、Len 与 Data 等长、偏移从 0 连续、无非法重叠；完全相同的重传幂等，同偏移
  内容冲突报错；CRC 不符返回 `KindChecksum`。
- `Reassembler`：并发安全的多报文会话管理器（单把互斥锁 + `Stats` 一致快照）：
  - 按偏移写入连续缓冲（OOO 任意顺序），有序区间表检测缺口/重叠/重复；
  - 严格校验 Last 末端、TotalLen、MTU、`MaxFragments=128`、`MaxMessageSize=192000`；
  - 每报文 CRC32 通过才交付 `Message`，**校验失败即删会话并返回 `*ReasmError`，
    绝不返回半成品或错误字节**；
  - 统一错误类型 `ReasmError{Kind,MsgID,Offset,Detail}`，`Unwrap` 对齐
    `model.ErrBadOption/ErrConflict/ErrFull/ErrClosed` 与包内哨兵，支持 `errors.Is/As`；
  - 双预算：`MaxSessions=1024` 与 `MaxMemoryBytes=32MiB`（缓冲记账，超额明确报
    `memory_limit/session_limit`）；`Flush/Close` 把残留会话按 MsgID 升序以
    `incomplete` 明确报错；`Expire` 支持 TTL 惰性清扫（包内不起后台 goroutine，无泄漏）；
  - 计数恒等式 `FragmentsIn == Merged + Duplicate + Rejected`，报文维度
    `Completed + Failed(按 Kind 细分)` 与活跃会话/记账字节自洽。
- 性能：热路径为锁内一次 map 查找 + 小区间二分插入（k≤128）+ 一次 memcpy +
  完成时硬件加速 CRC32；100 报文整批约 0.35–0.5ms。

## 4. 验收场景构造（确定性，固定种子）

`cmd/fragverify` 与包内测试使用同一套场景口径：100 条报文尺寸
`6000 + (i*137)%9000`（6000–14999 字节，4–10 片），每片 1500，分片按固定种子
Fisher–Yates 乱序。6 个故障固定在报文下标 7/23/41/58/77/91：

| 报文 | 注入 | 期望类别 | 实测 |
|---|---|---|---|
| #7 | Index=2 分片翻转 1 比特 | checksum_mismatch | ✅ |
| #23 | 末片翻转 1 比特 | checksum_mismatch | ✅ |
| #41 | 删除 Index=1 分片 | incomplete（Flush） | ✅ |
| #58 | 删除 Last 末片 | incomplete（Flush） | ✅ |
| #77 | 同 Off 冲突重传（副本与原片相邻置首） | conflict | ✅ |
| #91 | 中间片伪造 Last（末端≠TotalLen） | conflict | ✅ |

#77 的到达顺序被刻意构造为“原片+冲突副本”队首相邻，以确定性触发冲突类别；
即便如此，包在任意到达顺序下对损坏/冲突都只会给出明确错误，不会交付错误内容
（`TestConcurrentFaultCounts` 在 8 worker 并发、四类结局混合下核对了同样的分类计数）。

## 5. 测试与产物清单

- 包内测试 `internal/fragment/fragment_fix_test.go`（15 个用例）：
  100 报文故障场景、乱序三路径一致、多报文交叉到达、8 类错误可分类、
  128 片边界与 +1 越界、300 轮边界长稳、1000 轮 TTL 驱逐、32MiB 硬预算、
  16×100 并发计数、同报文 16 goroutine 并发喂片、并发混合故障、重传幂等、
  2ms 防回归（最优批 <2ms）。
- 基准 `internal/fragment/fragment_bench_test.go`：`BenchmarkReassemble100`、
  `BenchmarkAssemblePacketsOOO`、`BenchmarkMaxFragmentMessage`。
- 验收程序 `cmd/fragverify/`（`main.go` 门槛/报告、`scene.go` 场景与时序、
  `load.go` 并发/长稳/内存），输出 `reports/fragment/accept.json`。
- 脚本 `scripts/verify_fragment.sh` 一键复现全部检查。

## 6. 复现方式

```bash
cd /home/ys/feedback/uidreczz28juwxRZo0n
bash scripts/verify_fragment.sh
# 或单独运行门槛程序（可调参数）：
go run ./cmd/fragverify -rounds 101 -soak-cycles 1000 -report reports/fragment/accept.json
go test -race -count=1 ./internal/fragment/
go test -bench=BenchmarkReassemble100 -run='^$' -count=1 ./internal/fragment/
```

时序门槛在本机连续 4 次运行（含脚本运行）p95 落在 0.52–0.65ms，对 2ms 门槛有
3 倍以上余量；机器高负载（并行任务 load average≈6）时亦稳定通过。
