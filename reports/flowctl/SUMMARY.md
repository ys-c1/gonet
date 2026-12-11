# flowctl 流控配额 —— 验收汇总

- 任务 UID：`reczz28k9WE4im16`
- 生成时间：2026-12-12
- 结论：全部硬门通过为 **PASS**；报告见 `reports/flowctl/accept.json`，原始输出见 `reports/flowctl/verify.log`。

## 硬门结果

| 门槛 | 要求 | 实测 | 结论 |
|---|---|---|---|
| `oversize_rejected_with_receipt` | 96 KiB 申请对 64 KiB 上限当场拒绝且回执 | 首次判定 `StatusOverLimit`、回执 `Seq=1` | PASS |
| `zero_silent_drops` | 无回执丢弃 = 0 | 事故重放、并发压测、边界长跑三条路径均为 0 | PASS |
| `all_requests_have_receipt` | 每次申请恰好一个回执 | 64 万并发请求，请求=回执=64 万 | PASS |
| `decision_p99_le_0p05ms` | 单次判定 ≤ 0.05ms | 30 万样本 p99 = 0.0001ms | PASS |
| `decision_outliers_lt_0p01pct` | 超预算毛刺占比 < 0.01% | 2/300000 = 0.0007% | PASS |
| `concurrent_p99_le_0p05ms` | 32 并发下 p99 ≤ 0.05ms | p99 = 0.0089ms | PASS |
| `memory_le_16mib` | 固定内存 ≤ 16MiB | 单对象约 197KiB，16 对象堆增量 0.005MiB，RSS 3.6MiB | PASS |
| `exact_limit_boundary` | 申请量=配额时授予、上限+1 拒绝、长期不退化 | 20 万轮全部精确；前后半程均值无退化 | PASS |
| `incident_fidelity` | 事故数字可复现 | 旧实现接受 96 KiB → 1200 次静默丢弃；新实现 0 次 | PASS |

## 事故复现（确定性模型）

- 上限 **65536 B**，超限申请 **98304 B**：旧实现（`NaiveLegacy`，只比对单笔上限）**接受**，
  已用量变为 **98304 B**；
- 随后 **1200** 次重试：全部返回错误、**回执 0 条**，即 1200 次无回执丢弃；
- 新实现（`Quota`）同一序列：超限申请**当场拒绝并回执**，1200 次重试**全部授予**，
  无回执丢弃 **0**，序列收尾回到零已用。

根因两条：判定不把已用量与配额上限比较（越界接受），以及拒绝路径不生成回执
（调用方无法区分“暂时没额度”和“请求被吞”）。

## 本机实测

- 并发：32 goroutine × 20000 请求，p50/p99/p999 = 0.0009 / 0.0089 / 0.055ms；
- 判定热路径：原子 CAS 授予、拒绝只计数，回执按序号分片到 16 个固定容量环；
- 边界长跑：200000 轮 `Request(limit)` + `Request(limit+1)`，零漂移、零错判；
- 内存：默认回执容量 4096（16 片 × 256 条），单对象固定约 197KiB；构造时校验
  `MaxReceiptCapacity`，超出 16MiB 上界直接返回 `ErrFull`。

## 复现命令

```bash
bash scripts/verify_flowctl.sh              # 全流程，产出 verify.log 与 accept.json
go test -race ./internal/flowctl            # 并发一致性（Requests ≡ Receipts）
go run ./cmd/quotaverify -report reports/flowctl/accept.json
```
