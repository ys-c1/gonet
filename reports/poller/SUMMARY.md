# poller 事件派发修复 —— 验收汇总

- 任务 UID：`reczz28juwxRarHN`
- 生成时间：2026-12-11T05:28:23+08:00　Go：go1.26.8
- 判定：全部硬门通过为 **PASS**；阈值全部取自题面（不丢事件、p99≤10ms、占用≤20%、内存≤16MB）。

## 硬门结果

| 门 | 结果 |
|---|---|
| `occupancy_lt_spin_contrast` | ✅ PASS |
| `diagnosis_lt_poll_amplification` | ✅ PASS |
| `concurrency_dispatch_counts_exact` | ✅ PASS |
| `halfpacket_boundary_longrun` | ✅ PASS |
| `diagnosis_et_missed_exactly_120` | ✅ PASS |
| `diagnosis_et_tail_p99_about_300ms` | ✅ PASS |
| `fixed_zero_loss_and_order` | ✅ PASS |
| `fixed_p99_under_10ms_model` | ✅ PASS |
| `memory_under_16mib` | ✅ PASS |
| `realtime_p99_le_10ms` | ✅ PASS |
| `occupancy_fixed_le_20pct` | ✅ PASS |

## 事故复现（确定性模型）

- 朴素 ET 单次读不排空：漏派发 **120** 次（题面 120），虚拟 p99 **304.5 ms**（题面 300ms）。
- 朴素 LT 全量重派发：漏派发 0，但 18092 轮中全表扫描 FD **289472** 次、派发调用 **480** 次（每帧平均派发 1.00 次）；这种不阻塞的忙轮询形态本机实测单核占用约 **100%**（见下），对应题面 LT 占用 65% 的放大机制。
- 修复路径（ET + drain-to-EAGAIN + 半包重组）：发送 480 / 交付 480 / 不一致 0，虚拟 p99 0.0027 ms。

## 本机实测

- 真实墙钟 p99：**0.9076 ms**（4000 帧，门 ≤ 10 ms，内容一致=true）。
- CPU 占用（rusage 单核口径，1500ms/阶段，请求 1000 帧/s）：固定 ET-drain **3.96%**（注入 1371/交付 1371，门 ≤ 20%）；朴素 LT 忙轮询对照 **99.53%**（1564743 轮）。
- 半包长稳：20000 帧 / 283828 随机块，坏帧 0，残留 0B；堆 0.41→0.97 MiB。
- 内存：默认配置静态上界 1.51 MiB，场景峰值固定 224B / 长稳 210B，预算守卫拒绝 25 次；RSS ≈ 8.7 MiB（含 Go 运行时，诊断项）。

## 复现命令

```bash
bash scripts/verify_poller.sh
# 或单独运行
go test -race -count=1 ./internal/poller/
go run ./cmd/pollerverify -report reports/poller/accept.json
```
