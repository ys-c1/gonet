# reuseport 连接散列修复 —— 验收汇总

- 任务 UID：`reczz28k9WE4hnyu`
- 生成时间：2026-12-12T02:23:30+08:00　Go：go1.26.8
- 判定：全部硬门通过为 **PASS**；阈值全部取自题面（分散、迁移 ≤2、失败率 <0.01%、内存 ≤32MB）。

## 事故与根因

- 现象一：同一源地址反复建连时 10 条连接全落到同一个监听者，另外 2 个空闲。
  根因：散列键只含源地址。同一客户端的源地址不变，散列值恒定。复现分布 `[0 0 10]`。
- 现象二：监听者从 3 个增加到 4 个后有 7 条连接被重新散列。
  根因：按成员数取模。成员数一变化，取模结果对几乎所有键都会改变。
  复现：3 监听者 `[5 3 2]`，3→4 迁移 **7** 条（题面 7），3→2 迁移 **6** 条。

## 修复

1. 散列键改为完整四元组（源/目的地址与端口）加协议号：同一客户端的新连接
   临时端口不同，散列自然分散。
2. 归属用 rendezvous 散列，成员变化时只有散列到变化成员的连接会改归属。
3. 有状态表在此基础上做有界负载校正，保证各监听者连接数极差 ≤1；
   新连接优先取亲和度最高者，但不会让任一监听者多于当前最少者。
4. 成员变化只迁移必须迁移的连接（离场者名下 + 超出均分份额的最少部分），
   迁移数等于计数差下界；被挤出的连接记住锚定成员，成员数在边界上抖动
   可复位，纯重排零迁移。
5. 单连接记 128 位键与两个 uint16 槽位，默认容量 65536 条实测约 3.3MiB。

## 硬门结果

| 门 | 结果 |
|---|---|
| `same_source_spread_across_listeners` | ✅ 10 条同源连接覆盖 3/3 个监听者，极差 1 |
| `member_change_migration_le_2` | ✅ 3→4 迁移 2 条（上限 2） |
| `migration_at_lower_bound` | ✅ 迁移 2 条 = 计数差下界 2 |
| `failure_rate_below_0.01pct` | ✅ 0/50000 = 0.000000% |
| `memory_under_32mib` | ✅ 实测 3.33MiB，满容量上界 16.00MiB |
| `concurrent_distribution_consistent` | ✅ 串行 `[5000 5000 5000 5000]` / 并发相同 |
| `listener_count_boundary_no_degrade` | ✅ 200 轮：丢 0、退化 0、漂移 0 |
| `reorder_moves_nothing` | ✅ 成员列表重排迁移 0 条 |

诊断项（非硬门）：`route_moves_only_to_new_member` ✅、
`accident_source_only_all_to_one` ✅（`[0 0 10]`）、`accident_modulo_migrates_seven` ✅。

## 关键数据

- 修复后分布：3 监听者 `[4 3 3]`；3→4 后 `[3 3 2 2]`，迁移 2 条。
- 无状态路由（2 万条连接、3→4）：只在原本散列到新成员的连接上改归属，
  老成员之间零交叉迁移。
- 并发：8 路并发 2 万条，分布与串行完全一致，无失败。
- 内存：默认容量填满 65536 条，堆增量 3.33MiB（53.3 B/条，保守上界 64 B/条）。

## 复现命令

```bash
bash scripts/verify_reuseport.sh
# 或单独运行
go test -race -count=1 ./internal/reuseport/
go run ./cmd/reuseportverify -report reports/reuseport/accept.json
```
