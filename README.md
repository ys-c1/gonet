# gonet

网络栈、消息队列与容器运行时骨架，共 20 个模块，每个模块可独立承载一道题。

| 组 | 模块 |
|---|---|
| 网络栈 | ringbuf、tcpwindow、backlog、zerocopy、poller、fragment、csum |
| 消息队列 | partition、offset、backlogq、dedup、ack、retention、ordering |
| 容器运行时 | overlay、cgroup、nscheck、imagecache、portmap、volumes |

## 流控配额（flowctl）

事故：配额上限 64 KiB，一次 96 KiB 的申请却被接受，随后对端连着重试 1200 次，
全部被丢弃且没有任何回执——调用方只能看到“一直在重试，永远等不到结果”。

根因有两条，缺一不可：

1. 旧实现只比对单笔上限（96 KiB），从不把“已用量 + 本次申请量”与 64 KiB 配额比较，
   于是越界申请被接受，已用量直接冲到 96 KiB；
2. 拒绝路径只返回错误码、不生成回执，所以越界之后的重试全是静默丢弃。

`flowctl.Quota` 的修法：

- 判定顺序固定为 `参数非法 → 超限 → 余额不足 → 授予`，**申请量大于上限当场拒绝**，
  已用量不变；
- **每次申请恰好一个回执**（`Receipt`），授予与拒绝都回执，`Requests ≡ Receipts`，
  无回执丢弃恒为 0；
- 授予路径是一次 CAS 完成“查余额 + 扣减”，热路径无共享锁；回执写入按序号分片到
  固定容量环，内存 O(capacity)，默认 197 KiB/对象，单个对象上界 16 MiB；
- 申请量**正好等于配额**属于授予（边界不退化），只有“大于上限”或“大于余额”才拒绝。

复现与验收：

```bash
bash scripts/verify_flowctl.sh          # 全量验证，产物在 reports/flowctl/
go test -race ./internal/flowctl        # 并发一致性
go run ./cmd/quotaverify                # 门槛汇总，非零退出即未通过
```

`make verify-flowctl` 等价于运行上面的脚本。
