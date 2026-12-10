#!/usr/bin/env bash
# poller 模块验收：gofmt 检查、全量测试、竞态检测、基准与题面 SLO 负载验证。
# 产物落在 reports/poller/（verify.log 全量输出、accept.json 量化门槛、SUMMARY.md）。
#
# 门槛全部取自题面：
#   事件不丢（修复场景 480/480、并发 8000/8000、真实 TCP 4000/4000）；
#   读延迟 p99 ≤ 10ms（本机真实墙钟实测，实测约 0.2~0.7ms）；
#   处理占用 ≤ 20%（rusage 单核口径，事件驱动实测约 4%）；
#   内存 ≤ 16MiB（默认配置静态上界约 1.5MiB，场景峰值数百字节记账）；
#   任意半包边界长期运行一致（20000 帧 / 28 万随机切块）；
#   并发事件派发计数正确（atomic 计数恒等 + go test -race）。
# 同时复现事故对照：朴素 ET 单次读漏派发恰好 120 次、虚拟 p99≈304ms；
# 朴素 LT 忙轮询单核占用≈92~100%。
set -euo pipefail

cd "$(dirname "$0")/.."
mkdir -p reports/poller
LOG=reports/poller/verify.log

{
  echo "===== poller verification @ $(date -Is) ====="
  echo "----- go version -----"
  go version
  echo "----- gofmt check (internal/poller, cmd/pollerverify) -----"
  unformatted="$(gofmt -l internal/poller cmd/pollerverify)"
  if [ -n "$unformatted" ]; then
    echo "以下文件未 gofmt："
    echo "$unformatted"
    exit 1
  fi
  echo "gofmt clean"
  echo "----- go vet ./... -----"
  go vet ./...
  echo "----- go test -count=1 ./... -----"
  go test -count=1 ./...
  echo "----- go test -race -count=1 ./internal/poller/ -----"
  go test -race -count=1 ./internal/poller/
  echo "----- benchmark: dispatch/framing -----"
  go test -run='^$' -bench='BenchmarkDispatcherDrain|BenchmarkAssemblerPush|BenchmarkEncodeFrame' -count=1 ./internal/poller/
  echo "----- SLO verifier (120 ET events reproduction + fixed ET-drain + concurrency + half-packet soak + memory + real p99 + occupancy) -----"
  go run ./cmd/pollerverify -report reports/poller/accept.json -summary reports/poller/SUMMARY.md
  echo "===== verification finished @ $(date -Is) ====="
} 2>&1 | tee "$LOG"
