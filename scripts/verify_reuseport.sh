#!/usr/bin/env bash
# reuseport 模块验收：gofmt 检查、全量测试、竞态检测、基准与题面口径验证。
# 产物落在 reports/reuseport/（verify.log 全量输出、accept.json 量化门槛）。
#
# 门槛全部取自题面：
#   同一源地址的连接分散到不同监听者（10 条覆盖全部监听者、极差 ≤1）；
#   成员变化迁移不超过 2 条（3→4 实测 2 条，且等于计数差下界）；
#   新建失败率低于 0.01%（默认容量灌 5 万条实测 0）；
#   内存 32MB 以内（默认表实测约 3.3MiB，满容量上界 16MiB）；
#   并发建连观测到的分布与串行一致（8 路并发、2 万条连接）；
#   监听者数量变化边界不退化（200 轮 1↔2↔3↔4 抖动，丢连接/退化/漂移均为 0）。
# 同时复现事故对照：朴素取模散列在 3→4 时迁移 7 条。
set -euo pipefail

cd "$(dirname "$0")/.."
mkdir -p reports/reuseport
LOG=reports/reuseport/verify.log

{
  echo "===== reuseport verification @ $(date -Is) ====="
  echo "----- go version -----"
  go version
  echo "----- gofmt check (internal/reuseport, cmd/reuseportverify) -----"
  unformatted="$(gofmt -l internal/reuseport cmd/reuseportverify)"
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
  echo "----- go test -race -count=1 ./internal/reuseport/ -----"
  go test -race -count=1 ./internal/reuseport/
  echo "----- benchmark -----"
  go test -run='^$' -bench='Benchmark' -count=1 ./internal/reuseport/
  echo "----- acceptance verifier -----"
  go run ./cmd/reuseportverify -report reports/reuseport/accept.json
  echo "===== verification finished @ $(date -Is) ====="
} 2>&1 | tee "$LOG"
