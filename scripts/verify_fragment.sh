#!/usr/bin/env bash
# fragment 模块验收：gofmt/静态检查、全量测试、竞态检测、基准与 SLO 负载验证。
# 产物落在 reports/fragment/（verify.log 全量输出、accept.json 量化门槛结果）。
# 门槛（来自题目）：6 个故障全部明确报错、错误内容 0、100 报文重组 p95≤2ms、
# 内存≤32MiB、乱序一致、最大分片边界长期运行不退化、并发计数正确。
set -euo pipefail

cd "$(dirname "$0")/.."
mkdir -p reports/fragment
LOG=reports/fragment/verify.log

{
  echo "===== fragment verification @ $(date -Is) ====="
  echo "----- go version -----"
  go version
  echo "----- gofmt check (internal/fragment, cmd/fragverify) -----"
  unformatted="$(gofmt -l internal/fragment cmd/fragverify)"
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
  echo "----- go test -race -count=1 ./internal/fragment/ -----"
  go test -race -count=1 ./internal/fragment/
  echo "----- benchmark: BenchmarkReassemble100 -----"
  go test -bench='BenchmarkReassemble100' -run='^$' -count=1 ./internal/fragment/
  echo "----- SLO verifier (100 msgs @ MTU1500, 6 faults; gates 2ms / 32MiB) -----"
  go run ./cmd/fragverify -report reports/fragment/accept.json
  echo "===== verification finished @ $(date -Is) ====="
} 2>&1 | tee "$LOG"
