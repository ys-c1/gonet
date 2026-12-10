#!/usr/bin/env bash
# backlog 模块验收：静态检查、全量测试、竞态检测、基准与 SLO 负载验证。
# 产物落在 reports/backlog/（verify.log 全量输出、accept.json 量化门槛结果）。
set -euo pipefail

cd "$(dirname "$0")/.."
mkdir -p reports/backlog
LOG=reports/backlog/verify.log

{
  echo "===== backlog verification @ $(date -Is) ====="
  echo "----- go version -----"
  go version
  echo "----- go vet ./... -----"
  go vet ./...
  echo "----- go test ./... -----"
  go test -count=1 ./...
  echo "----- go test -race ./internal/backlog -----"
  go test -race -count=1 ./internal/backlog/
  echo "----- benchmark -----"
  go test -bench='BenchmarkQueue' -run='^$' -count=1 ./internal/backlog/
  echo "----- SLO verifier (cap=128 burst=2000) -----"
  go run ./cmd/backlogverify -report reports/backlog/accept.json
  echo "===== verification finished @ $(date -Is) ====="
} 2>&1 | tee "$LOG"
