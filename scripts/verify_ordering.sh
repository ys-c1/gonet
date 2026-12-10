#!/usr/bin/env bash
# ordering 模块验收：全量测试、竞态检测、基准与 SLO 负载验证。
# 产物落在 reports/ordering/（verify.log 全量输出、accept.json 量化门槛结果）。
set -euo pipefail

cd "$(dirname "$0")/.."
mkdir -p reports/ordering
LOG=reports/ordering/verify.log

{
  echo "===== ordering verification @ $(date -Is) ====="
  echo "----- go version -----"
  go version
  echo "----- go vet ./... -----"
  go vet ./...
  echo "----- go test ./... -----"
  go test -count=1 ./...
  echo "----- go test -race ./internal/ordering -----"
  go test -race -count=1 ./internal/ordering/
  echo "----- benchmark -----"
  go test -bench='BenchmarkPush' -run='^$' -count=1 ./internal/ordering/
  echo "----- SLO verifier (16 partitions, window reorder) -----"
  go run ./cmd/ordverify -report reports/ordering/accept.json
  echo "===== verification finished @ $(date -Is) ====="
} 2>&1 | tee "$LOG"
