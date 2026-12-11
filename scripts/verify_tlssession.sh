#!/usr/bin/env bash
# tlssession 模块验收：静态检查、全量测试、竞态检测、基准与量化门槛负载。
# 产物落在 reports/tlssession/（verify.log 全量输出、accept.json 门槛结果）。
# 任一步骤失败立即非零退出；tlssessionverify 自身的门槛失败也会以退出码 1 结束。
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
cd "$ROOT"

mkdir -p reports/tlssession
LOG=reports/tlssession/verify.log
REPORT="$ROOT/reports/tlssession/accept.json"

{
  echo "===== tlssession verification @ $(date -Is) ====="
  echo "----- go version -----"
  go version
  echo "----- go vet ./... -----"
  go vet ./...
  echo "----- go build ./... -----"
  go build ./...
  echo "----- go test -count=1 ./... -----"
  go test -count=1 ./...
  echo "----- go test -race -count=3 ./internal/tlssession -----"
  go test -race -count=3 ./internal/tlssession/
  echo "----- benchmark (Resume 热路径 / 并发 / 边界拒绝 / LRU 签发) -----"
  go test -bench='BenchmarkResume|BenchmarkPutWithLRU' -run='^$' -benchtime=200ms -count=1 ./internal/tlssession/
  echo "----- SLO verifier (cap=2, expired=120, p99<60ms, mem<32MiB) -----"
  go run ./cmd/tlssessionverify -report "$REPORT"
  echo "----- accept.json gates -----"
  python3 -I -c 'import json,sys; d=json.load(open(sys.argv[1])); print(json.dumps(d["gates"], ensure_ascii=False, indent=2)); print("pass =", d["pass"])' "$REPORT"
  echo "===== verification finished @ $(date -Is) ====="
} 2>&1 | tee "$LOG"
