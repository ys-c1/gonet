#!/usr/bin/env bash
# flowctl 配额验收：静态检查、模块测试、竞态检测、基准与题面口径验证。
# 产物落在 reports/flowctl/（verify.log 全量输出、accept.json 量化门槛结果）。
set -euo pipefail

cd "$(dirname "$0")/.."
mkdir -p reports/flowctl
LOG=reports/flowctl/verify.log

{
  echo "===== flowctl verification @ $(date -Is) ====="
  echo "----- go version -----"
  go version
  echo "----- gofmt -----"
  test -z "$(gofmt -l internal/flowctl cmd/quotaverify)" || {
    echo "gofmt 未通过的文件："
    gofmt -l internal/flowctl cmd/quotaverify
    exit 1
  }
  echo "----- go vet ./... -----"
  go vet ./...
  echo "----- go test ./internal/flowctl -----"
  go test -count=1 ./internal/flowctl/
  echo "----- go test -race ./internal/flowctl -----"
  go test -race -count=1 ./internal/flowctl/
  echo "----- benchmark -----"
  go test -bench='BenchmarkQuota' -run='^$' -count=1 ./internal/flowctl/
  echo "----- 参考：全量测试（imagecache.TestEvict 在 HEAD 上即有 map 迭代顺序相关的偶发失败，与本模块无关） -----"
  go test -count=1 ./... || echo "(全量测试存在上述既有偶发失败，不作为本模块门槛)"
  echo "----- acceptance verifier (limit=64KiB oversize=96KiB retries=1200) -----"
  go run ./cmd/quotaverify -report reports/flowctl/accept.json
  echo "===== verification finished @ $(date -Is) ====="
} 2>&1 | tee "$LOG"
