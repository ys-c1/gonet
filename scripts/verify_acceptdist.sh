#!/usr/bin/env bash
# acceptdist 模块（8 worker 惊群/分配不均变体）完整验收：
#   gofmt 检查 → go vet → 全量测试 → 竞态检测 → 基准 → 量化验收程序。
# 产物落在 reports/acceptdist/：
#   verify.log  全量输出（本脚本的完整 tee）
#   accept.json 量化门槛结果（Fano/唤醒比/时延/内存/一致性/边界）
# 任一硬性门槛不满足，脚本以非零码退出。
set -euo pipefail

cd "$(dirname "$0")/.."
mkdir -p reports/acceptdist
LOG=reports/acceptdist/verify.log

{
  echo "===== acceptdist verification @ $(date -Is) ====="
  echo "----- go version -----"
  go version
  echo "----- gofmt check（本任务交付包）-----"
  # 只检查本题改动的包；基线中其余 30+ 个骨架模块由各自题目负责。
  unformatted="$(gofmt -l internal/acceptdist internal/epollshock cmd/acceptdistverify)"
  if [ -n "$unformatted" ]; then
    echo "以下交付文件未格式化："
    echo "$unformatted"
    exit 1
  fi
  echo "gofmt: clean"
  echo "----- go vet ./... -----"
  go vet ./...
  echo "----- go test -count=1 ./... -----"
  go test -count=1 ./...
  echo "----- go test -race ./internal/acceptdist ./internal/epollshock -----"
  go test -race -count=1 ./internal/acceptdist/ ./internal/epollshock/
  echo "----- benchmark (200ms each) -----"
  go test -bench='BenchmarkDefaultHandle|BenchmarkPoolDispatch|BenchmarkPoolEndToEnd' \
    -run='^$' -benchtime=200ms -count=1 ./internal/acceptdist/
  echo "----- quantitative acceptance verifier (8 workers / 40000 conns) -----"
  go run ./cmd/acceptdistverify -report reports/acceptdist/accept.json
  echo "===== verification finished @ $(date -Is) ====="
} 2>&1 | tee "$LOG"
