#!/usr/bin/env bash
# dedup 模块完整验收：静态检查 → 竞态测试 → 基准 → 进程内指标演示
# → 真实跨进程重启（seed/verify 两个进程）。
# 任何一步失败立即退出非零；所有数字都来自本次运行的真实输出。
set -euo pipefail

cd "$(dirname "$0")/.."

echo '== [1/5] go vet =='
go vet ./internal/dedup/... ./cmd/dedupdemo/...

echo '== [2/5] go test -race（含 1200 次复现、重启 8000、并发计数、边界长跑、快照校验） =='
go test -race -count=1 ./internal/dedup/...

echo '== [3/5] go benchmark（ns/op，热路径无分配） =='
go test -run '^$' -bench=. -benchtime=200ms ./internal/dedup/...

echo '== [4/5] dedupdemo all（六项指标实测 + 门禁 + 朴素实现对照） =='
go run ./cmd/dedupdemo all

echo '== [5/5] 真实跨进程重启：seed 进程写快照退出，verify 新进程加载并拦 8000 条 =='
state_dir="$(mktemp -d)"
trap 'rm -rf "$state_dir"' EXIT
state="$state_dir/dedup-state.bin"
go run ./cmd/dedupdemo seed  --state "$state" --keys 20000 --redeliver 1200
go run ./cmd/dedupdemo verify --state "$state" --dup 8000 --keys 20000

echo
echo 'DEDUP_CHECK_OK'
