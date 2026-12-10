#!/usr/bin/env bash
# offset 模块完整验收：静态检查 → 竞态测试 → 基准 → 进程内指标演示
# → 独立进程 32MB 内存探针 → 真实跨进程快照重启（seed/verify 两个进程）。
# 任何一步失败立即退出非零；所有数字都来自本次运行的真实输出。
set -euo pipefail

cd "$(dirname "$0")/.."

echo '== [1/6] go vet =='
go vet ./internal/offset/... ./cmd/offsetdemo/...

echo '== [2/6] go test -race（1200/240000 事故零重复、并发一致、边界长跑、32MB 内存、5ms SLA） =='
go test -race -count=1 ./internal/offset/...

echo '== [3/6] go benchmark（ns/op，热路径 0 分配） =='
go test -run '^$' -bench=. -benchtime=200ms ./internal/offset/...

echo '== [4/6] offsetdemo all（六阶段实测 + 门禁 + 朴素实现对照） =='
go run ./cmd/offsetdemo all

echo '== [5/6] 独立进程内存探针：20 万键，HeapAlloc 与 VmRSS 双 32MiB 门禁 =='
go run ./cmd/offsetdemo mem --keys 200000 --limit-mib 32

echo '== [6/6] 真实跨进程重启：seed 进程写快照退出，verify 新进程加载并扛 8000 次并发陈旧提交 =='
state_dir="$(mktemp -d)"
trap 'rm -rf "$state_dir"' EXIT
state="$state_dir/offset-state.json"
go run ./cmd/offsetdemo seed  --state "$state"
go run ./cmd/offsetdemo verify --state "$state"

echo
echo 'OFFSET_CHECK_OK'
