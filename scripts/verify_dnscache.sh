#!/usr/bin/env bash
# dnscache 验收闸门：逐条对应题目给出的验收口径。
#
#   1) 过期条目不得返回旧地址            -> TestTTLBoundaryExactInstant /
#                                           TestExpiredNeverReturnsStale1200 /
#                                           TestConcurrentTTLBoundaryNoDegradation /
#                                           TestResolverIncidentReplay1200Boundary
#   2) 报表命中率与真实采样相符          -> TestHitRatioCaliber /
#                                           TestConcurrentObservedCountsConsistent
#   3) 解析 20 毫秒以内                  -> TestCacheGetLatencyWellUnder20ms /
#                                           TestResolveLatencyWithin20ms + Benchmark
#   4) 内存 64MB 以内                    -> TestMemoryUnder64MB（12 万条实测 ~21MiB）
#   5) 并发命中数一致 / 边界不退化        -> 全部 Concurrent/ Boundary 用例 + -race
#
# 用法：bash scripts/verify_dnscache.sh
set -euo pipefail

cd "$(dirname "$0")/.."

if ! command -v go >/dev/null 2>&1; then
  export PATH="${PATH}:/usr/local/go/bin:/usr/lib/go/bin"
fi
GO="${GO:-go}"

echo "== [1/7] gofmt 检查 =="
unformatted="$(gofmt -l internal/dnscache)"
if [ -n "${unformatted}" ]; then
  echo "以下文件未格式化，请先 gofmt -w："
  echo "${unformatted}"
  exit 1
fi
echo "gofmt clean"

echo "== [2/7] go vet ./internal/dnscache =="
"${GO}" vet ./internal/dnscache/

echo "== [3/7] dnscache 验收测试（详细输出，含每条口径） =="
"${GO}" test -count=1 -v ./internal/dnscache/

echo "== [4/7] 并发竞态检测（-race，重复 3 轮） =="
"${GO}" test -race -count=3 ./internal/dnscache/

echo "== [5/7] 性能基准（热路径纳秒级、零分配，远低于 20ms） =="
"${GO}" test -run '^$' -bench 'BenchmarkCacheGet|BenchmarkResolverHotHit' -benchmem -benchtime=200ms -count=1 ./internal/dnscache/

echo "== [6/7] 全仓库构建 =="
"${GO}" build ./...

echo "== [7/7] 全量测试（41 个包，-count=1 绕过缓存） =="
"${GO}" test -count=1 ./...

echo
echo "DNScache acceptance gate PASSED：过期零旧地址 / 报表与采样一致 / 延迟 <20ms / 内存 <64MB / 并发计数一致"
