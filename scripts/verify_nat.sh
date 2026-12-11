#!/usr/bin/env bash
# nat 验收闸门：逐条对应题目给出的验收口径。
#
#   1) 外部端口冲突被统计并拒绝（120 次） -> TestAcceptConflict120 /
#                                          TestAcceptConflict120Concurrent
#   2) 长连接不因老化断开（300 条）       -> TestAcceptLongConnectionsSurviveAging300 /
#                                          TestAcceptIdleEntriesStillAge（反向对照）
#   3) 表项数与真实相符                    -> TestAcceptCountMatchesReality /
#                                          TestAcceptConcurrentCreatesCountConsistent
#   4) 内存 16MB 以内（打满 65536 条）     -> TestAcceptBoundaryFullMemoryAndNoDegradation
#   5) 并发新建观测表项数一致 / 打满不退化 -> 上述 Concurrent/Boundary 用例 + -race /
#                                          TestAcceptConcurrentChurnUnderRace
#
# 用法：bash scripts/verify_nat.sh
set -euo pipefail

cd "$(dirname "$0")/.."

if ! command -v go >/dev/null 2>&1; then
  export PATH="${PATH}:/usr/local/go/bin:/usr/lib/go/bin"
fi
GO="${GO:-go}"

echo "== [1/7] gofmt 检查 =="
unformatted="$(gofmt -l internal/nat)"
if [ -n "${unformatted}" ]; then
  echo "以下文件未格式化，请先 gofmt -w："
  echo "${unformatted}"
  exit 1
fi
echo "gofmt clean"

echo "== [2/7] go vet ./internal/nat =="
"${GO}" vet ./internal/nat/

echo "== [3/7] nat 验收测试（详细输出，含每条口径） =="
"${GO}" test -count=1 -v ./internal/nat/

echo "== [4/7] 并发竞态检测（-race，重复 3 轮） =="
"${GO}" test -race -count=3 ./internal/nat/

echo "== [5/7] 性能基准（满表冲突/查询为 O(1)，纳秒级） =="
"${GO}" test -run '^$' -bench 'BenchmarkLookupHit|BenchmarkAddRefresh' -benchmem -benchtime=200ms -count=1 ./internal/nat/

echo "== [6/7] 全仓库构建 =="
"${GO}" build ./...

echo "== [7/7] 全量测试（全部包，-count=1 绕过缓存） =="
"${GO}" test -count=1 ./...

echo
echo "NAT acceptance gate PASSED：冲突 120 被统计并拒绝 / 300 长连接滑动续期不被老化 / 表项数精确 / 打满内存 <16MB 且不退化 / 并发计数一致无 race"
