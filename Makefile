.PHONY: test vet offset-check offset-demo offset-mem offset-restart

test:
	go test ./...

vet:
	go vet ./...

# offset 模块完整验收：race 测试、基准、六阶段指标演示、独立进程内存门禁、
# 真实跨进程重启（seed/verify）。
offset-check:
	bash scripts/offset-check.sh

# 只跑进程内六阶段指标演示（1200 回退/24 万重复对照、并发一致、
# 提交延迟分位、内存、400 万次边界长跑、快照恢复）。
offset-demo:
	go run ./cmd/offsetdemo all

# 独立进程内存探针（20 万键，HeapAlloc/VmRSS 卡 32MiB）。
offset-mem:
	go run ./cmd/offsetdemo mem --keys 200000 --limit-mib 32

# 真实两个进程的重启验证：seed 写快照，verify 新进程恢复位点并拦截陈旧提交。
offset-restart:
	rm -f /tmp/gonet-offset-state.json
	go run ./cmd/offsetdemo seed  --state /tmp/gonet-offset-state.json
	go run ./cmd/offsetdemo verify --state /tmp/gonet-offset-state.json
