.PHONY: test vet dedup-check dedup-demo dedup-restart

test:
	go test ./...

vet:
	go vet ./...

# dedup 模块完整验收：race 测试、基准、指标演示与真实跨进程重启。
dedup-check:
	bash scripts/dedup-check.sh

# 只跑进程内指标演示（1200 次复现 / 重启 8000 / 延迟 / 内存 / 并发 / 长跑对照）。
dedup-demo:
	go run ./cmd/dedupdemo all

# 真实两个进程的重启验证：seed 写快照，verify 新进程加载并拦截 8000 条。
dedup-restart:
	rm -f /tmp/gonet-dedup-state.bin
	go run ./cmd/dedupdemo seed  --state /tmp/gonet-dedup-state.bin --keys 20000 --redeliver 1200
	go run ./cmd/dedupdemo verify --state /tmp/gonet-dedup-state.bin --dup 8000 --keys 20000
