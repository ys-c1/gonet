.PHONY: test vet verify-backlog

test:
	go test ./...

vet:
	go vet ./...

# backlog 模块的完整验收：全量测试 + 竞态检测 + 基准 + 2000 突发 SLO 负载。
# 输出见 reports/backlog/verify.log 与 reports/backlog/accept.json。
verify-backlog:
	bash scripts/verify_backlog.sh
