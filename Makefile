.PHONY: test vet verify-connpool

test:
	go test ./...

vet:
	go vet ./...

# connpool 模块的完整验收：全量测试 + 竞态检测 + 基准 + 名额 200 的 SLO 负载。
# 输出见 reports/connpool/verify.log 与 reports/connpool/accept.json。
verify-connpool:
	bash scripts/verify_connpool.sh
