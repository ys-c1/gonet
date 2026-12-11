.PHONY: test vet verify-tlssession

test:
	go test ./...

vet:
	go vet ./...

# tlssession 模块的完整验收：vet、构建、全量测试、tlssession 竞态重复、
# 基准与 60ms/32MB/复用上限/过期拒绝/边界不退化的量化负载。
# 输出见 reports/tlssession/verify.log 与 reports/tlssession/accept.json。
verify-tlssession:
	bash scripts/verify_tlssession.sh
