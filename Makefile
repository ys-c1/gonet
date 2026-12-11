.PHONY: test vet verify-flowctl

test:
	go test ./...

vet:
	go vet ./...

# flowctl 配额模块的完整验收：测试 + 竞态 + 基准 + 题面口径负载。
# 输出见 reports/flowctl/verify.log 与 reports/flowctl/accept.json。
verify-flowctl:
	bash scripts/verify_flowctl.sh
