.PHONY: test vet verify-reuseport

test:
	go test ./...

vet:
	go vet ./...

# reuseport 模块的完整验收：全量测试 + 竞态检测 + 基准 + 题面口径验证。
# 输出见 reports/reuseport/verify.log 与 reports/reuseport/accept.json。
verify-reuseport:
	bash scripts/verify_reuseport.sh
