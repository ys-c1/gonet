.PHONY: test vet verify-acceptdist

test:
	go test ./...

vet:
	go vet ./...

# acceptdist 模块（8 worker 惊群/分配不均）完整验收：
# gofmt + vet + 全量测试 + -race + 基准 + 量化门槛程序。
# 产物见 reports/acceptdist/verify.log 与 reports/acceptdist/accept.json。
verify-acceptdist:
	bash scripts/verify_acceptdist.sh
