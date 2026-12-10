test:
	go test ./...

vet:
	go vet ./...

# poller 模块完整验收（格式/vet/全量测试/-race/基准/SLO 负载与量化门槛）。
verify-poller:
	bash scripts/verify_poller.sh

# 仅 poller 包竞态测试。
race-poller:
	go test -race -count=1 ./internal/poller/
