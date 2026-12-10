.PHONY: test vet race verify-ns bench-ns

test:
	go test ./...

vet:
	go vet ./...

# 竞态检测：本任务的并发启动/并发检测/边界 churn 路径都有 -race 测试覆盖。
race:
	go test -race -count=1 ./...

# 命名空间网络隔离整改的端到端验收：7 项 KPI 全过退出码 0，否则 1。
verify-ns:
	go run ./cmd/nsverify

# nscheck / portmap 关键路径基准。
bench-ns:
	go test -bench=. -run='^$$' -count=1 ./internal/nscheck/... ./internal/portmap/...
