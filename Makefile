.PHONY: test vet race verify fmt

test:
	go test ./...

vet:
	go vet ./...

race:
	go test -race ./...

# tcpwindow 题面端到端验收：事故复现 + 全部量化门槛 + JSON 报告。
verify:
	go run ./cmd/tcpverify

fmt:
	gofmt -w internal/tcpwindow cmd/tcpverify
