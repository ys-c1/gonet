test:
	go test ./...

vet:
	go vet ./...

verify-dns:
	bash scripts/verify_dnscache.sh
