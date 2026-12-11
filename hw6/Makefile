.PHONY: check integration
check:
	go test ./...
	go vet ./...
	docker compose config --quiet

integration:
	INTEGRATION=1 go test -v -count=1 -timeout 15m ./internal/integration
