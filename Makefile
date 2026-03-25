.PHONY: build test test-slow test-cover

build:
	go build -o aipair ./cmd/aipair

test:
	go test -count=1 -race -short ./...

test-slow:
	go test -count=1 -race -v ./...

test-cover:
	go test -count=1 -race -short -coverprofile=coverage.out ./...
