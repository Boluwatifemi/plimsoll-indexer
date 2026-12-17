.PHONY: all build test lint fmt generate

all: build

build:
	go build -o bin/plimsoll-indexer ./cmd/plimsoll-indexer

test:
	go test -race ./...

lint:
	golangci-lint run

fmt:
	gofmt -w .

# `make generate` regenerates the committed OpenAPI document from the API's
# route table (internal/api/routes.go) and its component schemas
# (internal/api/openapi.components.yaml). CI runs it and fails when the output
# differs from what is committed, so the published spec cannot drift from the
# served API.
generate:
	go run ./cmd/openapi
