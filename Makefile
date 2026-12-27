.PHONY: build test lint fmt tidy ci

PKG := ./...

build:
	go build $(PKG)

# One package at a time: tests that measure time fail falsely in parallel.
test:
	go test -race -p 1 $(PKG)

lint:
	go vet $(PKG)

fmt:
	@test -z "$$(gofmt -l .)" || { gofmt -l .; echo "gofmt: the files above need formatting"; exit 1; }

tidy:
	go mod tidy -diff

ci: lint fmt tidy build test
