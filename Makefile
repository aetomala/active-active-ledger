.PHONY: build test lint fmt tidy ci

PKG := ./...

build:
	go build $(PKG)

# One package at a time: tests that measure time fail falsely in parallel.
# -count=1: a stored result says nothing about the database of this run.
# -v: shows how many tests ran, and how many were skipped.
test:
	go test -race -p 1 -count=1 -v $(PKG)

lint:
	go vet $(PKG)

fmt:
	@test -z "$$(gofmt -l .)" || { gofmt -l .; echo "gofmt: the files above need formatting"; exit 1; }

tidy:
	go mod tidy -diff

ci: lint fmt tidy build test
