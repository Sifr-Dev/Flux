.PHONY: all build test race vet fmt fmt-check bench clean

BIN := bin/flux

all: build

build:
	go build -o $(BIN) ./cmd/flux
	go build -o bin/fluxbench ./cmd/fluxbench

test:
	go test ./...

race:
	go test -race -timeout 600s ./...

vet:
	go vet ./...

fmt:
	gofmt -l -w cmd internal

fmt-check:
	@out=$$(gofmt -l cmd internal); if [ -n "$$out" ]; then echo "gofmt needed:"; echo "$$out"; exit 1; fi

bench:
	go build -o bin/fluxbench ./cmd/fluxbench
	./bin/fluxbench --out benchmarks/results.json

clean:
	rm -rf bin bench-data
