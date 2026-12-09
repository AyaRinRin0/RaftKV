GO ?= go
BIN := bin/raftkv

.PHONY: build test race fmt vet run clean start stop reset

build:
	$(GO) build -o $(BIN) ./cmd/raftkv

test:
	$(GO) test ./...

race:
	$(GO) test -race ./...

fmt:
	$(GO) fmt ./...

vet:
	$(GO) vet ./...

run: build
	./$(BIN) -config configs/node1.json

start:
	./scripts/start_cluster.sh

stop:
	./scripts/stop_cluster.sh

reset:
	./scripts/reset.sh

clean:
	rm -rf bin data
