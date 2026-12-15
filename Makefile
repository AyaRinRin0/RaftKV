GO ?= go
BIN := bin/raftkv
COMPOSE ?= docker compose
COMPOSE_FILE := deploy/docker-compose.yml

.PHONY: build test race fmt vet run clean start start5 stop reset up down docker-reset demo

build:
	$(GO) build -o $(BIN) ./cmd/raftkv
	$(GO) build -o bin/raftkvctl ./cmd/raftkvctl
	$(GO) build -o bin/configcenter ./examples/configcenter

test:
	$(GO) test ./...

race:
	$(GO) test -race ./...

fmt:
	$(GO) fmt ./...

vet:
	$(GO) vet ./...

run: build
	./$(BIN) -config configs/node1.json -enable-admin

start:
	./scripts/start_cluster.sh

start5:
	./scripts/start_cluster5.sh

stop:
	./scripts/stop_cluster.sh

reset:
	./scripts/reset.sh

up:
	$(COMPOSE) -f $(COMPOSE_FILE) up -d --build

down:
	$(COMPOSE) -f $(COMPOSE_FILE) down

docker-reset:
	$(COMPOSE) -f $(COMPOSE_FILE) down -v

demo:
	./scripts/demo.sh

clean:
	rm -rf bin data
