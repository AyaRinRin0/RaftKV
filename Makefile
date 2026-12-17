GO ?= go
BIN := bin/raftkv
COMPOSE_FILE := deploy/docker-compose.yml

# Prefer Compose if available; otherwise the docker run fallback scripts are used.
ifeq ($(origin COMPOSE), undefined)
COMPOSE := $(shell if docker compose version >/dev/null 2>&1; then echo "docker compose"; elif command -v docker-compose >/dev/null 2>&1; then echo "docker-compose"; fi)
endif

.PHONY: build test race fmt vet run clean start start5 stop reset up down docker-reset demo demo-snapshot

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

ifeq ($(strip $(COMPOSE)),)
up:
	./scripts/docker_up.sh

down:
	./scripts/docker_down.sh

docker-reset:
	./scripts/docker_reset.sh
else
up:
	$(COMPOSE) -f $(COMPOSE_FILE) up -d --build

down:
	$(COMPOSE) -f $(COMPOSE_FILE) down

docker-reset:
	$(COMPOSE) -f $(COMPOSE_FILE) down -v
endif

demo:
	./scripts/demo.sh

demo-snapshot:
	./scripts/demo_snapshot.sh

clean:
	rm -rf bin data
