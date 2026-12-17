#!/usr/bin/env bash
# 没有 Docker Compose 插件时的等价启动脚本：使用 docker run 启动 3 个容器。
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

if ! command -v docker >/dev/null 2>&1; then
  echo "未找到 docker，请安装 Docker 或改用 make start 本地模式。" >&2
  exit 1
fi

NETWORK="raftkv-net"
if ! docker network inspect "$NETWORK" >/dev/null 2>&1; then
  docker network create "$NETWORK" >/dev/null
fi

docker build --network=host -f deploy/Dockerfile -t raftkv:local .

for n in 1 2 3; do
  docker rm -f "raftkv-n${n}" >/dev/null 2>&1 || true
  docker run -d \
    --name "raftkv-n${n}" \
    --network "$NETWORK" \
    --network-alias "n${n}" \
    -p "127.0.0.1:800${n}:800${n}" \
    -v "$ROOT/deploy/configs:/configs:ro" \
    -v "raftkv-n${n}-data:/data" \
    raftkv:local -config "/configs/node${n}.json" -enable-admin >/dev/null
done

for n in 1 2 3; do
  port=$((8000 + n))
  ready=false
  for _ in $(seq 1 60); do
    if curl -fsS "http://127.0.0.1:${port}/healthz" >/dev/null 2>&1; then
      ready=true
      break
    fi
    sleep 0.25
  done
  if [[ "$ready" != true ]]; then
    echo "node n${n} on port ${port} did not become healthy" >&2
    docker logs --tail 20 "raftkv-n${n}" >&2 || true
    exit 1
  fi
done

echo "cluster started (docker run fallback): http://127.0.0.1:8001/"
