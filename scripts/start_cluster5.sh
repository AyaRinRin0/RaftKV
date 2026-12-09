#!/usr/bin/env bash
# 启动本地 5 节点集群，等待 /healthz 就绪。
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

if [[ -f data/pids ]]; then
  ./scripts/stop_cluster.sh
fi

make build
mkdir -p data

pids=()
for n in 1 2 3 4 5; do
  ./bin/raftkv -config "configs5/node${n}.json" -enable-admin > "data/node${n}.log" 2>&1 &
  pids+=("$!")
done
printf '%s\n' "${pids[@]}" > data/pids

for n in 1 2 3 4 5; do
  port=$((8000 + n))
  ready=false
  for _ in $(seq 1 50); do
    if curl -fsS "http://127.0.0.1:${port}/healthz" >/dev/null 2>&1; then
      ready=true
      break
    fi
    sleep 0.1
  done
  if [[ "$ready" != true ]]; then
    echo "node n${n} on port ${port} did not become healthy" >&2
    tail -n 20 "data/node${n}.log" >&2 || true
    exit 1
  fi
done

echo "5-node cluster started: http://127.0.0.1:8001/"
