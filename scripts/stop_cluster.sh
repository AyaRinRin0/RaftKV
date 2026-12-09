#!/usr/bin/env bash
# 停止由 start_cluster.sh 启动的节点。
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

if [[ ! -f data/pids ]]; then
  echo "no data/pids, nothing to stop"
  exit 0
fi

while read -r pid; do
  [[ -z "$pid" ]] && continue
  if kill -0 "$pid" 2>/dev/null; then
    kill -TERM "$pid" 2>/dev/null || true
  fi
done < data/pids

# 给节点最多 5 秒优雅退出，之后强制终止。
for _ in $(seq 1 50); do
  alive=false
  while read -r pid; do
    [[ -z "$pid" ]] && continue
    if kill -0 "$pid" 2>/dev/null; then
      alive=true
      break
    fi
  done < data/pids
  [[ "$alive" == false ]] && break
  sleep 0.1
done

while read -r pid; do
  [[ -z "$pid" ]] && continue
  kill -KILL "$pid" 2>/dev/null || true
done < data/pids

rm -f data/pids
echo "cluster stopped"
