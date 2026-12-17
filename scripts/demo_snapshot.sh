#!/usr/bin/env bash
# 快照演示：自动查找 Leader，写入一批 key 触发快照，并显示 WAL/快照大小。
# 支持 Docker Compose、无 Compose 的 docker run fallback 和本地 make start 模式。
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

COUNT="${SNAPSHOT_DEMO_KEYS:-110}"

leader=""
leader_port=""
for _ in $(seq 1 50); do
  for p in 8001 8002 8003 8004 8005; do
    if status=$(curl -fsS "http://127.0.0.1:${p}/status" 2>/dev/null); then
      candidate=$(printf '%s' "$status" | python3 -c 'import json,sys; print(json.load(sys.stdin).get("leader",""))' 2>/dev/null || true)
      if [[ -n "$candidate" ]]; then
        leader="$candidate"
        leader_port=$((8000 + ${leader#n}))
        break 2
      fi
    fi
  done
  sleep 0.2
done

if [[ -z "$leader" || -z "$leader_port" ]]; then
  echo "未找到可达的 Leader，请先启动集群（make up / make start / make start5）。" >&2
  exit 1
fi

echo "leader: ${leader} (127.0.0.1:${leader_port})"
echo "写入 ${COUNT} 个 key ..."
for i in $(seq 1 "$COUNT"); do
  curl -fsS -o /dev/null -X PUT "http://127.0.0.1:${leader_port}/kv/snap-${i}" \
    -H 'Content-Type: application/json' \
    -d "{\"value\":\"v${i}\"}"
done
echo "写入完成。"

echo
echo "--- /status ---"
curl -fsS "http://127.0.0.1:${leader_port}/status"
echo

echo "--- ${leader} 数据文件 ---"
if command -v docker >/dev/null 2>&1 && \
   docker compose version >/dev/null 2>&1 && \
   docker compose -f deploy/docker-compose.yml ps -q "$leader" 2>/dev/null | grep -q .; then
  docker compose -f deploy/docker-compose.yml exec -T "$leader" ls -lh "/data/${leader}"
elif command -v docker >/dev/null 2>&1 && \
     docker ps --format '{{.Names}}' | grep -qx "raftkv-${leader}"; then
  docker exec "raftkv-${leader}" ls -lh "/data/${leader}"
elif [[ -d "data/${leader}" ]]; then
  ls -lh "data/${leader}"
else
  echo "未找到 ${leader} 的数据目录（可能节点未运行）。"
fi

echo
echo "提示：/status 中 baseIndex 与 lastSnapshotIndex 应接近快照阈值，WAL 只剩快照后的日志。"
