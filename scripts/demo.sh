#!/usr/bin/env bash
# 启动 Docker Compose 集群并给出控制台入口。
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

if ! command -v docker >/dev/null 2>&1; then
  echo "未找到 docker，请先安装 Docker 或改用 make start 本地模式。" >&2
  exit 1
fi

if docker compose version >/dev/null 2>&1; then
  RESTART_CMD="docker compose -f deploy/docker-compose.yml start n2"
elif command -v docker-compose >/dev/null 2>&1; then
  RESTART_CMD="docker-compose -f deploy/docker-compose.yml start n2"
else
  RESTART_CMD="docker start raftkv-n2"
fi

make up

echo "等待集群就绪..."
for _ in $(seq 1 60); do
  if curl -fsS http://127.0.0.1:8001/healthz >/dev/null 2>&1; then
    break
  fi
  sleep 0.5
done

sleep 1
echo
for port in 8001 8002 8003; do
  echo -n "node on ${port}: "
  curl -fsS "http://127.0.0.1:${port}/status" || true
  echo
done

cat <<EOF

控制台：http://127.0.0.1:8001/
建议从 Follower 页面点击“终止当前 Leader”观察自动切换。
重新启动被终止的节点：${RESTART_CMD}
停止集群：make down
清理数据：make docker-reset
EOF
