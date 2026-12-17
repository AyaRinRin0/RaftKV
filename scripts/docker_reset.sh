#!/usr/bin/env bash
# 停止 docker_up.sh 启动的容器并删除数据卷。
set -euo pipefail

./scripts/docker_down.sh
for n in 1 2 3; do
  docker volume rm "raftkv-n${n}-data" >/dev/null 2>&1 || true
done
echo "containers and volumes removed"
