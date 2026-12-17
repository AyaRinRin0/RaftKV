#!/usr/bin/env bash
# 停止 docker_up.sh 启动的容器（保留数据卷）。
set -euo pipefail

for n in 1 2 3; do
  docker rm -f "raftkv-n${n}" >/dev/null 2>&1 || true
done
docker network rm raftkv-net >/dev/null 2>&1 || true
echo "cluster stopped"
