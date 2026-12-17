#!/usr/bin/env bash
# 冒烟脚本：启动集群，检查健康与状态接口。
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

./scripts/start_cluster.sh

echo
echo "health:"
curl -fsS http://127.0.0.1:8001/healthz
echo
echo "status:"
curl -fsS http://127.0.0.1:8001/status
echo

cat <<'EOF'

控制台：http://127.0.0.1:8001/
CLI：./bin/raftkvctl -addr http://127.0.0.1:8001 status
配置驱动示例：./bin/configcenter -key config/demo
停止集群：./scripts/stop_cluster.sh
EOF
