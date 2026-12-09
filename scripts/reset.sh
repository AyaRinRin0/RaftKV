#!/usr/bin/env bash
# 停止集群并清理运行时数据，保证下次演示从干净状态开始。
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

./scripts/stop_cluster.sh
rm -rf data
echo "data directory removed"
