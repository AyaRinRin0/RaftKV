#!/usr/bin/env bash
# 运行性能基线并把环境与原始输出保存到 docs/assets。
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
mkdir -p docs/assets

out="docs/assets/performance-$(date +%Y%m%d-%H%M%S).txt"
{
  echo "# RaftKV performance baseline"
  date -Is
  uname -a
  go version
  echo "nproc: $(nproc)"
  echo
  go test ./test -run 'TestPerformanceBaseline' -v -count=1
} 2>&1 | tee "$out"

echo
echo "saved to $out"
