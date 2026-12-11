#!/usr/bin/env bash
# 本地一键验证：单元测试 + 启动 API + 端到端故事线自检。
# 用法：bash scripts/verify.sh [PORT]
set -euo pipefail

cd "$(dirname "$0")/.."
PORT="${1:-${PORT:-8080}}"
BASE_URL="http://127.0.0.1:${PORT}"

echo "== 1/3 引擎单元测试 =="
python3 -m unittest discover -s tests -v

echo "== 2/3 启动 API（端口 ${PORT}）=="
PORT="${PORT}" PLOTTER_STROKE_DELAY_MS="${PLOTTER_STROKE_DELAY_MS:-20}" \
  python3 -m app.server &
SRV_PID=$!
cleanup() { kill "${SRV_PID}" 2>/dev/null || true; wait "${SRV_PID}" 2>/dev/null || true; }
trap cleanup EXIT

for _ in $(seq 1 60); do
  if curl -sf "${BASE_URL}/health" >/dev/null 2>&1; then break; fi
  sleep 0.25
done
curl -sf "${BASE_URL}/health" >/dev/null || { echo "服务未能启动"; exit 1; }

echo "== 3/3 端到端自检 =="
python3 scripts/selftest.py --base-url "${BASE_URL}"

echo "全部验证通过。"
