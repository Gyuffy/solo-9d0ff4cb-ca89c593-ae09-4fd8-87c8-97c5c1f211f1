#!/usr/bin/env bash
# 本地一键验证：单元测试 + 启动 API + 端到端故事线自检 + 崩溃恢复 E2E。
# 用法：bash scripts/verify.sh [PORT]
set -euo pipefail

cd "$(dirname "$0")/.."
PORT="${1:-${PORT:-8080}}"
BASE_URL="http://127.0.0.1:${PORT}"
# 持久化数据目录隔离到临时目录，验证过程不污染仓库
export PLOTTER_DATA_DIR="${PLOTTER_DATA_DIR:-/tmp/plotter-verify-data}"
rm -rf "${PLOTTER_DATA_DIR}"

echo "== 1/4 引擎单元测试（含 at_seq / compact / 崩溃恢复 / 内存预算）=="
python3 -m unittest discover -s tests -v

echo "== 2/4 启动 API（端口 ${PORT}，数据目录 ${PLOTTER_DATA_DIR}）=="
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

echo "== 3/4 端到端故事线自检（141 项断言）=="
python3 scripts/selftest.py --base-url "${BASE_URL}"

echo "== 4/4 崩溃恢复 / 半写截断 E2E（自管服务进程，独立端口/数据目录）=="
python3 scripts/recovery_e2e.py

echo "全部验证通过。"
