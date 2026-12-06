#!/usr/bin/env bash
# 无 Docker 环境下的本地等价演示：
#   1. 检查 FastAPI 依赖
#   2. 以与 docker-compose.yml 相同的关键环境变量启动 uvicorn（127.0.0.1:8000）
#   3. 运行 scripts/verify_e2e.py 全量实测（并行占段 / 过期重领 / 碎片 / 凭证）
#   4. 退出时自动停止服务
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
PY="${PYTHON:-python3}"
PORT="${PORT:-8000}"

if ! "$PY" -c "import fastapi, uvicorn" >/dev/null 2>&1; then
  echo "[local-demo] 缺少运行依赖，请先执行：" >&2
  echo "  $PY -m pip install -r requirements.txt" >&2
  echo "（运行测试还需要：$PY -m pip install -r requirements-dev.txt）" >&2
  exit 2
fi

RUN_DIR="$ROOT/.localrun/data"
mkdir -p "$RUN_DIR"
export PACKAGE_PATH="$RUN_DIR/package.bin"
export PACKAGE_SIZE="${PACKAGE_SIZE:-67108864}"          # 64 MiB 定长包
export CLAIM_DEFAULT_TTL_SECONDS="${CLAIM_DEFAULT_TTL_SECONDS:-30}"
export CLAIM_MAX_TTL_SECONDS="${CLAIM_MAX_TTL_SECONDS:-3600}"
export REAP_INTERVAL_SECONDS="${REAP_INTERVAL_SECONDS:-1}"
export ENABLE_ADMIN_RESET="${ENABLE_ADMIN_RESET:-1}"

echo "[local-demo] 启动服务: http://127.0.0.1:${PORT}/docs"
echo "[local-demo] 定长包: ${PACKAGE_PATH} (${PACKAGE_SIZE} bytes)"
"$PY" -m uvicorn app.main:app --host 127.0.0.1 --port "$PORT" \
  >"$ROOT/.localrun/uvicorn.log" 2>&1 &
SRV_PID=$!

cleanup() {
  kill "$SRV_PID" 2>/dev/null || true
  wait "$SRV_PID" 2>/dev/null || true
}
trap cleanup EXIT INT TERM

for _ in $(seq 1 60); do
  if curl -fsS "http://127.0.0.1:${PORT}/healthz" >/dev/null 2>&1; then
    break
  fi
  sleep 0.5
done

"$PY" "$ROOT/scripts/verify_e2e.py" \
  --base-url "http://127.0.0.1:${PORT}" \
  --package-file "$PACKAGE_PATH" \
  --out "$ROOT/.localrun/e2e-result.json"

# 第二轮：增量登记写入量 + 归并单点快照 + 并发提交边界实测（纯标准库）。
echo "[local-demo] 运行增量登记/归并实测套件 verify_incremental.py suite"
"$PY" "$ROOT/scripts/verify_incremental.py" suite \
  --base-url "http://127.0.0.1:${PORT}" \
  --data-dir "$RUN_DIR" \
  --out "$ROOT/.localrun/incr-suite.json"
