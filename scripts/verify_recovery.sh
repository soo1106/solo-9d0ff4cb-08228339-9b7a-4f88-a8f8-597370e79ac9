#!/usr/bin/env bash
# 增量登记/交班归并 —— 中断恢复与兼容性实测编排（无 Docker 环境的等价真机验证）。
#
# 用与容器 CMD 相同的 `python -m uvicorn app.main:app` 在 .localrun/incr/ 下
# 拉起多个临时服务，覆盖：
#   S1 归并在“清单已替换、delta 未清理”窗口被 SIGKILL -> 重启全部片可读 + 启动 GC
#   S2 归并在“清单替换前”被 SIGKILL -> 重启从 delta 全量恢复 -> 归并成功
#   S3 归并写清单失败（数据目录只读）-> 500 且 delta 全保留 -> 恢复后归并成功
#   S4 手工注入写一半/损坏的 delta -> 坏登记隔离不生效，好片全部可读
#   S5 第一轮原格式清单的旧包直接启动 -> 新增量 + 归并 -> 复制交接物 -> 新服务直接启动
#   S6 admin/reset 清零后重启 -> 旧片一律 404，清单/增量目录不存在
#   S7 完整 verify_incremental.py suite：单片写入量实测 + 归并期间并发提交边界
#
# 用法：bash scripts/verify_recovery.sh
# 依赖：Python 3.11 + requirements（本机引导环境会自动复用 /workspace/.home）。
set -u

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

PY="${PYTHON:-python3}"
SCRIPT="$ROOT/scripts/verify_incremental.py"
LOG_DIR="$ROOT/.localrun/incr"
SUMMARY="$LOG_DIR/recovery-summary.txt"
mkdir -p "$LOG_DIR"
: > "$SUMMARY"

FAILURES=0
PIDS=()

# 复用基线会话引导到 /workspace/.home 的用户站点包（若系统 Python 缺依赖）。
if ! "$PY" -c "import fastapi, uvicorn" >/dev/null 2>&1; then
  if [ -d "$ROOT/.home/.local/lib/python3.11/site-packages" ]; then
    export HOME="$ROOT/.home"
    export PYTHONPATH="$ROOT/.home/.local/lib/python3.11/site-packages${PYTHONPATH:+:$PYTHONPATH}"
    echo "[setup] 使用引导依赖 $PYTHONPATH" | tee -a "$SUMMARY"
  fi
fi

log() { echo "$@" | tee -a "$SUMMARY"; }
pass() { log "PASS  $*"; }
fail() { log "FAIL  $*"; FAILURES=$((FAILURES + 1)); }

cleanup_all() {
  for pid in "${PIDS[@]:-}"; do
    [ -n "$pid" ] || continue
    kill -TERM "$pid" 2>/dev/null || true
  done
  sleep 1
  for pid in "${PIDS[@]:-}"; do
    [ -n "$pid" ] || continue
    kill -KILL "$pid" 2>/dev/null || true
    wait "$pid" 2>/dev/null || true
  done
}
trap cleanup_all EXIT INT TERM

# start_srv <name> <port> <data_dir> [fault_point] [hold_ms] [package_size]
start_srv() {
  local name="$1" port="$2" datadir="$3" fault="${4:-}" hold="${5:-0}" pkgsize="${6:-8388608}"
  mkdir -p "$datadir"
  local logf="$LOG_DIR/$name.uvicorn.log"
  MERGE_FAULT_POINT="$fault" MERGE_HOLD_MS="$hold" \
  PACKAGE_PATH="$datadir/package.bin" PACKAGE_SIZE="$pkgsize" \
  REAP_INTERVAL_SECONDS="0.2" CLAIM_DEFAULT_TTL_SECONDS="30" ENABLE_ADMIN_RESET="1" \
    "$PY" -m uvicorn app.main:app --host 127.0.0.1 --port "$port" \
      >"$logf" 2>&1 &
  local pid=$!
  PIDS+=("$pid")
  echo "$pid" > "$LOG_DIR/$name.pid"
  if ! "$PY" "$SCRIPT" lab-health --base-url "http://127.0.0.1:$port" --timeout 40 \
        >"$LOG_DIR/$name.health.json" 2>&1; then
    fail "[$name] 服务启动失败，见 $logf"
    tail -30 "$logf" >> "$SUMMARY"
    return 1
  fi
  pass "[$name] 服务就绪 port=$port data=$datadir fault=${fault:-<none>} hold=${hold}ms"
}

stop_pid() {
  local pid="$1"
  kill -TERM "$pid" 2>/dev/null || true
  for _ in $(seq 1 50); do
    kill -0 "$pid" 2>/dev/null || break
    sleep 0.1
  done
  kill -KILL "$pid" 2>/dev/null || true
  wait "$pid" 2>/dev/null || true
}

stop_srv() {
  local name="$1"
  local pid
  pid="$(cat "$LOG_DIR/$name.pid" 2>/dev/null || true)"
  [ -n "$pid" ] && stop_pid "$pid"
  pass "[$name] 已停止"
}

wait_http_down() {
  local port="$1"
  for _ in $(seq 1 50); do
    if ! curl -fsS --max-time 1 "http://127.0.0.1:$port/healthz" >/dev/null 2>&1; then
      return 0
    fi
    sleep 0.2
  done
  return 1
}

run_lab() {
  local name="$1"; shift
  "$PY" "$SCRIPT" "$@" >"$LOG_DIR/$name.out" 2>&1
  local rc=$?
  cat "$LOG_DIR/$name.out" | tee -a "$SUMMARY" >/dev/null
  return $rc
}

py_assert() {
  local name="$1"; local code="$2"
  if "$PY" -c "$code"; then
    pass "$name"
  else
    fail "$name"
  fi
}

# ================================================================ S1
section() { log ""; log "==== $* ===="; }

section "S1 归并后清理前 SIGKILL（after_manifest_replace_before_cleanup）"
D1="$LOG_DIR/s1-after"; rm -rf "$D1"; mkdir -p "$D1"
start_srv s1 8141 "$D1" after_manifest_replace_before_cleanup 0 || true
run_lab s1-submit lab-submit --base-url http://127.0.0.1:8141 \
  --n 120 --size 2048 --prefix s1 --state "$D1/state.json" || fail "S1 提交 120 片失败"
"$PY" "$SCRIPT" lab-merge --base-url http://127.0.0.1:8141 >"$D1/merge.out" 2>&1 || true
log "S1 merge 输出: $(cat "$D1/merge.out" | head -c 300)"
S1_PID="$(cat "$LOG_DIR/s1.pid")"
wait_http_down 8141 && pass "S1 故障点 SIGKILL 后端口已关闭" || fail "S1 进程未按故障点退出"
wait "$S1_PID" 2>/dev/null || true
py_assert "S1 崩溃点磁盘：清单 base_seq=120 且含 120 片，120 个 delta 仍在" "
import json, pathlib
d = pathlib.Path('$D1')
m = json.loads((d/'package.bin.manifest.json').read_text())
assert m['base_seq'] == 120, m.get('base_seq')
assert len(m['tiles']) == 120, len(m['tiles'])
assert len(list((d/'package.bin.manifest.d').glob('delta-*.delta.json'))) == 120
"
start_srv s1b 8141 "$D1" "" 0 || true
if run_lab s1-verify-restart lab-verify --base-url http://127.0.0.1:8141 \
     --state "$D1/state.json" --data-dir "$D1"; then
  pass "S1 重启后 120 片 API+包体逐字节读回"
else
  fail "S1 重启后读回不一致（见 $LOG_DIR/s1-verify-restart.out）"
fi
"$PY" "$SCRIPT" lab-status --base-url http://127.0.0.1:8141 >"$D1/status.json" 2>&1 || true
py_assert "S1 重启启动 GC 已清理陈旧 delta，水位=120" "
import json
s = json.load(open('$D1/status.json'))['status']
assert s['manifest_base_seq'] == 120, s
assert s['delta_file_count'] == 0, s['delta_file_count']
"
if run_lab s1-remerge lab-merge --base-url http://127.0.0.1:8141; then
  pass "S1 重启后重试归并成功"
else
  fail "S1 重试归并失败"
fi
run_lab s1-verify-final lab-verify --base-url http://127.0.0.1:8141 \
  --state "$D1/state.json" --data-dir "$D1" || fail "S1 归并后读回失败"
stop_srv s1b

# ================================================================ S2
section "S2 清单替换前 SIGKILL（before_manifest_replace），从 delta 恢复"
D2="$LOG_DIR/s2-before"; rm -rf "$D2"; mkdir -p "$D2"
start_srv s2 8142 "$D2" before_manifest_replace 0 || true
run_lab s2-submit lab-submit --base-url http://127.0.0.1:8142 \
  --n 120 --size 2048 --prefix s2 --state "$D2/state.json" || fail "S2 提交失败"
"$PY" "$SCRIPT" lab-merge --base-url http://127.0.0.1:8142 >"$D2/merge.out" 2>&1 || true
log "S2 merge 输出: $(cat "$D2/merge.out" | head -c 300)"
S2_PID="$(cat "$LOG_DIR/s2.pid")"
wait_http_down 8142 && pass "S2 故障点 SIGKILL 后端口已关闭" || fail "S2 进程未退出"
wait "$S2_PID" 2>/dev/null || true
py_assert "S2 崩溃点：尚无正式清单，120 个 delta 完整在位" "
import pathlib
d = pathlib.Path('$D2')
assert not (d/'package.bin.manifest.json').exists()
assert len(list((d/'package.bin.manifest.d').glob('delta-*.delta.json'))) == 120
"
start_srv s2b 8142 "$D2" "" 0 || true
if run_lab s2-verify lab-verify --base-url http://127.0.0.1:8142 \
     --state "$D2/state.json" --data-dir "$D2"; then
  pass "S2 重启后仅凭 delta 重放，120 片全部读回"
else
  fail "S2 delta 恢复读回失败"
fi
"$PY" "$SCRIPT" lab-status --base-url http://127.0.0.1:8142 >"$D2/status.json" 2>&1 || true
py_assert "S2 恢复后清单不存在、待归并 delta=120、next_seq=121" "
import json
s = json.load(open('$D2/status.json'))['status']
assert s['manifest_exists'] is False, s
assert s['delta_file_count'] == 120, s
assert s['next_seq'] == 121, s
"
if run_lab s2-merge lab-merge --base-url http://127.0.0.1:8142; then
  pass "S2 恢复后归并成功"
else
  fail "S2 归并失败"
fi
py_assert "S2 归并后原格式清单 base_seq=120 且 delta 清空" "
import json, pathlib
d = pathlib.Path('$D2')
m = json.loads((d/'package.bin.manifest.json').read_text())
assert m['format'] == 'tile-packager-manifest' and m['version'] == 1
assert m['base_seq'] == 120 and len(m['tiles']) == 120
assert len(list((d/'package.bin.manifest.d').glob('delta-*.delta.json'))) == 0
"
run_lab s2-verify-final lab-verify --base-url http://127.0.0.1:8142 \
  --state "$D2/state.json" --data-dir "$D2" || fail "S2 最终读回失败"
stop_srv s2b

# ================================================================ S3
section "S3 归并失败（数据目录只读）：结构化 500，delta 不丢，恢复后归并成功"
D3="$LOG_DIR/s3-merge-fail"; rm -rf "$D3"; mkdir -p "$D3"
start_srv s3 8143 "$D3" "" 0 || true
run_lab s3-submit lab-submit --base-url http://127.0.0.1:8143 \
  --n 20 --size 1024 --prefix s3 --state "$D3/state.json" || fail "S3 提交失败"
chmod 555 "$D3"
# 输出写到 LOG_DIR（数据目录此刻只读，不能在其中建文件）。
run_lab s3-merge-fail lab-merge --base-url http://127.0.0.1:8143 || true
chmod 755 "$D3"
if grep -q '"http_status": 500' "$LOG_DIR/s3-merge-fail.out" \
   && grep -q "MANIFEST_MERGE_FAILED" "$LOG_DIR/s3-merge-fail.out"; then
  pass "S3 只读目录下归并返回 500 MANIFEST_MERGE_FAILED"
else
  fail "S3 归并失败未按预期结构化报错: $(head -c 400 "$LOG_DIR/s3-merge-fail.out" 2>/dev/null)"
fi
py_assert "S3 归并失败后 20 个 delta 原样保留、无清单" "
import pathlib
d = pathlib.Path('$D3')
assert len(list((d/'package.bin.manifest.d').glob('delta-*.delta.json'))) == 20
assert not (d/'package.bin.manifest.json').exists()
"
if run_lab s3-merge-ok lab-merge --base-url http://127.0.0.1:8143; then
  pass "S3 权限恢复后归并成功"
else
  fail "S3 恢复后归并失败"
fi
run_lab s3-verify lab-verify --base-url http://127.0.0.1:8143 \
  --state "$D3/state.json" --data-dir "$D3" || fail "S3 读回失败"
stop_srv s3

# ================================================================ S4
section "S4 写一半/损坏的增量登记不生效，好片不受影响"
D4="$LOG_DIR/s4-partial"; rm -rf "$D4"; mkdir -p "$D4"
start_srv s4 8144 "$D4" "" 0 || true
run_lab s4-submit lab-submit --base-url http://127.0.0.1:8144 \
  --n 6 --size 1024 --prefix good --state "$D4/state.json" || fail "S4 提交失败"
stop_srv s4
run_lab s4-inject lab-inject-partial --data-dir "$D4" || fail "S4 注入失败"
start_srv s4b 8144 "$D4" "" 0 || true
if run_lab s4-verify-good lab-verify --base-url http://127.0.0.1:8144 \
     --state "$D4/state.json" --data-dir "$D4"; then
  pass "S4 6 个完好片在损坏登记存在时全部可读"
else
  fail "S4 好片读回失败"
fi
"$PY" "$SCRIPT" lab-status --base-url http://127.0.0.1:8144 >"$D4/status.json" 2>&1 || true
py_assert "S4 损坏 delta 被记录为无效并隔离到 quarantine" "
import json, pathlib
s = json.load(open('$D4/status.json'))['status']
assert len(s['invalid_delta_records']) == 1, s['invalid_delta_records']
q = pathlib.Path('$D4/package.bin.manifest.d/quarantine')
assert q.exists() and list(q.glob('*.invalid-*')), list(q.iterdir())
assert not list(pathlib.Path('$D4/package.bin.manifest.d').glob('delta-000000000999-*'))
"
if run_lab s4-broken-id lab-get-id --base-url http://127.0.0.1:8144 --tile partial-broken; then
  grep -q '"http_status": 404' "$LOG_DIR/s4-broken-id.out" && pass "S4 未写完整的登记编号 404 不生效" || fail "S4 损坏编号可被读到"
else
  fail "S4 lab-get-id 执行异常"
fi
stop_srv s4b

# ================================================================ S5
section "S5 已有原格式清单的旧包直接启动 + 归并 + 交接物新服务启动"
D5="$LOG_DIR/s5-legacy"; rm -rf "$D5"; mkdir -p "$D5"
run_lab s5-make-legacy lab-make-legacy --dir "$D5" --size 1048576 || fail "S5 构造旧包失败"
start_srv s5 8145 "$D5" "" 0 1048576 || true
if run_lab s5-verify-legacy lab-verify --base-url http://127.0.0.1:8145 \
     --state "$D5/legacy-state.json" --data-dir "$D5"; then
  pass "S5 第一轮原格式清单（无 base_seq）直接启动，2 片读回一致"
else
  fail "S5 旧清单启动读回失败"
fi
run_lab s5-new lab-submit --base-url http://127.0.0.1:8145 \
  --n 1 --size 512 --prefix legnew --state "$D5/new-state.json" || fail "S5 新片提交失败"
if run_lab s5-verify-new lab-verify --base-url http://127.0.0.1:8145 \
     --state "$D5/new-state.json" --data-dir "$D5"; then
  pass "S5 旧包上的新增量片可读"
else
  fail "S5 新片读回失败"
fi
if run_lab s5-merge lab-merge --base-url http://127.0.0.1:8145; then
  grep -q '"snapshot_seq": 1' "$LOG_DIR/s5-merge.out" && pass "S5 归并水位=1，清单合并旧 2 片+新 1 片" || fail "S5 归并水位异常"
else
  fail "S5 归并失败"
fi
stop_srv s5
start_srv s5b 8145 "$D5" "" 0 1048576 || true
run_lab s5-reverify-old lab-verify --base-url http://127.0.0.1:8145 \
  --state "$D5/legacy-state.json" --data-dir "$D5" || fail "S5 重启后旧片丢失"
run_lab s5-reverify-new lab-verify --base-url http://127.0.0.1:8145 \
  --state "$D5/new-state.json" --data-dir "$D5" || fail "S5 重启后新片丢失"
pass "S5 归并后重启：3 片全部读回"
stop_srv s5b

# 交接物：只复制包体 + 原格式清单（不带 delta 目录），新目录新服务直接启动。
H5="$LOG_DIR/s5-handover"; rm -rf "$H5"; mkdir -p "$H5"
cp "$D5/package.bin" "$D5/package.bin.manifest.json" "$H5/"
start_srv s5h 8146 "$H5" "" 0 1048576 || true
run_lab s5h-verify-old lab-verify --base-url http://127.0.0.1:8146 \
  --state "$D5/legacy-state.json" --data-dir "$H5" || fail "S5 交接包旧片读回失败"
run_lab s5h-verify-new lab-verify --base-url http://127.0.0.1:8146 \
  --state "$D5/new-state.json" --data-dir "$H5" || fail "S5 交接包新片读回失败"
pass "S5 随包体交接的原格式清单在全新目录直接启动，3 片可读"
stop_srv s5h

# ================================================================ S6
section "S6 清零后重启读不到旧片"
D6="$LOG_DIR/s6-reset"; rm -rf "$D6"; mkdir -p "$D6"
start_srv s6 8147 "$D6" "" 0 || true
run_lab s6-submit lab-submit --base-url http://127.0.0.1:8147 \
  --n 5 --size 256 --prefix reset --state "$D6/state.json" || fail "S6 提交失败"
run_lab s6-reset lab-reset --base-url http://127.0.0.1:8147 || fail "S6 reset 失败"
for i in 0000 0001 0002 0003 0004; do
  "$PY" "$SCRIPT" lab-get-id --base-url http://127.0.0.1:8147 --tile "reset-$i" >"$D6/get-$i.out" 2>&1
  grep -q '"http_status": 404' "$D6/get-$i.out" || fail "S6 reset 后 reset-$i 仍可读"
done
pass "S6 reset 后 5 个旧编号全部 404"
py_assert "S6 reset 删除清单与增量目录" "
import pathlib
d = pathlib.Path('$D6')
assert not (d/'package.bin.manifest.json').exists()
assert not (d/'package.bin.manifest.d').exists()
"
stop_srv s6
start_srv s6b 8147 "$D6" "" 0 || true
curl -fsS http://127.0.0.1:8147/healthz >"$D6/health-after-restart.json" 2>&1 || fail "S6 重启健康检查失败"
py_assert "S6 清零重启后 committed_tiles=0 pending_deltas=0" "
import json
h = json.load(open('$D6/health-after-restart.json'))
assert h['committed_tiles'] == 0 and h['pending_deltas'] == 0, h
"
for i in 0000 0001 0002 0003 0004; do
  "$PY" "$SCRIPT" lab-get-id --base-url http://127.0.0.1:8147 --tile "reset-$i" >"$D6/get-restart-$i.out" 2>&1
  grep -q '"http_status": 404' "$D6/get-restart-$i.out" || fail "S6 重启后 reset-$i 被读到"
done
pass "S6 清零并重启后 5 个旧片仍全部 404（旧片不会复活）"
stop_srv s6b

# ================================================================ S7
section "S7 完整 suite：单片写入量 + 归并期间并发提交 + 快照边界（MERGE_HOLD_MS=400）"
D7="$LOG_DIR/s7-suite"; rm -rf "$D7"; mkdir -p "$D7"
start_srv s7 8148 "$D7" "" 400 8388608 || true
if "$PY" "$SCRIPT" suite --base-url http://127.0.0.1:8148 --data-dir "$D7" \
     --out "$D7/suite-result.json" --measure-n 300 --measure-size 4096 --burst-n 24 \
     >"$D7/suite.log" 2>&1; then
  pass "S7 verify_incremental suite 全部检查通过（300 片写入量测量 + 24 并发归并）"
else
  fail "S7 suite 存在失败项，见 $D7/suite.log"
  grep -E "FAIL|结果：" "$D7/suite.log" | tee -a "$SUMMARY" || true
fi
# 摘录关键实测数字到总摘要。
"$PY" - "$D7/suite-result.json" <<'PY' >> "$SUMMARY" 2>&1 || true
import json, sys
r = json.load(open(sys.argv[1]))
m = r["metrics"]
mm = m["measurement"]; cm = m["concurrent_merge"]
print(f"S7 测量：delta={mm['delta_bytes_min']}..{mm['delta_bytes_max']}B "
      f"mean={mm['delta_bytes_mean']} spread={mm['delta_bytes_spread']}；"
      f"累计新路径={mm['new_cumulative_bytes']}B vs 旧口径={mm['old_cumulative_rewrite_bytes']}B "
      f"({mm['cumulative_ratio_old_over_new']}x)")
for row in mm["checkpoints"]:
    print(f"  k={row['k']:>3} old_rewrite={row['old_full_manifest_rewrite_bytes']:>6}B "
          f"delta={row['new_delta_file_bytes']:>4}B ratio={row['ratio_old_over_new']}x")
print(f"S7 并发归并：merge_wall={cm['merge_wall_seconds']}s snapshot_seq={cm['snapshot_seq']} "
      f"重叠请求={cm['overlapping_client_requests']}/{cm['burst_n']} "
      f"时点前={cm['burst_included_before_snapshot']} 时点后={cm['burst_after_snapshot']} "
      f"时点后片读回={cm['post_snapshot_tiles_readable']}")
PY
stop_srv s7

# ================================================================ 汇总
section "汇总"
if [ "$FAILURES" -eq 0 ]; then
  log "RECOVERY VERIFICATION: ALL SCENARIOS PASSED"
  echo "ALL RECOVERY SCENARIOS PASSED — 日志与证据在 $LOG_DIR/"
  exit 0
fi
log "RECOVERY VERIFICATION: $FAILURES 个失败"
echo "RECOVERY VERIFICATION FAILED ($FAILURES) — 见 $SUMMARY 与 $LOG_DIR/"
exit 1
