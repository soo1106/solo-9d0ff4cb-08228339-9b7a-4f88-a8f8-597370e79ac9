#!/usr/bin/env python3
"""增量登记 + 交班归并 实测脚本（仅依赖 Python 标准库）。

两种用法：

1) 对正在运行的服务（Docker Compose 或本地 uvicorn）跑完整实测套件：

     python3 scripts/verify_incremental.py suite \
         --base-url http://127.0.0.1:8000 \
         --data-dir data \
         --out .localrun/incr-suite.json

   覆盖：单片增量写入量 vs 旧整清单重写量（300 片序列）、归并期间并发提交的
   单点快照边界（snapshot_seq）、归并后清单↔包体逐字节核验、delta 清理、
   归并后全量读回。

2) 供 scripts/verify_recovery.sh 编排中断/恢复/旧清单/清零场景的小命令：
   lab-health / lab-submit / lab-verify / lab-merge / lab-status / lab-reset /
   lab-get-id / lab-inject-partial / lab-make-legacy。

退出码：suite 全部检查通过为 0，有失败为 1。
"""

from __future__ import annotations

import argparse
import hashlib
import http.client
import json
import os
import random
import re
import shutil
import sys
import threading
import time
import urllib.error
import urllib.request
import uuid
from pathlib import Path
from typing import Any

CHECKS: list[dict[str, Any]] = []
PRINT_LOCK = threading.Lock()

ORIGINAL_MANIFEST_FORMAT = "tile-packager-manifest"
ORIGINAL_TILE_KEYS = [
    "tile_id",
    "reservation_id",
    "offset",
    "length",
    "end",
    "sha256",
    "committed_at",
]
SEQ_NAME_RE = re.compile(r"delta-(\d{12})-.*\.delta\.json$")


# ---------------------------------------------------------------- 基础工具

def check(name: str, ok: bool, detail: str = "") -> bool:
    CHECKS.append({"name": name, "ok": bool(ok), "detail": detail})
    with PRINT_LOCK:
        print(f"[{'PASS' if ok else 'FAIL'}] {name}" + (f" — {detail}" if detail else ""))
    return bool(ok)


def section(title: str) -> None:
    with PRINT_LOCK:
        print("\n" + "=" * 80)
        print(title)
        print("=" * 80)


def deterministic_bytes(seed: str, size: int) -> bytes:
    rng = random.Random(f"tile-packager:{seed}")
    return rng.randbytes(size)


def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


class ApiClient:
    def __init__(self, base_url: str) -> None:
        self.base = base_url.rstrip("/")

    def call(
        self,
        method: str,
        path: str,
        json_body: Any = None,
        raw: bytes | None = None,
        headers: dict[str, str] | None = None,
        timeout: float = 180,
    ) -> tuple[int, dict[str, str], bytes]:
        url = self.base + path
        data: bytes | None = None
        hdrs = {"Accept": "application/json"}
        if raw is not None:
            data = raw
            hdrs["Content-Type"] = "application/octet-stream"
        elif json_body is not None:
            data = json.dumps(json_body, ensure_ascii=False).encode("utf-8")
            hdrs["Content-Type"] = "application/json"
        if headers:
            hdrs.update(headers)
        req = urllib.request.Request(url, data=data, headers=hdrs, method=method)
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                return resp.status, {k: v for k, v in resp.headers.items()}, resp.read()
        except urllib.error.HTTPError as exc:
            return exc.code, {k: v for k, v in (exc.headers or {}).items()}, exc.read()
        except (urllib.error.URLError, OSError, http.client.HTTPException) as exc:
            # 服务在处理请求时被 SIGKILL（恢复演练）会表现为 RemoteDisconnected。
            raise RuntimeError(f"无法连接 {url}: {type(exc).__name__}: {exc}") from exc

    def json(
        self, method: str, path: str, **kwargs: Any
    ) -> tuple[int, dict[str, Any], dict[str, str], bytes]:
        status, headers, body = self.call(method, path, **kwargs)
        try:
            obj = json.loads(body.decode("utf-8")) if body else None
        except (UnicodeDecodeError, json.JSONDecodeError):
            obj = {"_raw": body[:500].decode("utf-8", "replace")}
        return status, obj, headers, body


def wait_health(api: ApiClient, timeout: float = 40.0) -> dict[str, Any]:
    deadline = time.time() + timeout
    last = ""
    while time.time() < deadline:
        try:
            status, obj, _, _ = api.json("GET", "/healthz")
            if status == 200 and isinstance(obj, dict) and obj.get("status") == "ok":
                return obj
            last = f"status={status} body={str(obj)[:200]}"
        except RuntimeError as exc:
            last = str(exc)
        time.sleep(0.4)
    raise RuntimeError(f"服务在 {timeout}s 内未就绪: {last}")


def read_file_at(path: Path, offset: int, length: int) -> bytes:
    with open(path, "rb") as f:
        f.seek(offset)
        chunk = f.read(length)
    if len(chunk) != length:
        raise IOError(f"{path}@{offset} 读到 {len(chunk)}/{length} 字节")
    return chunk


def seq_from_delta_name(name: str) -> int | None:
    m = SEQ_NAME_RE.search(name)
    return int(m.group(1)) if m else None


def list_delta_seqs(delta_dir: Path) -> list[int]:
    if not delta_dir.exists():
        return []
    seqs = []
    for p in delta_dir.glob("delta-*.delta.json"):
        seq = seq_from_delta_name(p.name)
        if seq is not None:
            seqs.append(seq)
    return sorted(seqs)


def old_style_manifest_bytes(records: list[dict[str, Any]], package_size: int) -> int:
    """按第一轮（整份清单重写）的精确序列化口径计算某次提交会写多少元数据字节。"""
    payload = {
        "format": ORIGINAL_MANIFEST_FORMAT,
        "version": 1,
        "package_size": package_size,
        "updated_at": "2026-12-06T00:00:00.000Z",  # 与真实时间戳等长，体积不敏感
        "tiles": [{k: r[k] for k in ORIGINAL_TILE_KEYS} for r in records],
    }
    return len((json.dumps(payload, ensure_ascii=False, indent=2) + "\n").encode("utf-8"))


def submit_one(
    api: ApiClient,
    tile_id: str,
    payload: bytes,
    ttl: int = 300,
) -> dict[str, Any]:
    """申领 + 原始字节写入，返回提交响应 dict（含 seq/meta_bytes）。"""
    status, claim, _, _ = api.json(
        "POST", "/api/v1/claims",
        json_body={"tile_id": tile_id, "size": len(payload), "ttl_seconds": ttl},
    )
    if status != 201:
        raise RuntimeError(f"claim {tile_id} 失败 status={status} body={str(claim)[:200]}")
    rid = claim["reservation_id"]
    token = claim["write_token"]
    status, obj, _, body = api.json(
        "PUT", f"/api/v1/claims/{rid}/write", raw=payload,
        headers={"X-Write-Token": token},
    )
    if status != 200:
        raise RuntimeError(f"write {tile_id} 失败 status={status} body={body[:200]!r}")
    obj["_claim_offset"] = int(claim["offset"])
    return obj


# ---------------------------------------------------------------- suite

def run_suite(args: argparse.Namespace) -> int:
    data_dir = Path(args.data_dir)
    if not data_dir.is_absolute():
        data_dir = Path.cwd() / data_dir
    package_path = data_dir / args.package_name
    manifest_path = data_dir / f"{args.package_name}.manifest.json"
    delta_dir = data_dir / f"{args.package_name}.manifest.d"

    print(f"增量归并实测 suite  base={args.base_url}  data_dir={data_dir}")
    api = ApiClient(args.base_url)
    health = wait_health(api)
    package_size = int(health["package_size"])
    check("GET /healthz 就绪", health.get("status") == "ok",
          f"package_size={package_size} pending_deltas={health.get('pending_deltas')}")

    status, spec, _, _ = api.json("GET", "/openapi.json")
    paths = set(spec.get("paths", {})) if isinstance(spec, dict) else set()
    required = {
        "/api/v1/manifest/merge",
        "/api/v1/manifest/status",
        "/api/v1/handover/merge",
        "/api/v1/claims",
        "/api/v1/tiles/{tile_id}/data",
    }
    check("OpenAPI 暴露增量/归并端点与核心路径", status == 200 and required <= paths,
          f"missing={sorted(required - paths)}")
    status, _h, docs_body = api.call("GET", "/docs")
    check("/docs 仍为 Swagger UI（演示提交与归并）",
          status == 200 and b"swagger" in docs_body.lower(), f"status={status}")

    # 清零，保证序号/清单边界可严格核对。
    status, reset_obj, _, _ = api.json("POST", "/api/v1/admin/reset")
    clean = status == 200
    check("admin/reset 清零后开始实测", clean,
          f"status={status}（未启用 ENABLE_ADMIN_RESET 时边界核对降级为子集）")
    if clean:
        st = api.json("GET", "/api/v1/manifest/status")[1]
        check("清零后无清单、无增量",
              st.get("manifest_exists") is False and st.get("delta_file_count") == 0,
              f"manifest_exists={st.get('manifest_exists')} deltas={st.get('delta_file_count')}")

    run_id = uuid.uuid4().hex[:8]
    payloads: dict[str, bytes] = {}
    measured: list[dict[str, Any]] = []

    # ---- 阶段 1：单片写入量测量 -------------------------------------------
    section(f"阶段 1：{args.measure_n} 片等长切片逐片提交，实测单片元数据写入量")
    n = args.measure_n
    tile_size = args.measure_size
    checkpoints = {1, 25, 50, 100, 150, 200, 250, 300}
    table_rows: list[dict[str, Any]] = []
    old_cumulative = 0
    new_cumulative = 0
    delta_sizes: list[int] = []

    t_start = time.time()
    for i in range(1, n + 1):
        tile_id = f"mw-{run_id}-{i:05d}"
        seed = f"mw-{run_id}:{i:05d}"
        payload = deterministic_bytes(seed, tile_size)
        payloads[tile_id] = payload
        resp = submit_one(api, tile_id, payload)
        seq = int(resp["seq"])
        assert seq == i, f"清零后第 {i} 片序号应为 {i}，实际 {seq}"

        matches = list(delta_dir.glob(f"delta-{seq:012d}-*.delta.json")) if delta_dir.exists() else []
        fs_bytes = matches[0].stat().st_size if len(matches) == 1 else None
        resp_bytes = int(resp.get("meta_bytes") or 0)
        delta_sizes.append(fs_bytes or resp_bytes)
        new_cumulative += fs_bytes or resp_bytes

        rec_for_old = {
            "tile_id": resp["tile_id"],
            "reservation_id": resp["reservation_id"],
            "offset": resp["offset"],
            "length": resp["length"],
            "end": resp["end"],
            "sha256": resp["sha256"],
            "committed_at": resp["committed_at"],
        }
        measured.append({"tile_id": tile_id, "seq": seq, **rec_for_old})
        old_k = old_style_manifest_bytes(measured, package_size)
        old_cumulative += old_k
        if i in checkpoints or i == n:
            table_rows.append({
                "k": i,
                "old_full_manifest_rewrite_bytes": old_k,
                "new_delta_file_bytes": fs_bytes,
                "response_meta_bytes": resp_bytes,
                "ratio_old_over_new": round(old_k / (fs_bytes or resp_bytes), 2),
            })
    measure_wall = round(time.time() - t_start, 2)

    d_min, d_max = min(delta_sizes), max(delta_sizes)
    d_mean = round(sum(delta_sizes) / len(delta_sizes), 1)
    last_row = table_rows[-1]
    check(
        "单片增量登记体积恒定在几百字节量级（不随瓦片总数增长）",
        d_max < 1500 and (d_max - d_min) <= 24,
        f"n={n} delta_bytes min={d_min} mean={d_mean} max={d_max} spread={d_max - d_min}",
    )
    # 阈值随 N 放宽：N=20 时旧口径倍数约 11x；默认 N=300 时预期上百倍。
    ratio_floor = min(60.0, max(8.0, n / 3.0))
    check(
        f"第 {n} 片时旧整清单重写量显著大于单片增量（ratio>={ratio_floor:.0f}）",
        last_row["old_full_manifest_rewrite_bytes"] >= ratio_floor * last_row["new_delta_file_bytes"],
        f"old(k={n})={last_row['old_full_manifest_rewrite_bytes']} "
        f"new={last_row['new_delta_file_bytes']} ratio={last_row['ratio_old_over_new']}",
    )
    cum_floor = max(3.0, last_row["ratio_old_over_new"] / 3.0)
    check(
        "累计元数据写入量：新增量路径远小于旧逐片整写路径",
        new_cumulative < old_cumulative / cum_floor,
        f"new_cumulative={new_cumulative}B old_cumulative={old_cumulative}B "
        f"ratio={round(old_cumulative / max(1, new_cumulative), 1)}x (floor {cum_floor:.1f})",
    )
    check("提交响应 meta_bytes 与磁盘 delta 文件字节数一致",
          all(r["response_meta_bytes"] == r["new_delta_file_bytes"]
              for r in table_rows if r["new_delta_file_bytes"]),
          f"抽样检查点 {len(table_rows)} 个")

    print("\n  k    旧:整清单重写(B)   新:本片delta(B)   倍数")
    for row in table_rows:
        print(f"  {row['k']:>4}  {row['old_full_manifest_rewrite_bytes']:>18}  "
              f"{row['new_delta_file_bytes']:>16}  {row['ratio_old_over_new']:>8}x")
    print(f"  累计：新路径 {new_cumulative} B；旧口径逐片整写合计 {old_cumulative} B；"
          f"提交墙钟 {measure_wall}s")

    # ---- 阶段 2：归并期间并发提交 + 单点快照边界 ---------------------------
    section(f"阶段 2：归并与 {args.burst_n} 个并发提交同时进行，核对清单=同一提交时点")
    burst_n = args.burst_n
    burst_size = 2048
    burst_specs = []
    for i in range(burst_n):
        tile_id = f"mc-{run_id}-{i:04d}"
        payload = deterministic_bytes(f"mc-{run_id}:{i:04d}", burst_size)
        payloads[tile_id] = payload
        burst_specs.append((i, tile_id, payload))

    results: list[dict[str, Any] | None] = [None] * burst_n
    merge_box: dict[str, Any] = {}
    start_evt = threading.Event()
    client_wall: dict[str, tuple[float, float]] = {}

    def burst_worker(idx: int, tile_id: str, payload: bytes) -> None:
        start_evt.wait()
        t0 = time.time()
        try:
            resp = submit_one(api, tile_id, payload, ttl=300)
            results[idx] = {"tile_id": tile_id, "ok": True, "seq": int(resp["seq"]),
                            "status": 200, "wall": time.time() - t0}
        except Exception as exc:  # noqa: BLE001
            results[idx] = {"tile_id": tile_id, "ok": False, "error": str(exc),
                            "wall": time.time() - t0}
        client_wall[tile_id] = (t0, time.time())

    def merge_worker() -> None:
        start_evt.wait()
        t0 = time.time()
        try:
            status, obj, _h, _body = api.json(
                "POST", "/api/v1/manifest/merge", json_body={"cleanup": True}, timeout=180
            )
            merge_box["status"] = status
            merge_box["obj"] = obj
            merge_box["t0"] = t0
            merge_box["t1"] = time.time()
        except Exception as exc:  # noqa: BLE001
            merge_box["error"] = str(exc)
            merge_box["t0"] = t0
            merge_box["t1"] = time.time()

    threads = [threading.Thread(target=burst_worker, args=spec) for spec in burst_specs]
    merger = threading.Thread(target=merge_worker)
    for t in threads:
        t.start()
    merger.start()
    time.sleep(0.05)  # 让所有线程先阻塞在 event 上
    merge_t0_evt = time.time()
    start_evt.set()
    for t in threads:
        t.join(timeout=180)
    merger.join(timeout=180)
    merge_t1_evt = time.time()

    burst_ok = [r for r in results if r and r.get("ok")]
    burst_bad = [r for r in results if not r or not r.get("ok")]
    check(f"归并期间 {burst_n} 个并发提交全部成功", len(burst_ok) == burst_n,
          f"成功 {len(burst_ok)}/{burst_n}; 错误={burst_bad[:2]}")
    check("并发归并请求返回 200 与 snapshot_seq",
          merge_box.get("status") == 200 and isinstance(merge_box.get("obj"), dict)
          and "snapshot_seq" in merge_box.get("obj", {}),
          f"status={merge_box.get('status')} err={merge_box.get('error')} "
          f"body={str(merge_box.get('obj'))[:200]}")

    mobj = merge_box.get("obj") or {}
    snapshot_seq = int(mobj.get("snapshot_seq", -1))
    merge_wall = round(merge_box.get("t1", 0) - merge_box.get("t0", 0), 4)
    merge_interval = (merge_box.get("t0", merge_t0_evt), merge_box.get("t1", merge_t1_evt))

    all_submitted = [{"tile_id": m["tile_id"], "seq": m["seq"]} for m in measured]
    all_submitted += [{"tile_id": r["tile_id"], "seq": r["seq"]} for r in burst_ok]
    seq_of = {t["tile_id"]: t["seq"] for t in all_submitted}
    max_seq = max(seq_of.values()) if seq_of else 0

    # 客户端时间轴上与归并区间重叠的提交数（请求确实在归并进行中发出/等待）。
    overlap = 0
    for tile_id, (t0, t1) in client_wall.items():
        if t0 < merge_interval[1] and t1 > merge_interval[0]:
            overlap += 1
    included_burst = [r["tile_id"] for r in burst_ok if r["seq"] <= snapshot_seq]
    post_burst = [r["tile_id"] for r in burst_ok if r["seq"] > snapshot_seq]
    print(f"\n  归并墙钟 {merge_wall}s，snapshot_seq={snapshot_seq}；"
          f"并发提交客户端区间与归并重叠 {overlap}/{burst_n}；"
          f"落入时点之前 {len(included_burst)} 片，晚于时点 {len(post_burst)} 片")

    # 直接读盘上的交接清单，核对它严格对应 snapshot_seq 这一个时点。
    manifest = None
    manifest_read_ok = False
    try:
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        manifest_read_ok = True
    except (OSError, json.JSONDecodeError) as exc:
        check("归并后清单文件可读且为合法 JSON", False, str(exc))
    if manifest_read_ok:
        check("交接清单仍是原格式（format/version=1/package_size）",
              manifest.get("format") == ORIGINAL_MANIFEST_FORMAT
              and manifest.get("version") == MANIFEST_VERSION_OK
              and int(manifest.get("package_size", -1)) == package_size,
              f"format={manifest.get('format')} version={manifest.get('version')}")
        check("清单 base_seq == 归并响应 snapshot_seq（同一提交时点水位）",
              int(manifest.get("base_seq", -1)) == snapshot_seq == int(mobj.get("base_seq", -2)),
              f"manifest.base_seq={manifest.get('base_seq')} resp.snapshot={snapshot_seq}")

        manifest_ids = {str(t["tile_id"]) for t in manifest.get("tiles", [])}
        expected_ids = {tid for tid, seq in seq_of.items() if seq <= snapshot_seq}
        if clean:
            check("清单瓦片集合 == 所有 seq<=snapshot 的已提交片（不多不少，同一时点）",
                  manifest_ids == expected_ids,
                  f"清单 {len(manifest_ids)} 片 / 期望 {len(expected_ids)} 片；"
                  f"清单多出={sorted(manifest_ids - expected_ids)[:3]}；"
                  f"缺失={sorted(expected_ids - manifest_ids)[:3]}")
        else:
            check("清单包含全部 seq<=snapshot 的本脚本提交片（降级模式）",
                  expected_ids <= manifest_ids,
                  f"expected {len(expected_ids)} subset of manifest {len(manifest_ids)}")

        # 清单内每片：直接按 offset 读包文件，与写入字节逐字节核对。
        disk_bad = []
        for item in manifest.get("tiles", []):
            tid = str(item["tile_id"])
            if tid not in payloads:
                continue  # 降级模式下可能有服务端既有瓦片
            try:
                on_disk = read_file_at(package_path, int(item["offset"]), int(item["length"]))
            except OSError as exc:
                disk_bad.append(f"{tid}: {exc}")
                continue
            if on_disk != payloads[tid]:
                disk_bad.append(f"{tid}: 字节不一致")
        check(f"交接清单内 {min(len(manifest_ids), len(payloads))} 片与包体偏移内容逐字节一致",
              not disk_bad, f"问题={disk_bad[:3]}")

    # delta 清理边界：磁盘上只剩 seq > snapshot 的增量。
    disk_seqs = list_delta_seqs(delta_dir)
    expected_disk_seqs = sorted(seq for seq in seq_of.values() if seq > snapshot_seq)
    check("已纳入清单的 delta 已清理，仅保留晚于时点的增量",
          disk_seqs == expected_disk_seqs,
          f"disk={disk_seqs[:10]} expected={expected_disk_seqs[:10]}")
    st_status, status_obj, _, _ = api.json("GET", "/api/v1/manifest/status")
    if st_status == 200:
        check("GET /manifest/status 的 delta_seqs/base_seq 与磁盘和归并结果一致",
              status_obj.get("delta_seqs") == disk_seqs
              and int(status_obj.get("manifest_base_seq", -1)) == snapshot_seq,
              f"status.delta_seqs={status_obj.get('delta_seqs')} "
              f"base={status_obj.get('manifest_base_seq')}")
    # 归并响应是快照时点的结果：cleanup=True 时“纳入数 == 已删除数”；
    # 归并临界区之后才拿到序号的提交不计入该响应，其边界由上面的磁盘核对兜底。
    check("归并响应计数自洽（incorporated == removed）",
          int(mobj.get("removed_delta_files", -1)) == int(mobj.get("incorporated_delta_count", -2))
          and int(mobj.get("snapshot_seq", -1)) == snapshot_seq,
          f"incorporated={mobj.get('incorporated_delta_count')} "
          f"removed={mobj.get('removed_delta_files')} remaining={mobj.get('remaining_delta_count')}")

    # 晚于时点的新片仍可经 API 按编号读回（增量未丢）。
    post_readback_ok = 0
    for tid in post_burst:
        st, _o, body = api.call("GET", f"/api/v1/tiles/{tid}/data")
        if st == 200 and body == payloads[tid]:
            post_readback_ok += 1
    check(f"晚于归并时点的 {len(post_burst)} 片仍可按编号读回且字节一致",
          post_readback_ok == len(post_burst), f"{post_readback_ok}/{len(post_burst)}")

    # ---- 阶段 3：再次归并吸收剩余增量，得到全覆盖交接清单 -------------------
    section("阶段 3：再次归并吸收归并期间的新提交，产出完整交接清单并全量核验")
    status, m2, _, _ = api.json("POST", "/api/v1/manifest/merge", json_body={"cleanup": True})
    check("第二次归并 200", status == 200, f"status={status} body={str(m2)[:200]}")
    s2 = int(m2.get("snapshot_seq", -1)) if isinstance(m2, dict) else -1
    check("第二次归并水位覆盖全部提交序号", s2 == max_seq, f"snapshot={s2} max_seq={max_seq}")
    check("第二次归并后 delta 目录清空", list_delta_seqs(delta_dir) == [],
          f"剩余={list_delta_seqs(delta_dir)}")

    manifest2 = json.loads(manifest_path.read_text(encoding="utf-8"))
    final_ids = {str(t["tile_id"]) for t in manifest2.get("tiles", [])}
    if clean:
        check("最终原格式清单包含全部 {0} 片".format(len(all_submitted)),
              final_ids == set(seq_of), f"清单 {len(final_ids)} / 提交 {len(seq_of)}")

    # 全量 API 读回 + 全量包体偏移核验。
    api_ok = 0
    api_bad: list[str] = []
    for tid, payload in payloads.items():
        st, _o, body = api.call("GET", f"/api/v1/tiles/{tid}/data")
        if st == 200 and body == payload:
            api_ok += 1
        else:
            api_bad.append(f"{tid}(status={st})")
    check(f"全部 {len(payloads)} 片经 API 按编号读回字节一致", api_ok == len(payloads),
          f"{api_ok}/{len(payloads)}; 问题={api_bad[:3]}")

    disk_ok = 0
    disk_bad2: list[str] = []
    for item in manifest2.get("tiles", []):
        tid = str(item["tile_id"])
        if tid not in payloads:
            continue
        try:
            if read_file_at(package_path, int(item["offset"]), int(item["length"])) == payloads[tid]:
                disk_ok += 1
            else:
                disk_bad2.append(tid)
        except OSError as exc:
            disk_bad2.append(f"{tid}:{exc}")
    check(f"最终清单全部瓦片直接读包文件偏移核验一致（{disk_ok} 片）",
          not disk_bad2, f"问题={disk_bad2[:3]}")

    # 交接物复制（可选）：清单与包体同目录交接。
    handover_dir = getattr(args, "handover_dir", None)
    if handover_dir:
        hd = Path(handover_dir)
        if not hd.is_absolute():
            hd = Path.cwd() / hd
        hd.mkdir(parents=True, exist_ok=True)
        shutil.copy2(package_path, hd / args.package_name)
        shutil.copy2(manifest_path, hd / f"{args.package_name}.manifest.json")
        check(f"交接物已复制到 {hd}（package.bin + 原格式清单，无 delta 依赖）",
              (hd / args.package_name).exists() and (hd / f"{args.package_name}.manifest.json").exists())

    metrics = {
        "run_id": run_id,
        "package_size": package_size,
        "measure_n": n,
        "measure_size": tile_size,
        "measurement": {
            "delta_bytes_min": d_min,
            "delta_bytes_mean": d_mean,
            "delta_bytes_max": d_max,
            "delta_bytes_spread": d_max - d_min,
            "new_cumulative_bytes": new_cumulative,
            "old_cumulative_rewrite_bytes": old_cumulative,
            "cumulative_ratio_old_over_new": round(old_cumulative / max(1, new_cumulative), 2),
            "checkpoints": table_rows,
            "submit_wall_seconds": measure_wall,
        },
        "concurrent_merge": {
            "burst_n": burst_n,
            "merge_wall_seconds": merge_wall,
            "snapshot_seq": snapshot_seq,
            "max_seq": max_seq,
            "overlapping_client_requests": overlap,
            "burst_included_before_snapshot": len(included_burst),
            "burst_after_snapshot": len(post_burst),
            "post_snapshot_tiles_readable": post_readback_ok,
            "second_snapshot_seq": s2,
        },
        "data_dir": str(data_dir),
    }

    failed = [c for c in CHECKS if not c["ok"]]
    print("\n" + "=" * 80)
    print(f"suite 结果：{len(CHECKS) - len(failed)}/{len(CHECKS)} 项通过")
    print("=" * 80)
    result = {"ok": not failed, "passed": len(CHECKS) - len(failed),
              "failed": len(failed), "total_checks": len(CHECKS),
              "metrics": metrics, "checks": CHECKS}
    if args.out:
        out = Path(args.out)
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
        print(f"JSON 结果已写入 {out}")
    if failed:
        for c in failed:
            print(f"  FAIL - {c['name']} :: {c['detail']}")
        return 1
    print("INCREMENTAL SUITE PASSED")
    return 0


MANIFEST_VERSION_OK = 1  # 与 app.allocator.MANIFEST_VERSION 保持一致（脚本保持纯标准库）


# ---------------------------------------------------------------- lab 子命令

def cmd_lab_health(args: argparse.Namespace) -> int:
    api = ApiClient(args.base_url)
    try:
        h = wait_health(api, timeout=args.timeout)
    except RuntimeError as exc:
        print(json.dumps({"ready": False, "error": str(exc)}, ensure_ascii=False))
        return 1
    print(json.dumps({"ready": True, "health": h}, ensure_ascii=False))
    return 0


def _state_tile(tile_id: str, seed: str, payload: bytes, resp: dict[str, Any]) -> dict[str, Any]:
    return {
        "tile_id": tile_id,
        "seed": seed,
        "size": len(payload),
        "offset": int(resp.get("offset", resp.get("_claim_offset", -1))),
        "length": int(resp["length"]),
        "sha256": resp.get("sha256", sha256_hex(payload)),
        "seq": resp.get("seq"),
    }


def cmd_lab_submit(args: argparse.Namespace) -> int:
    api = ApiClient(args.base_url)
    wait_health(api, timeout=args.timeout)
    tiles = []
    for i in range(args.n):
        tile_id = f"{args.prefix}-{i:04d}"
        seed = f"{args.prefix}:{i:04d}"
        payload = deterministic_bytes(seed, args.size)
        try:
            resp = submit_one(api, tile_id, payload, ttl=args.ttl)
        except Exception as exc:  # noqa: BLE001
            print(json.dumps({"submitted": len(tiles), "error": str(exc)}, ensure_ascii=False))
            return 1
        tiles.append(_state_tile(tile_id, seed, payload, resp))
    state = {"prefix": args.prefix, "package_size": args.package_size, "tiles": tiles}
    state_path = Path(args.state)
    state_path.parent.mkdir(parents=True, exist_ok=True)
    state_path.write_text(json.dumps(state, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({"submitted": args.n, "state": str(state_path),
                      "seqs": [t["seq"] for t in tiles]}, ensure_ascii=False))
    return 0


def cmd_lab_verify(args: argparse.Namespace) -> int:
    api = ApiClient(args.base_url)
    state = json.loads(Path(args.state).read_text(encoding="utf-8"))
    data_dir = Path(args.data_dir) if args.data_dir else None
    pkg = data_dir / args.package_name if data_dir else None
    ok_count = 0
    bad: list[str] = []
    missing_ok = 0
    for t in state["tiles"]:
        tid = t["tile_id"]
        payload = deterministic_bytes(t["seed"], int(t["size"]))
        if args.expect_missing:
            st, _o, _b = api.json("GET", f"/api/v1/tiles/{tid}")
            if st == 404:
                missing_ok += 1
            else:
                bad.append(f"{tid}: expected 404 got {st}")
            continue
        st, _h, body = api.call("GET", f"/api/v1/tiles/{tid}/data")
        if st != 200 or body != payload:
            bad.append(f"{tid}: api status={st} len={len(body)}")
            continue
        if pkg is not None and pkg.exists():
            try:
                disk = read_file_at(pkg, int(t["offset"]), int(t["length"]))
                if disk != payload:
                    bad.append(f"{tid}: disk bytes mismatch")
                    continue
            except OSError as exc:
                bad.append(f"{tid}: disk read {exc}")
                continue
        ok_count += 1
    total = len(state["tiles"])
    result = {"checked": total, "ok": ok_count, "missing_confirmed": missing_ok,
              "failed": len(bad), "bad": bad[:10]}
    print(json.dumps(result, ensure_ascii=False))
    return 0 if not bad else 1


def cmd_lab_merge(args: argparse.Namespace) -> int:
    api = ApiClient(args.base_url)
    body = {"cleanup": not args.no_cleanup}
    try:
        status, obj, _h, raw = api.json("POST", "/api/v1/manifest/merge", json_body=body, timeout=180)
    except RuntimeError as exc:
        print(json.dumps({"http_status": None, "connection_error": str(exc)}, ensure_ascii=False))
        return 2
    print(json.dumps({"http_status": status, "body": obj}, ensure_ascii=False))
    return 0 if status == 200 else 1


def cmd_lab_status(args: argparse.Namespace) -> int:
    api = ApiClient(args.base_url)
    status, obj, _, _ = api.json("GET", "/api/v1/manifest/status")
    print(json.dumps({"http_status": status, "status": obj}, ensure_ascii=False, indent=2))
    return 0 if status == 200 else 1


def cmd_lab_reset(args: argparse.Namespace) -> int:
    api = ApiClient(args.base_url)
    status, obj, _, _ = api.json("POST", "/api/v1/admin/reset", timeout=60)
    summary = {k: obj.get(k) for k in ("committed_tiles", "active_reservations", "free_bytes")} if isinstance(obj, dict) else obj
    print(json.dumps({"http_status": status, "reset": summary}, ensure_ascii=False))
    return 0 if status == 200 else 1


def cmd_lab_get_id(args: argparse.Namespace) -> int:
    api = ApiClient(args.base_url)
    status, obj, _, _ = api.json("GET", f"/api/v1/tiles/{args.tile}")
    print(json.dumps({"tile": args.tile, "http_status": status,
                      "error": (obj or {}).get("error") if isinstance(obj, dict) else None},
                     ensure_ascii=False))
    return 0


def cmd_lab_inject_partial(args: argparse.Namespace) -> int:
    data_dir = Path(args.data_dir)
    delta_dir = data_dir / f"{args.package_name}.manifest.d"
    delta_dir.mkdir(parents=True, exist_ok=True)
    # 截断的“最终”delta（JSON 不完整 + 校验和占位），模拟没写完整的登记。
    broken = delta_dir / "delta-000000000999-partialbroken000.delta.json"
    envelope = {
        "format": "tile-packager-delta",
        "version": 1,
        "seq": 999,
        "delta_id": "dl_broken",
        "created_at": "2026-12-06T00:00:00.000Z",
        "record": {
            "tile_id": "partial-broken",
            "reservation_id": "rsv_broken",
            "offset": 0,
            "length": 64,
            "end": 64,
            "sha256": "0" * 64,
            "committed_at": "2026-12-06T00:00:00.000Z",
            "seq": 999,
        },
        "record_sha256": "deadbeef",
    }
    broken.write_text(json.dumps(envelope, ensure_ascii=False)[:40], encoding="utf-8")
    # 崩溃残留临时文件。
    tmp = delta_dir / "delta-000000000998-tmpdelta.delta.json.tmp.12345.deadbeef"
    tmp.write_bytes(b"partial-bytes")
    print(json.dumps({"injected": [str(broken), str(tmp)], "delta_dir": str(delta_dir)},
                     ensure_ascii=False))
    return 0


def cmd_lab_make_legacy(args: argparse.Namespace) -> int:
    d = Path(args.dir)
    d.mkdir(parents=True, exist_ok=True)
    pkg = d / args.package_name
    size = args.size
    alpha = deterministic_bytes("legacy:alpha", 4096)
    beta = deterministic_bytes("legacy:beta", 2048)
    with open(pkg, "wb") as f:
        f.truncate(size)
        f.seek(0)
        f.write(alpha)
        f.seek(8192)
        f.write(beta)
    tiles = [
        {"tile_id": "legacy-alpha", "seed": "legacy:alpha", "size": len(alpha),
         "offset": 0, "length": len(alpha), "sha256": sha256_hex(alpha)},
        {"tile_id": "legacy-beta", "seed": "legacy:beta", "size": len(beta),
         "offset": 8192, "length": len(beta), "sha256": sha256_hex(beta)},
    ]
    manifest = {
        "format": ORIGINAL_MANIFEST_FORMAT,
        "version": 1,
        "package_size": size,
        "updated_at": "2026-12-06T00:00:00.000Z",
        "tiles": [
            {
                "tile_id": t["tile_id"],
                "reservation_id": "legacy-import",
                "offset": t["offset"],
                "length": t["length"],
                "end": t["offset"] + t["length"],
                "sha256": t["sha256"],
                "committed_at": "2026-12-06T00:00:00.000Z",
            }
            for t in tiles
        ],
    }
    (d / f"{args.package_name}.manifest.json").write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
    state_path = Path(args.state) if args.state else d / "legacy-state.json"
    state_path.parent.mkdir(parents=True, exist_ok=True)
    state_path.write_text(
        json.dumps({"prefix": "legacy", "package_size": size, "tiles": tiles},
                   ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    print(json.dumps({"dir": str(d), "state": str(state_path), "tiles": [t["tile_id"] for t in tiles]},
                     ensure_ascii=False))
    return 0


# ---------------------------------------------------------------- 入口

def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="增量登记/交班归并实测（纯标准库）")
    sub = p.add_subparsers(dest="command")

    ps = sub.add_parser("suite", help="完整实测套件：写入量 + 归并并发 + 快照边界 + 恢复核验")
    ps.add_argument("--base-url", default=os.getenv("BASE_URL", "http://127.0.0.1:8000"))
    ps.add_argument("--data-dir", default=os.getenv("DATA_DIR", "data"))
    ps.add_argument("--package-name", default="package.bin")
    ps.add_argument("--out", default="")
    ps.add_argument("--measure-n", type=int, default=300)
    ps.add_argument("--measure-size", type=int, default=4096)
    ps.add_argument("--burst-n", type=int, default=24)
    ps.add_argument("--handover-dir", default="")
    ps.set_defaults(func=run_suite)

    ph = sub.add_parser("lab-health")
    ph.add_argument("--base-url", default="http://127.0.0.1:8000")
    ph.add_argument("--timeout", type=float, default=40.0)
    ph.set_defaults(func=cmd_lab_health)

    pj = sub.add_parser("lab-submit")
    pj.add_argument("--base-url", default="http://127.0.0.1:8000")
    pj.add_argument("--n", type=int, required=True)
    pj.add_argument("--size", type=int, required=True)
    pj.add_argument("--prefix", required=True)
    pj.add_argument("--state", required=True)
    pj.add_argument("--ttl", type=int, default=300)
    pj.add_argument("--timeout", type=float, default=40.0)
    pj.add_argument("--package-size", type=int, default=0)
    pj.set_defaults(func=cmd_lab_submit)

    pv = sub.add_parser("lab-verify")
    pv.add_argument("--base-url", default="http://127.0.0.1:8000")
    pv.add_argument("--state", required=True)
    pv.add_argument("--data-dir", default="")
    pv.add_argument("--package-name", default="package.bin")
    pv.add_argument("--expect-missing", action="store_true")
    pv.set_defaults(func=cmd_lab_verify)

    pm = sub.add_parser("lab-merge")
    pm.add_argument("--base-url", default="http://127.0.0.1:8000")
    pm.add_argument("--no-cleanup", action="store_true")
    pm.set_defaults(func=cmd_lab_merge)

    pst = sub.add_parser("lab-status")
    pst.add_argument("--base-url", default="http://127.0.0.1:8000")
    pst.set_defaults(func=cmd_lab_status)

    pr = sub.add_parser("lab-reset")
    pr.add_argument("--base-url", default="http://127.0.0.1:8000")
    pr.set_defaults(func=cmd_lab_reset)

    pi = sub.add_parser("lab-get-id")
    pi.add_argument("--base-url", default="http://127.0.0.1:8000")
    pi.add_argument("--tile", required=True)
    pi.set_defaults(func=cmd_lab_get_id)

    pp = sub.add_parser("lab-inject-partial")
    pp.add_argument("--data-dir", required=True)
    pp.add_argument("--package-name", default="package.bin")
    pp.set_defaults(func=cmd_lab_inject_partial)

    pl = sub.add_parser("lab-make-legacy")
    pl.add_argument("--dir", required=True)
    pl.add_argument("--size", type=int, default=1 << 20)
    pl.add_argument("--package-name", default="package.bin")
    pl.add_argument("--state", default="")
    pl.set_defaults(func=cmd_lab_make_legacy)

    return p


def main() -> int:
    parser = build_parser()
    argv = sys.argv[1:]
    if not argv:
        argv = ["suite"]
    args = parser.parse_args(argv)
    if not hasattr(args, "func"):
        args = parser.parse_args(["suite"] + argv)
    return int(args.func(args))


if __name__ == "__main__":
    sys.exit(main())
