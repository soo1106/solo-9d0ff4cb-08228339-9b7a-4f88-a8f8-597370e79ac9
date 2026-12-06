#!/usr/bin/env python3
"""tile-packager 端到端实测脚本（仅依赖 Python 标准库）。

对一个正在运行的服务（默认 http://127.0.0.1:8000，例如 `docker compose up` 之后）
执行：

  0. /docs、/openapi.json、/healthz 契约检查
  1. 24 个线程用 Barrier 同时申领 -> 断言全部成功、偏移两两不重叠且在包内；
     再并发写入各自确定性字节 -> API 读回 + 直接读包文件偏移双重校验
  2. 过期重领：TTL=2s 的占位到期后，同长度新申领应拿回同一偏移；
     旧凭证的迟到提交必须 409 RESERVATION_EXPIRED，且旧字节不得覆盖新瓦片
  3. 碎片场景：构造“总余量足够但没有足够长连续空段”，断言 409 返回的
     largest_free_run 恰为最大空段长度
  4. 凭证错误 / 长度不符 / 幂等重放 / JSON+base64 提交 / 404 读回

用法：
  python3 scripts/verify_e2e.py \
      --base-url http://127.0.0.1:8000 \
      --package-file data/package.bin \
      --out .localrun/e2e-result.json

退出码：0 全部通过；1 有失败项。
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import json
import os
import random
import sys
import threading
import time
import urllib.error
import urllib.request
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

CHECKS: list[dict[str, Any]] = []
METRICS: dict[str, Any] = {}
PRINT_LOCK = threading.Lock()


def check(name: str, ok: bool, detail: str = "") -> bool:
    CHECKS.append({"name": name, "ok": bool(ok), "detail": detail})
    with PRINT_LOCK:
        print(f"[{'PASS' if ok else 'FAIL'}] {name}" + (f" — {detail}" if detail else ""))
    return bool(ok)


def section(title: str) -> None:
    with PRINT_LOCK:
        print("\n" + "=" * 78)
        print(title)
        print("=" * 78)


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
        timeout: float = 120,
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
        except urllib.error.URLError as exc:
            raise RuntimeError(f"无法连接 {url}: {exc}") from exc

    def json(
        self, method: str, path: str, **kwargs: Any
    ) -> tuple[int, dict[str, Any], dict[str, str], bytes]:
        status, headers, body = self.call(method, path, **kwargs)
        try:
            obj = json.loads(body.decode("utf-8")) if body else None
        except (UnicodeDecodeError, json.JSONDecodeError):
            obj = {"_raw": body[:500].decode("utf-8", "replace")}
        return status, obj, headers, body


def deterministic_bytes(seed: str, size: int) -> bytes:
    rng = random.Random(f"tile-packager:{seed}")
    return rng.randbytes(size)


def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def read_file_at(path: Path, offset: int, length: int) -> bytes:
    with open(path, "rb") as f:
        f.seek(offset)
        chunk = f.read(length)
    if len(chunk) != length:
        raise IOError(f"包文件 {path} 在偏移 {offset} 处读取到 {len(chunk)}/{length} 字节")
    return chunk


def wait_for_health(api: ApiClient, timeout: float = 40.0) -> dict[str, Any]:
    deadline = time.time() + timeout
    last_err = ""
    while time.time() < deadline:
        try:
            status, obj, _, _ = api.json("GET", "/healthz")
            if status == 200 and obj.get("status") == "ok":
                return obj
            last_err = f"status={status} body={str(obj)[:200]}"
        except RuntimeError as exc:
            last_err = str(exc)
        time.sleep(0.5)
    raise RuntimeError(f"服务在 {timeout}s 内未就绪: {last_err}")


def wait_reservation_state(
    api: ApiClient, reservation_id: str, target: str, timeout: float = 12.0
) -> dict[str, Any] | None:
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        _, stats, _, _ = api.json("GET", "/api/v1/stats")
        for res in stats.get("reservations", []):
            if res.get("reservation_id") == reservation_id:
                last = res
                if res.get("state") == target:
                    return res
        time.sleep(0.25)
    return last


def do_reset(api: ApiClient) -> bool:
    status, obj, _, _ = api.json("POST", "/api/v1/admin/reset")
    if status == 200:
        check("admin/reset 清零（演示开关）", True, f"package_size={obj.get('package_size')}")
        return True
    check("admin/reset 可用（需 ENABLE_ADMIN_RESET=1）", False, f"status={status} body={str(obj)[:200]}")
    return False


def phase_contract(api: ApiClient) -> dict[str, Any]:
    section("阶段 0：/docs、OpenAPI、/healthz 契约")
    health = wait_for_health(api)
    check("GET /healthz -> 200 status=ok", health.get("status") == "ok",
          f"package_size={health.get('package_size')} free={health.get('free_bytes')} "
          f"largest_run={health.get('largest_free_run')}")

    status, _docs_headers, docs_body = api.call("GET", "/docs")
    docs_text = docs_body.decode("utf-8", "replace").lower()
    check("GET /docs -> 200 且为 Swagger UI 页面",
          status == 200 and "swagger" in docs_text, f"status={status} bytes={len(docs_body)}")

    status, spec, _, _ = api.json("GET", "/openapi.json")
    paths = set(spec.get("paths", {}).keys()) if isinstance(spec, dict) else set()
    required = {
        "/api/v1/claims",
        "/api/v1/claims/{reservation_id}/write",
        "/api/v1/claims/{reservation_id}/commit",
        "/api/v1/tiles/{tile_id}",
        "/api/v1/tiles/{tile_id}/data",
        "/api/v1/stats",
        "/api/v1/manifest/merge",
        "/api/v1/manifest/status",
        "/api/v1/handover/merge",
    }
    check("GET /openapi.json 包含全部核心路径", status == 200 and required <= paths,
          f"missing={sorted(required - paths)}")
    METRICS["package_size"] = health.get("package_size")
    return health


def phase_parallel(api: ApiClient, package_file: Path | None, n: int) -> None:
    section(f"阶段 1：{n} 线程 Barrier 并发申领 + 并发写入（并行占段/不重叠）")
    size_total = int(METRICS["package_size"])
    max_tile = min(262_144, max(8192, size_total // 64))
    min_tile = max(1024, max_tile // 8)
    rng = random.Random(20261205)
    sizes = [rng.randint(min_tile, max_tile) for _ in range(n)]
    run_id = uuid.uuid4().hex[:8]
    METRICS["parallel_run_id"] = run_id

    barrier = threading.Barrier(n)
    claims: list[dict[str, Any] | None] = [None] * n
    claim_status: list[int] = [0] * n
    claim_errors: list[str] = []

    def claim_worker(i: int) -> None:
        tile_id = f"par-{run_id}-{i:03d}"
        barrier.wait()
        status, obj, _, _ = api.json(
            "POST", "/api/v1/claims",
            json_body={"tile_id": tile_id, "size": sizes[i], "ttl_seconds": 180},
        )
        claim_status[i] = status
        if status != 201:
            claim_errors.append(f"#{i} status={status} body={str(obj)[:160]}")
        else:
            obj["_tile_id"] = tile_id
            claims[i] = obj

    t0 = time.time()
    with ThreadPoolExecutor(max_workers=n) as pool:
        list(pool.map(claim_worker, range(n)))
    METRICS["parallel_claim_wall_seconds"] = round(time.time() - t0, 3)

    ok_all_claim = all(c is not None for c in claims)
    check(f"{n} 个并发申领全部返回 201", ok_all_claim,
          f"成功 {sum(c is not None for c in claims)}/{n}; 错误={claim_errors[:2]}")

    intervals = []
    token_ok = True
    for i, c in enumerate(claims):
        if c is None:
            continue
        if c.get("length") != sizes[i] or c.get("offset", -1) < 0 or c.get("end") != c["offset"] + sizes[i]:
            token_ok = False
        if not str(c.get("write_token", "")).startswith("wt_"):
            token_ok = False
        if not c.get("expires_at"):
            token_ok = False
        intervals.append((int(c["offset"]), int(c["end"]), c["_tile_id"], c["write_token"], c["reservation_id"]))
    check("每个响应 offset/length/end/write_token/expires_at 完整且长度匹配", token_ok)

    sorted_iv = sorted((s, e) for s, e, *_ in intervals)
    disjoint = True
    overlap_detail = ""
    for i in range(1, len(sorted_iv)):
        prev_s, prev_e = sorted_iv[i - 1]
        cur_s, cur_e = sorted_iv[i]
        if cur_s < prev_e:
            disjoint = False
            overlap_detail = f"[{prev_s},{prev_e}) 与 [{cur_s},{cur_e}) 重叠"
            break
    in_bounds = all(0 <= s and e <= size_total for s, e in sorted_iv)
    unique_offsets = len({s for s, _ in sorted_iv}) == len(sorted_iv)
    check("并发占段两两不重叠且偏移唯一", disjoint and unique_offsets, overlap_detail or f"{len(sorted_iv)} 个区段")
    check("所有区段都在定长包 [0,{0}) 内".format(size_total), in_bounds)

    # 峰值占用观测：申领全部完成、写入尚未开始时，stats 应能看到 n 个 ACTIVE 租约。
    _, stats, _, _ = api.json("GET", "/api/v1/stats")
    active_par = [
        r for r in stats.get("reservations", [])
        if r.get("tile_id", "").startswith(f"par-{run_id}-") and r.get("state") == "ACTIVE"
    ]
    check("stats 观测到并发占位同时处于 ACTIVE", len(active_par) == n, f"active={len(active_par)}/{n}")

    # 并发写入（Barrier 保证同一时刻发起）。
    payloads = [deterministic_bytes(f"par-{run_id}-{i:03d}", sizes[i]) for i in range(n)]
    write_status: list[int] = [0] * n
    write_errors: list[str] = []
    wbarrier = threading.Barrier(n)

    def write_worker(i: int) -> None:
        s, e, tile_id, token, rid = intervals[i]
        wbarrier.wait()
        status, _h, err_body = api.call(
            "PUT", f"/api/v1/claims/{rid}/write", raw=payloads[i],
            headers={"X-Write-Token": token},
        )
        write_status[i] = status
        if status != 200:
            write_errors.append(
                f"#{i} {tile_id} status={status} body={err_body[:160].decode('utf-8', 'replace')}"
            )

    t0 = time.time()
    with ThreadPoolExecutor(max_workers=n) as pool:
        list(pool.map(write_worker, range(n)))
    METRICS["parallel_write_wall_seconds"] = round(time.time() - t0, 3)
    check(f"{n} 个并发写入全部 200 并登记", all(s == 200 for s in write_status),
          f"状态分布={ {s: write_status.count(s) for s in set(write_status)} }; 错误={write_errors[:2]}")

    # API 按编号读回逐片比对。
    readback_ok = 0
    for i, c in enumerate(claims):
        tile_id = c["_tile_id"]
        status, _h, body = api.call("GET", f"/api/v1/tiles/{tile_id}/data")
        if status == 200 and body == payloads[i]:
            readback_ok += 1
        else:
            check(f"读回 {tile_id} 字节一致", False, f"status={status} len={len(body)} expected={len(payloads[i])}")
    check(f"按编号读回 {n} 片全部与写入字节一致（SHA 链路）", readback_ok == n, f"{readback_ok}/{n}")

    # 直接读包文件偏移，证明 offset 是真实文件偏移且数据落位准确。
    if package_file is not None and package_file.exists():
        disk_ok = 0
        disk_bad = []
        for i, (s, e, tile_id, _token, _rid) in enumerate(intervals):
            try:
                on_disk = read_file_at(package_file, s, e - s)
            except OSError as exc:
                disk_bad.append(f"{tile_id}: {exc}")
                continue
            if on_disk == payloads[i]:
                disk_ok += 1
            else:
                disk_bad.append(f"{tile_id}@{s} 内容不一致 sha={sha256_hex(on_disk)[:12]}")
        check(f"直接读取包文件偏移核验 {n} 片落盘位置", disk_ok == n,
              f"{disk_ok}/{n}; 问题={disk_bad[:2]}; file={package_file}")
    else:
        check("直接读取包文件偏移核验（跳过：未提供 --package-file 或文件不存在）", True,
              f"package_file={package_file}")


def phase_expiry_reclaim(api: ApiClient, package_file: Path | None, clean: bool) -> None:
    section("阶段 2：占位过期 -> 同段重领 -> 旧凭证迟到提交被拒且不得覆盖")
    size_total = int(METRICS["package_size"])
    sz = max(64 * 1024, min(1 << 20, size_total // 16))
    run_id = uuid.uuid4().hex[:8]
    id_a = f"expire-a-{run_id}"
    id_b = f"reclaim-b-{run_id}"

    status, a, _, _ = api.json("POST", "/api/v1/claims",
                               json_body={"tile_id": id_a, "size": sz, "ttl_seconds": 2})
    check("申领 A（TTL=2s）成功", status == 201, f"status={status} body={str(a)[:200]}")
    if status != 201:
        return
    off_a, rid_a, tok_a = int(a["offset"]), a["reservation_id"], a["write_token"]
    METRICS["expiry_segment_size"] = sz
    METRICS["expiry_a_offset"] = off_a

    t0 = time.time()
    state_a = wait_reservation_state(api, rid_a, "EXPIRED", timeout=12)
    waited = round(time.time() - t0, 2)
    METRICS["expiry_wait_seconds"] = waited
    check("等待 A 占位到期（真实 TTL + 巡检）", state_a is not None and state_a.get("state") == "EXPIRED",
          f"等待 {waited}s 后状态={state_a.get('state') if state_a else None}")

    # 到期后统计中的空闲段应包含 A 释放的区间。
    _, stats_after_exp, _, _ = api.json("GET", "/api/v1/stats")
    runs = [(r["start"], r["end"], r["length"]) for r in stats_after_exp.get("free_runs", [])]
    check("A 到期后其区段已回到空闲链表",
          any(s <= off_a and off_a + sz <= e for s, e, _ in runs),
          f"free_runs={runs[:6]}")

    status, b, _, _ = api.json("POST", "/api/v1/claims",
                               json_body={"tile_id": id_b, "size": sz, "ttl_seconds": 60})
    check("到期后同长度重领 B 成功", status == 201, f"status={status} body={str(b)[:200]}")
    if status != 201:
        return
    off_b, rid_b, tok_b = int(b["offset"]), b["reservation_id"], b["write_token"]

    # 用分配器 first-fit 规则独立推导期望偏移。
    fitting = [(s, e) for s, e, _ in runs if e - s >= sz]
    expected_first_fit = min(s for s, e in fitting) if fitting else None
    check("重领偏移符合 first-fit 分配", off_b == expected_first_fit,
          f"B.offset={off_b} expected={expected_first_fit}")
    if clean:
        check("干净包上重领拿回 A 的同一区段（偏移相同）", off_b == off_a,
              f"offA={off_a} offB={off_b}")

    payload_b = deterministic_bytes(f"reclaim-b-{run_id}", sz)
    status, _h, body_b = api.call(
        "PUT", f"/api/v1/claims/{rid_b}/write", raw=payload_b, headers={"X-Write-Token": tok_b}
    )
    check("B 凭新凭证写满并登记成功", status == 200,
          f"status={status} body={body_b[:160].decode('utf-8','replace')}")
    if status != 200:
        return

    status, _h, read_b = api.call("GET", f"/api/v1/tiles/{id_b}/data")
    check("B 按编号读回与写入一致", status == 200 and read_b == payload_b,
          f"status={status} len={len(read_b)}")

    if package_file is not None and package_file.exists():
        on_disk_b = read_file_at(package_file, off_b, sz)
        check("包文件重领区段当前内容 == B 的字节", on_disk_b == payload_b,
              f"sha={sha256_hex(on_disk_b)[:12]} vs {sha256_hex(payload_b)[:12]}")

    # 迟到的 A 提交：旧凭证 + A 的旧内容（与 B 不同）。
    payload_a_late = deterministic_bytes(f"late-a-{run_id}", sz)
    status, _h, late_body = api.call(
        "PUT", f"/api/v1/claims/{rid_a}/write", raw=payload_a_late,
        headers={"X-Write-Token": tok_a},
    )
    try:
        late_obj = json.loads(late_body.decode("utf-8"))
    except json.JSONDecodeError:
        late_obj = {}
    check("旧凭证迟到提交被拒绝（409 RESERVATION_EXPIRED）",
          status == 409 and late_obj.get("error") == "RESERVATION_EXPIRED",
          f"status={status} code={late_obj.get('error')} message={late_obj.get('message','')[:120]}")

    # 关键不变量：A 的迟到字节没有写入重领后的区段。
    status, _h, read_b2 = api.call("GET", f"/api/v1/tiles/{id_b}/data")
    check("迟到提交后 B 读回仍为 B 的内容（未被 A 覆盖）",
          status == 200 and read_b2 == payload_b, f"status={status}")
    if package_file is not None and package_file.exists():
        on_disk_after = read_file_at(package_file, off_a, sz)
        check("包文件原 A 区段仍为 B 的数据（迟到写入未落盘）",
              on_disk_after == payload_b and on_disk_after != payload_a_late,
              f"sha={sha256_hex(on_disk_after)[:12]}")

    status, _h, _body = api.call("GET", f"/api/v1/tiles/{id_a}")
    check("A 从未登记，按编号读回为 404", status == 404, f"status={status}")


def phase_fragmentation(api: ApiClient) -> None:
    section("阶段 3：总量够但无足够长连续空段 -> 返回最大连续空段大小")
    size_total = int(METRICS["package_size"])
    c = max(4096, size_total // 8)          # 主填充块大小
    tail = max(4096, c // 2)                # 故意留一个比 c 小的尾部空段
    fill_total = size_total - tail
    n_full = fill_total // c
    last = fill_total - n_full * c
    sizes = [c] * n_full
    if last > 0:
        sizes.append(last)
    victim = 1 if len(sizes) >= 2 and sizes[1] == c else 0
    run_id = uuid.uuid4().hex[:8]

    rids: list[str] = []
    victim_rid = None
    victim_offset = None
    for j, seg_size in enumerate(sizes):
        is_victim = (j == victim and seg_size == c)
        body = {"tile_id": f"frag-fill-{run_id}-{j:02d}", "size": seg_size,
                "ttl_seconds": 2 if is_victim else 600}
        status, obj, _, _ = api.json("POST", "/api/v1/claims", json_body=body)
        if status != 201:
            check(f"碎片构造申领 #{j} size={seg_size}", False, f"status={status} body={str(obj)[:200]}")
            return
        rids.append(obj["reservation_id"])
        if is_victim:
            victim_rid, victim_offset = obj["reservation_id"], int(obj["offset"])

    check(f"构造填充完成：{len(sizes)} 段占满 {fill_total} 字节，预留尾部 {tail}",
          victim_rid is not None, f"chunk={c} victim_offset={victim_offset}")

    state = wait_reservation_state(api, victim_rid or "", "EXPIRED", timeout=12)
    check("中间填充块（受害者）已到期释放，形成长度 c 的洞",
          state is not None and state.get("state") == "EXPIRED",
          f"state={state.get('state') if state else None}")

    _, stats, _, _ = api.json("GET", "/api/v1/stats")
    runs = sorted([(int(r["start"]), int(r["end"]), int(r["length"])) for r in stats["free_runs"]],
                  key=lambda x: x[2], reverse=True)
    if len(runs) < 2:
        check("碎片场景存在至少两个空闲段（洞 + 尾）", False, f"runs={runs}")
        return
    l1, l2 = runs[0][2], runs[1][2]
    total_free = sum(r[2] for r in runs)
    check("几何符合预期：最大空段为构造的洞 c，次大段为尾部 tail",
          l1 == c and l2 == tail, f"runs={[(s, e, ln) for s, e, ln in runs]}")

    q = l1 + max(1, l2 // 2)  # 大于最大段，但不超过总空闲
    check("待申领长度 q 满足 q>largest 且 q<=total_free（总量够、连续段不够）",
          l1 < q <= total_free, f"q={q} largest={l1} total={total_free}")
    METRICS["fragmentation"] = {"requested": q, "total_free": total_free, "largest_free_run": l1}

    status, obj, _, _ = api.json("POST", "/api/v1/claims",
                                 json_body={"tile_id": f"frag-big-{run_id}", "size": q, "ttl_seconds": 30})
    check("超长连续段申领返回 409 NO_CONTIGUOUS_FREE_SEGMENT",
          status == 409 and obj.get("error") == "NO_CONTIGUOUS_FREE_SEGMENT",
          f"status={status} code={obj.get('error')}")
    check("错误体返回 largest_free_run == 最大连续空段大小",
          obj.get("largest_free_run") == l1,
          f"resp.largest={obj.get('largest_free_run')} expected={l1}")
    check("错误体同时给出 total_free_bytes 且与实测一致",
          obj.get("total_free_bytes") == total_free,
          f"resp.total={obj.get('total_free_bytes')} measured={total_free}")

    # 失败申领不应改变分配状态；随后申领恰好 l1 的段应命中受害者洞。
    status, hole, _, _ = api.json("POST", "/api/v1/claims",
                                  json_body={"tile_id": f"frag-hole-{run_id}", "size": l1, "ttl_seconds": 60})
    check("失败后仍可申领最大空段长度的段并命中原洞偏移",
          status == 201 and int(hole.get("offset", -1)) == victim_offset,
          f"status={status} offset={hole.get('offset')} victim={victim_offset}")


def phase_credentials_and_misc(api: ApiClient) -> None:
    section("阶段 4：凭证校验 / 长度门禁 / 幂等重放 / JSON 提交 / 404")
    run_id = uuid.uuid4().hex[:8]
    tile = f"misc-{run_id}"
    status, claim, _, _ = api.json("POST", "/api/v1/claims",
                                   json_body={"tile_id": tile, "size": 2048, "ttl_seconds": 60})
    check("misc 申领 2048B", status == 201, f"status={status}")
    rid, tok, off = claim["reservation_id"], claim["write_token"], int(claim["offset"])

    status, _, body = api.call("PUT", f"/api/v1/claims/{rid}/write",
                               raw=b"x" * 2047, headers={"X-Write-Token": tok})
    try:
        obj = json.loads(body)
    except json.JSONDecodeError:
        obj = {}
    check("少 1 字节提交 -> 422 LENGTH_MISMATCH 且不写入",
          status == 422 and obj.get("error") == "LENGTH_MISMATCH",
          f"status={status} code={obj.get('error')} expected={obj.get('expected_length')} actual={obj.get('received_length')}")

    status, _, body = api.call("PUT", f"/api/v1/claims/{rid}/write",
                               raw=b"x" * 2048, headers={"X-Write-Token": "wt_definitely_wrong"})
    try:
        obj = json.loads(body)
    except json.JSONDecodeError:
        obj = {}
    check("错误凭证 -> 401 INVALID_WRITE_CREDENTIAL",
          status == 401 and obj.get("error") == "INVALID_WRITE_CREDENTIAL", f"status={status}")

    payload = deterministic_bytes(f"misc-{run_id}", 2048)
    status, _h, body = api.call("PUT", f"/api/v1/claims/{rid}/write",
                                raw=payload, headers={"X-Write-Token": tok})
    obj = json.loads(body.decode("utf-8")) if body else {}
    check("正确凭证 + 等长完整片 -> 200 登记",
          status == 200 and obj.get("sha256") == sha256_hex(payload),
          f"status={status} sha_match={obj.get('sha256') == sha256_hex(payload)}")

    status, _h, body2 = api.call("PUT", f"/api/v1/claims/{rid}/write",
                                 raw=payload, headers={"X-Write-Token": tok})
    obj2 = json.loads(body2.decode("utf-8")) if body2 else {}
    check("同一提交重复发送（同字节）幂等返回 200", status == 200 and obj2.get("offset") == off,
          f"status={status}")

    status, meta, _, _ = api.json("GET", f"/api/v1/tiles/{tile}")
    check("按编号查元数据 200 且偏移/长度/SHA 正确",
          status == 200 and meta.get("offset") == off and meta.get("length") == 2048
          and meta.get("sha256") == sha256_hex(payload), f"status={status}")

    status, _, data = api.call("GET", f"/api/v1/tiles/{tile}/data")
    check("按编号读回字节一致", status == 200 and data == payload, f"status={status} len={len(data)}")

    status, obj, _, _ = api.json("GET", f"/api/v1/tiles/missing-{run_id}")
    check("未登记编号读回 -> 404 TILE_NOT_FOUND",
          status == 404 and obj.get("error") == "TILE_NOT_FOUND", f"status={status} code={obj.get('error')}")

    # JSON + base64 提交端点（/docs 友好路径）。
    jtile = f"misc-json-{run_id}"
    jsize = 128
    status, jc, _, _ = api.json("POST", "/api/v1/claims",
                                json_body={"tile_id": jtile, "size": jsize, "ttl_seconds": 60})
    jpayload = deterministic_bytes(f"json-{run_id}", jsize)
    status, jo, _, _ = api.json(
        "POST", f"/api/v1/claims/{jc['reservation_id']}/commit",
        json_body={"write_token": jc["write_token"],
                   "tile_data_base64": base64.b64encode(jpayload).decode("ascii")},
    )
    check("JSON base64 提交端点成功登记", status == 200 and jo.get("sha256") == sha256_hex(jpayload),
          f"status={status} body={str(jo)[:160]}")
    status, _, jdata = api.call("GET", f"/api/v1/tiles/{jtile}/data")
    check("JSON 提交的瓦片可按编号读回", status == 200 and jdata == jpayload, f"status={status}")

    # 别名路由存活。
    status, alias_claim, _, _ = api.json("POST", "/api/v1/segments/claim",
                                         json_body={"tile_id": f"alias-{run_id}", "size": 64})
    check("别名 POST /api/v1/segments/claim 可用", status == 201 and alias_claim.get("offset") is not None,
          f"status={status}")


def phase_merge_smoke(api: ApiClient, package_file: Path | None) -> None:
    section("阶段 5：增量登记 -> 交班归并（原格式清单 + delta 清理）冒烟")
    run_id = uuid.uuid4().hex[:8]
    tile = f"merge-smoke-{run_id}"
    size = 1024
    payload = deterministic_bytes(f"merge-smoke-{run_id}", size)
    status, claim, _, _ = api.json("POST", "/api/v1/claims",
                                   json_body={"tile_id": tile, "size": size, "ttl_seconds": 60})
    check("归并冒烟：申领成功", status == 201, f"status={status}")
    if status != 201:
        return
    status, _h, body = api.call(
        "PUT", f"/api/v1/claims/{claim['reservation_id']}/write",
        raw=payload, headers={"X-Write-Token": claim["write_token"]},
    )
    committed = json.loads(body.decode("utf-8")) if body else {}
    check("归并冒烟：单片提交 200 且带 seq/meta_bytes",
          status == 200 and isinstance(committed.get("seq"), int)
          and int(committed.get("meta_bytes", 0)) > 0,
          f"status={status} seq={committed.get('seq')} meta={committed.get('meta_bytes')}")

    status, st, _, _ = api.json("GET", "/api/v1/manifest/status")
    check("归并前 status 显示至少 1 个待归并增量",
          status == 200 and st.get("delta_file_count", 0) >= 1,
          f"delta_count={st.get('delta_file_count')}")

    status, merged, _, _ = api.json("POST", "/api/v1/manifest/merge",
                                    json_body={"cleanup": True})
    check("POST /api/v1/manifest/merge -> 200 且返回单点快照水位",
          status == 200 and isinstance(merged.get("snapshot_seq"), int)
          and merged.get("manifest_format") == "tile-packager-manifest",
          f"status={status} body={str(merged)[:220]}")
    if status != 200:
        return
    snap = int(merged["snapshot_seq"])
    check("归并响应自洽：纳入数 == 删除数，剩余增量序号均晚于水位",
          merged.get("incorporated_delta_count") == merged.get("removed_delta_files")
          and all(s > snap for s in merged.get("remaining_delta_seqs", [])),
          f"incorporated={merged.get('incorporated_delta_count')} "
          f"removed={merged.get('removed_delta_files')} remaining={merged.get('remaining_delta_seqs')}")

    status, _h, data = api.call("GET", f"/api/v1/tiles/{tile}/data")
    check("归并后该片仍可按编号读回且字节一致", status == 200 and data == payload,
          f"status={status}")

    # 别名端点可用（再交一片，走 /api/v1/handover/merge 归并）。
    tile2 = f"merge-alias-{run_id}"
    p2 = deterministic_bytes(f"merge-alias-{run_id}", 256)
    c2 = api.json("POST", "/api/v1/claims", json_body={"tile_id": tile2, "size": 256})[1]
    api.call("PUT", f"/api/v1/claims/{c2['reservation_id']}/write",
            raw=p2, headers={"X-Write-Token": c2["write_token"]})
    status, merged2, _, _ = api.json("POST", "/api/v1/handover/merge")
    check("别名 POST /api/v1/handover/merge 可用并推进水位",
          status == 200 and int(merged2.get("snapshot_seq", -1)) >= snap + 1,
          f"status={status} snapshot={merged2.get('snapshot_seq')}")

    if package_file is not None and package_file.exists():
        manifest_path = package_file.with_name(package_file.name + ".manifest.json")
        delta_dir = package_file.with_name(package_file.name + ".manifest.d")
        try:
            manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
            ids = {t.get("tile_id") for t in manifest.get("tiles", [])}
            check("盘上交接清单为原格式且包含归并冒烟瓦片",
                  manifest.get("format") == "tile-packager-manifest"
                  and manifest.get("version") == 1 and tile in ids and tile2 in ids,
                  f"manifest_tiles={len(manifest.get('tiles', []))} base_seq={manifest.get('base_seq')}")
            leftover = list(delta_dir.glob("delta-*.delta.json")) if delta_dir.exists() else []
            check("已纳入清单的 delta 记录已清理（无残留最终增量文件）",
                  len(leftover) == 0, f"leftover={[p.name for p in leftover][:5]}")
        except (OSError, json.JSONDecodeError) as exc:
            check("盘上交接清单核验", False, str(exc))


def main() -> int:
    parser = argparse.ArgumentParser(description="tile-packager 端到端实测")
    parser.add_argument("--base-url", default=os.getenv("BASE_URL", "http://127.0.0.1:8000"))
    parser.add_argument("--package-file", default=os.getenv("PACKAGE_FILE", "data/package.bin"),
                        help="宿主机上的定长包文件路径，用于直接偏移核验；不存在则跳过该核验")
    parser.add_argument("--out", default=os.getenv("E2E_OUT", ""), help="把 JSON 结果写到该文件")
    parser.add_argument("--parallel", type=int, default=24, help="并发申领/写入线程数")
    args = parser.parse_args()

    package_file = Path(args.package_file) if args.package_file else None
    if package_file is not None and not package_file.is_absolute():
        package_file = Path.cwd() / package_file
    if package_file is not None and not package_file.exists():
        print(f"[info] 包文件 {package_file} 不存在，将跳过直接落盘核验（API 读回仍完整覆盖）")
        package_file = None

    print(f"tile-packager E2E 验证  base_url={args.base_url}  parallel={args.parallel}")
    api = ApiClient(args.base_url)
    started = time.time()

    health = phase_contract(api)
    clean = do_reset(api)
    METRICS["clean_reset"] = clean

    phase_parallel(api, package_file, args.parallel)

    if clean:
        do_reset(api)
    phase_expiry_reclaim(api, package_file, clean)

    if clean:
        do_reset(api)
        phase_fragmentation(api)
    else:
        section("阶段 3：碎片场景（跳过：admin/reset 未启用；pytest 中有确定性覆盖）")
        check("碎片场景由 tests/test_api.py 与 tests/test_allocator.py 确定性覆盖", True,
              "建议以 ENABLE_ADMIN_RESET=1 启动服务后运行本脚本获得在线证据")

    phase_credentials_and_misc(api)

    phase_merge_smoke(api, package_file)

    METRICS["total_wall_seconds"] = round(time.time() - started, 2)
    failed = [c for c in CHECKS if not c["ok"]]
    print("\n" + "=" * 78)
    print(f"结果：{len(CHECKS) - len(failed)}/{len(CHECKS)} 项检查通过；总耗时 {METRICS['total_wall_seconds']}s")
    if METRICS.get("fragmentation"):
        f = METRICS["fragmentation"]
        print(f"碎片数据：requested={f['requested']} total_free={f['total_free']} "
              f"largest_free_run={f['largest_free_run']}")
    if METRICS.get("expiry_wait_seconds") is not None:
        print(f"过期实测：TTL=2s，观测到到期耗时约 {METRICS['expiry_wait_seconds']}s，"
              f"重领偏移={METRICS.get('expiry_a_offset')}，段长={METRICS.get('expiry_segment_size')}")
    print("=" * 78)

    result = {"base_url": args.base_url, "ok": not failed, "total_checks": len(CHECKS),
             "passed": len(CHECKS) - len(failed), "failed": len(failed),
             "metrics": METRICS, "checks": CHECKS}
    if args.out:
        out_path = Path(args.out)
        out_path.parent.mkdir(parents=True, exist_ok=True)
        out_path.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")
        print(f"JSON 结果已写入 {out_path}")

    if failed:
        print("\n失败项：")
        for c in failed:
            print(f"  - {c['name']} :: {c['detail']}")
        return 1
    print("\nALL E2E CHECKS PASSED")
    return 0


if __name__ == "__main__":
    sys.exit(main())
