"""第二轮改造测试：单片增量登记、单点归并、中断恢复、旧清单兼容与清零。"""

from __future__ import annotations

import json
import os
import threading
import time
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from app.allocator import (
    DELTA_FORMAT,
    MANIFEST_FORMAT,
    MANIFEST_VERSION,
    PackageStore,
    canonical_json_bytes,
)
from app.config import Settings
from app.errors import ServiceError
from app.main import create_app


def submit(store: PackageStore, tile_id: str, payload: bytes, ttl: int = 120):
    res = store.claim(tile_id, len(payload), ttl_seconds=ttl).reservation
    return store.commit(res.reservation_id, res.write_token, payload)


def delta_dir_of(path: Path) -> Path:
    return path.with_name(path.name + ".manifest.d")


def manifest_of(path: Path) -> Path:
    return path.with_name(path.name + ".manifest.json")


def read_delta_envelopes(delta_dir: Path) -> list[dict]:
    out = []
    for p in sorted(delta_dir.glob("delta-*.delta.json")):
        out.append(json.loads(p.read_text(encoding="utf-8")))
    return out


@pytest.fixture
def store(tmp_path) -> PackageStore:
    s = PackageStore(
        package_path=tmp_path / "package.bin",
        package_size=1 << 20,
        default_ttl_seconds=5,
        max_ttl_seconds=3600,
        manifest_enabled=True,
    )
    yield s
    s.close()


# ---------------------------------------------------------------- 增量写入

def test_commit_writes_one_self_contained_delta_and_no_manifest(store: PackageStore, tmp_path) -> None:
    payload = b"D" * 1024
    rec = submit(store, "delta-1", payload)

    assert rec.seq == 1
    assert rec.delta_bytes > 0
    assert not manifest_of(tmp_path / "package.bin").exists()

    ddir = delta_dir_of(tmp_path / "package.bin")
    files = list(ddir.glob("delta-*.delta.json"))
    assert len(files) == 1
    envelope = json.loads(files[0].read_text(encoding="utf-8"))
    assert envelope["format"] == DELTA_FORMAT
    assert envelope["version"] == 1
    assert envelope["seq"] == 1
    assert envelope["record"]["tile_id"] == "delta-1"
    assert envelope["record"]["sha256"] == rec.sha256
    # 校验和与 canonical 记录一致。
    import hashlib

    assert envelope["record_sha256"] == hashlib.sha256(
        canonical_json_bytes(envelope["record"])
    ).hexdigest()
    # 响应携带的 meta_bytes 与磁盘文件字节数一致。
    assert rec.delta_bytes == files[0].stat().st_size


def test_single_slice_metadata_size_is_constant_as_tiles_grow(store: PackageStore, tmp_path) -> None:
    n = 24
    size = 4096
    sizes_on_disk: list[int] = []
    for i in range(n):
        tile_id = f"flat-{i:05d}"  # 定宽编号
        rec = submit(store, tile_id, bytes([i % 256]) * size)
        files = list(delta_dir_of(tmp_path / "package.bin").glob(f"delta-{rec.seq:012d}-*.delta.json"))
        assert len(files) == 1
        sizes_on_disk.append(files[0].stat().st_size)

    # 单片登记体积只取决于本片自己的字段；offset/seq 的十进制位数会带来
    # 几字节的对数级波动，但不随已登记瓦片数线性增长。
    assert max(sizes_on_disk) < 1200  # 每片元数据始终是几百字节量级
    assert max(sizes_on_disk) - min(sizes_on_disk) <= 16
    # 同一位数量级窗口内（最后 8 片：seq 两位、offset/end 同为 5 位）字节数完全一致。
    assert len(set(sizes_on_disk[-8:])) == 1
    per_tile = sizes_on_disk[-1]

    # 对照：旧的整份清单重写在第 n 片时的体积随 n 线性增长，且远大于单片 delta。
    status = store.manifest_status()
    assert status["delta_file_count"] == n
    full_manifest_like = {
        "format": MANIFEST_FORMAT,
        "version": MANIFEST_VERSION,
        "package_size": 1 << 20,
        "updated_at": "2026-12-06T00:00:00.000Z",
        "tiles": [t.to_dict() for t in store.list_tiles()],
    }
    old_style_bytes = len((json.dumps(full_manifest_like, ensure_ascii=False, indent=2) + "\n").encode())
    # 第 n 片时，旧路径一次提交要整写 ~7.9KB 清单；新路径只写本片 ~0.56KB 增量。
    assert old_style_bytes > 10 * per_tile
    # 旧路径在第 n 次提交时的代价随 n 线性增长：第 1 片时的整清单远小于第 n 片时。
    first_manifest = {**full_manifest_like, "tiles": [store.list_tiles()[0].to_dict()]}
    first_style_bytes = len((json.dumps(first_manifest, ensure_ascii=False, indent=2) + "\n").encode())
    assert old_style_bytes > 3 * first_style_bytes


def test_delta_write_failure_leaves_lease_retryable_and_seq_unadvanced(
    tmp_path, monkeypatch: pytest.MonkeyPatch
) -> None:
    path = tmp_path / "package.bin"
    s = PackageStore(path, package_size=1 << 20)
    real_write = s._atomic_write_bytes_locked
    calls = {"n": 0}

    def flaky_write(target: Path, data: bytes) -> None:
        calls["n"] += 1
        if calls["n"] == 1:
            raise OSError("simulated disk full during delta publish")
        real_write(target, data)

    monkeypatch.setattr(s, "_atomic_write_bytes_locked", flaky_write)

    r = s.claim("retry-1", 512, ttl_seconds=120).reservation
    with pytest.raises(OSError, match="disk full"):
        s.commit(r.reservation_id, r.write_token, b"R" * 512)

    # 登记未发布：序号未推进、租约仍 ACTIVE、没有最终 delta 文件。
    assert s._next_seq == 1
    assert r.state == "ACTIVE"
    assert list(delta_dir_of(path).glob("delta-*.delta.json")) == []

    # 持久化恢复后用同一凭证重试成功，序号仍为 1（幂等重试安全）。
    rec = s.commit(r.reservation_id, r.write_token, b"R" * 512)
    assert rec.seq == 1
    assert r.state == "COMMITTED"
    files = list(delta_dir_of(path).glob("delta-000000000001-*.delta.json"))
    assert len(files) == 1
    _, got = s.read_tile_bytes("retry-1")
    assert got == b"R" * 512
    s.close()


# ---------------------------------------------------------------- 重启恢复

def test_restart_replays_deltas_and_continues_sequence(tmp_path) -> None:
    path = tmp_path / "package.bin"
    payloads = {f"r-{i}": bytes((i * 31 + j) % 256 for j in range(2048)) for i in range(5)}
    s1 = PackageStore(path, package_size=1 << 20)
    try:
        for tile_id, payload in payloads.items():
            submit(s1, tile_id, payload)
    finally:
        s1.close()

    s2 = PackageStore(path, package_size=1 << 20)
    try:
        for tile_id, payload in payloads.items():
            rec, got = s2.read_tile_bytes(tile_id)
            assert got == payload
            assert rec.sha256 == __import__("hashlib").sha256(payload).hexdigest()
        assert s2.manifest_status()["delta_file_count"] == 5
        assert s2.manifest_status()["next_seq"] == 6
        rec = submit(s2, "r-5", b"Z" * 128)
        assert rec.seq == 6
        stats = s2.stats()
        # 6 段连续分配（每段 2048 或 128，first-fit 从 0 排），布局无重叠。
        intervals = sorted((t.offset, t.offset + t.length) for t in s2.list_tiles())
        for a, b in zip(intervals, intervals[1:]):
            assert a[1] <= b[0]
        assert stats["committed_tiles"] == 6
    finally:
        s2.close()


def test_corrupt_delta_is_quarantined_and_does_not_take_effect(tmp_path) -> None:
    path = tmp_path / "package.bin"
    good_payload = b"GOOD" * 256
    s1 = PackageStore(path, package_size=1 << 20)
    try:
        submit(s1, "good-tile", good_payload)
    finally:
        s1.close()

    ddir = delta_dir_of(path)
    # 模拟“写了一半的最终登记”：截断的 JSON（带一个看似合法的编号）。
    broken = ddir / "delta-000000000099-broken0000000000.delta.json"
    broken.write_text(
        json.dumps(
            {
                "format": DELTA_FORMAT,
                "version": 1,
                "seq": 99,
                "record": {"tile_id": "partial-broken", "offset": 0, "length": 64},
                "record_sha256": "deadbeef",
            }
        )[:40],
        encoding="utf-8",
    )
    # 崩溃时残留的临时文件（完整名字也不会被扫描）。
    (ddir / "delta-000000000002-abc.delta.json.tmp.12345.deadbeef").write_bytes(b"{}")

    s2 = PackageStore(path, package_size=1 << 20)
    try:
        rec, got = s2.read_tile_bytes("good-tile")
        assert got == good_payload and rec.seq == 1
        with pytest.raises(ServiceError) as ei:
            s2.get_tile("partial-broken")
        assert ei.value.code == "TILE_NOT_FOUND"
        status = s2.manifest_status()
        assert len(status["invalid_delta_records"]) == 1
        assert status["invalid_delta_records"][0]["file"] == broken.name
        assert (ddir / "quarantine").exists()
        assert not broken.exists()
        # 临时残留已被启动清理。
        assert not list(ddir.glob("*.tmp.*"))
    finally:
        s2.close()


# ---------------------------------------------------------------- 归并

def test_merge_writes_original_format_manifest_and_cleans_deltas(store: PackageStore, tmp_path) -> None:
    payloads = [f"m-{i}".encode() * 64 for i in range(6)]
    for i, p in enumerate(payloads):
        submit(store, f"merge-{i:02d}", p)

    result = store.merge_manifest(cleanup=True)
    assert result["snapshot_seq"] == 6
    assert result["base_seq"] == 6
    assert result["manifest_tiles"] == 6
    assert result["incorporated_delta_count"] == 6
    assert result["removed_delta_files"] == 6
    assert result["remaining_delta_count"] == 0

    mp = manifest_of(tmp_path / "package.bin")
    assert mp.exists()
    manifest = json.loads(mp.read_text(encoding="utf-8"))
    # 仍是任务要求的“原格式清单”：format/version/顶层结构与原契约一致。
    assert manifest["format"] == MANIFEST_FORMAT
    assert manifest["version"] == MANIFEST_VERSION
    assert manifest["package_size"] == 1 << 20
    assert len(manifest["tiles"]) == 6
    original_keys = {"tile_id", "reservation_id", "offset", "length", "end", "sha256", "committed_at"}
    for item in manifest["tiles"]:
        assert original_keys <= set(item)
    assert manifest["base_seq"] == 6
    # delta 顶层已无最终登记文件。
    assert list(delta_dir_of(tmp_path / "package.bin").glob("delta-*.delta.json")) == []

    # 归并后重启：仅凭原格式清单即可恢复全部瓦片；新提交序号接在水位之后。
    store.close()
    s2 = PackageStore(tmp_path / "package.bin", package_size=1 << 20)
    try:
        for i, p in enumerate(payloads):
            _, got = s2.read_tile_bytes(f"merge-{i:02d}")
            assert got == p
        st = s2.manifest_status()
        assert st["manifest_exists"] and st["manifest_base_seq"] == 6
        assert st["delta_file_count"] == 0 and st["next_seq"] == 7
        rec = submit(s2, "merge-after", b"A" * 64)
        assert rec.seq == 7
        # 再次归并：只并入新的 1 片。
        r2 = s2.merge_manifest()
        assert r2["snapshot_seq"] == 7
        assert r2["incorporated_delta_count"] == 1
        assert r2["removed_delta_files"] == 1
        assert r2["manifest_tiles"] == 7
    finally:
        s2.close()


def test_merge_snapshot_is_one_committed_point_under_concurrent_commit(tmp_path) -> None:
    path = tmp_path / "package.bin"
    s = PackageStore(path, package_size=1 << 20, merge_hold_ms=0.5)
    try:
        for i in range(3):
            submit(s, f"before-{i}", bytes([i]) * 256)

        merge_out: dict = {}
        merger = threading.Thread(target=lambda: merge_out.update(s.merge_manifest()))
        merger.start()
        # 归并线程持锁走完快照+等待+写清单+清理；这里的申领在锁上排队，
        # 必然在归并完成后才进入临界区，因此第 4 片序号晚于快照水位。
        r4 = s.claim("after-merge", 256).reservation
        rec4 = s.commit(r4.reservation_id, r4.write_token, b"Q" * 256)
        merger.join(timeout=10)
        assert not merger.is_alive()

        assert merge_out["snapshot_seq"] == 3
        assert merge_out["manifest_tiles"] == 3
        # 归并结果产生于第 4 片提交之前：当时只剩 3 个 delta，全部纳入并清理。
        assert merge_out["incorporated_delta_count"] == 3
        assert merge_out["removed_delta_files"] == 3
        assert merge_out["remaining_delta_seqs"] == []
        assert rec4.seq == 4

        manifest = json.loads(manifest_of(path).read_text("utf-8"))
        assert [t["tile_id"] for t in manifest["tiles"]] == ["before-0", "before-1", "before-2"]
        assert "after-merge" not in {t["tile_id"] for t in manifest["tiles"]}
        # 晚于时点的新片仍以 delta 存在且可按编号读回。
        _, got = s.read_tile_bytes("after-merge")
        assert got == b"Q" * 256
        assert list(delta_dir_of(path).glob("delta-000000000004-*.delta.json"))

        # 再次归并把序号 4 并入，得到覆盖全部 4 片的新单点清单。
        out2 = s.merge_manifest()
        assert out2["snapshot_seq"] == 4 and out2["manifest_tiles"] == 4
        assert s.manifest_status()["delta_file_count"] == 0
    finally:
        s.close()


def test_crash_between_manifest_replace_and_delta_cleanup_recovers(tmp_path) -> None:
    path = tmp_path / "package.bin"
    payloads = [b"X" * 128 for _ in range(4)]
    s1 = PackageStore(path, package_size=1 << 20)
    try:
        for i, p in enumerate(payloads):
            submit(s1, f"crash-{i}", p)
        # 模拟“清单已原子替换（base_seq=4），但清理 delta 前进程被杀”：
        # cleanup=False 正好留下这一磁盘状态。
        out = s1.merge_manifest(cleanup=False)
        assert out["removed_delta_files"] == 0
        assert len(list(delta_dir_of(path).glob("delta-*.delta.json"))) == 4
    finally:
        s1.close()

    # 重启：清单 + 4 个陈旧 delta；启动恢复应幂等跳过并 GC 陈旧文件。
    s2 = PackageStore(path, package_size=1 << 20)
    try:
        for i, p in enumerate(payloads):
            _, got = s2.read_tile_bytes(f"crash-{i}")
            assert got == p
        st = s2.manifest_status()
        assert st["manifest_base_seq"] == 4
        assert st["delta_file_count"] == 0  # 启动 GC 已清理
        assert list(delta_dir_of(path).glob("delta-*.delta.json")) == []
        # 归并可安全重试。
        out = s2.merge_manifest()
        assert out["snapshot_seq"] == 4 and out["removed_delta_files"] == 0
    finally:
        s2.close()


def test_merge_failure_keeps_deltas_and_all_tiles_readable(tmp_path) -> None:
    path = tmp_path / "package.bin"
    s = PackageStore(path, package_size=1 << 20)
    try:
        submit(s, "keep-1", b"K" * 512)
        # 让清单路径本身是一个目录：os.replace 到该路径必然 EISDIR。
        manifest_of(path).mkdir()
        with pytest.raises(ServiceError) as ei:
            s.merge_manifest()
        assert ei.value.status_code == 500
        assert ei.value.code == "MANIFEST_MERGE_FAILED"
        # 旧（无）清单状态与全部 delta 原样保留，片仍可读。
        assert len(list(delta_dir_of(path).glob("delta-*.delta.json"))) == 1
        _, got = s.read_tile_bytes("keep-1")
        assert got == b"K" * 512
        # 移除障碍后归并成功。
        manifest_of(path).rmdir()
        out = s.merge_manifest()
        assert out["snapshot_seq"] == 1 and out["removed_delta_files"] == 1
        assert manifest_of(path).exists()
    finally:
        s.close()


def test_merge_disabled_with_persistence_off(tmp_path) -> None:
    s = PackageStore(tmp_path / "mem.bin", package_size=4096, manifest_enabled=False)
    try:
        rec = submit(s, "mem-1", b"M" * 64)
        assert rec.seq == 0  # 无持久化序号
        with pytest.raises(ServiceError) as ei:
            s.merge_manifest()
        assert ei.value.code == "MANIFEST_PERSIST_DISABLED"
        assert s.manifest_status()["persistence_enabled"] is False
    finally:
        s.close()


# ---------------------------------------------------------------- 旧清单兼容

def test_legacy_original_format_manifest_starts_directly_and_merges(tmp_path) -> None:
    d = tmp_path / "legacy"
    d.mkdir()
    pkg = d / "package.bin"
    size = 1 << 20
    # 手工构造第一轮版本的原格式清单（无 base_seq / seq 扩展字段）。
    alpha = bytes((i * 7) % 256 for i in range(4096))
    beta = bytes((i * 11) % 256 for i in range(2048))
    with open(pkg, "wb") as f:
        f.truncate(size)
        f.seek(0)
        f.write(alpha)
        f.seek(8192)
        f.write(beta)
    import hashlib

    legacy_manifest = {
        "format": MANIFEST_FORMAT,
        "version": MANIFEST_VERSION,
        "package_size": size,
        "updated_at": "2026-12-06T00:00:00.000Z",
        "tiles": [
            {
                "tile_id": "legacy-alpha",
                "reservation_id": "legacy-import",
                "offset": 0,
                "length": 4096,
                "end": 4096,
                "sha256": hashlib.sha256(alpha).hexdigest(),
                "committed_at": "2026-12-06T00:00:00.000Z",
            },
            {
                "tile_id": "legacy-beta",
                "reservation_id": "legacy-import",
                "offset": 8192,
                "length": 2048,
                "end": 10240,
                "sha256": hashlib.sha256(beta).hexdigest(),
                "committed_at": "2026-12-06T00:00:00.000Z",
            },
        ],
    }
    (d / "package.bin.manifest.json").write_text(
        json.dumps(legacy_manifest, ensure_ascii=False, indent=2), encoding="utf-8"
    )

    s = PackageStore(pkg, package_size=size)
    try:
        _, got_a = s.read_tile_bytes("legacy-alpha")
        _, got_b = s.read_tile_bytes("legacy-beta")
        assert got_a == alpha and got_b == beta
        st = s.manifest_status()
        assert st["manifest_base_seq"] == 0 and st["manifest_tile_count"] == 2
        # 空闲布局排除两段旧清单区段。
        runs = {(r["start"], r["end"]) for r in s.stats()["free_runs"]}
        assert (4096, 8192) in runs  # 两段之间的洞
        assert (10240, size) in runs

        # 新提交从 seq=1 开始写增量。
        new_payload = b"N" * 512
        rec = submit(s, "legacy-new", new_payload)
        assert rec.seq == 1
        out = s.merge_manifest()
        assert out["snapshot_seq"] == 1
        assert out["manifest_tiles"] == 3
        manifest = json.loads((d / "package.bin.manifest.json").read_text("utf-8"))
        ids = {t["tile_id"] for t in manifest["tiles"]}
        assert ids == {"legacy-alpha", "legacy-beta", "legacy-new"}
        assert manifest["base_seq"] == 1
        assert list((d / "package.bin.manifest.d").glob("delta-*.delta.json")) == []
    finally:
        s.close()

    # 交接后的包（清单 + 包体，无 delta 目录）可被新服务直接启动。
    s2 = PackageStore(pkg, package_size=size)
    try:
        _, got_a = s2.read_tile_bytes("legacy-alpha")
        _, got_b = s2.read_tile_bytes("legacy-beta")
        _, got_n = s2.read_tile_bytes("legacy-new")
        assert got_a == alpha and got_b == beta and got_n == b"N" * 512
    finally:
        s2.close()


# ---------------------------------------------------------------- 清零

def test_reset_removes_manifest_and_entire_delta_dir(tmp_path) -> None:
    path = tmp_path / "package.bin"
    s = PackageStore(path, package_size=1 << 20)
    try:
        submit(s, "old-1", b"O" * 256)
        submit(s, "old-2", b"P" * 256)
        s.merge_manifest()
        assert manifest_of(path).exists()
        assert delta_dir_of(path).exists()

        stats = s.reset()
        assert stats["committed_tiles"] == 0
        assert not manifest_of(path).exists()
        assert not delta_dir_of(path).exists()
        with pytest.raises(ServiceError) as ei:
            s.get_tile("old-1")
        assert ei.value.code == "TILE_NOT_FOUND"
    finally:
        s.close()

    # 清零后重启：不得读到任何旧片，布局回到整包空闲。
    s2 = PackageStore(path, package_size=1 << 20)
    try:
        assert s2.stats()["committed_tiles"] == 0
        assert s2.stats()["free_bytes"] == 1 << 20
        with pytest.raises(ServiceError):
            s2.get_tile("old-2")
        assert not manifest_of(path).exists()
        assert not delta_dir_of(path).exists()
    finally:
        s2.close()


# ---------------------------------------------------------------- HTTP 链路

@pytest.fixture
def client(tmp_path) -> TestClient:
    settings = Settings(
        package_path=tmp_path / "package.bin",
        package_size=1 << 20,
        default_ttl_seconds=5,
        max_ttl_seconds=3600,
        reap_interval_seconds=0.05,
        fsync_writes=False,
        manifest_enabled=True,
        enable_admin_reset=True,
    )
    app = create_app(settings)
    with TestClient(app) as c:
        yield c


def http_submit(client: TestClient, tile_id: str, payload: bytes) -> dict:
    claim = client.post(
        "/api/v1/claims", json={"tile_id": tile_id, "size": len(payload), "ttl_seconds": 60}
    ).json()
    r = client.put(
        f"/api/v1/claims/{claim['reservation_id']}/write",
        content=payload,
        headers={"X-Write-Token": claim["write_token"]},
    )
    assert r.status_code == 200, r.text
    return r.json()


def test_http_commit_carries_seq_and_meta_bytes_and_merge_endpoints(client: TestClient, tmp_path) -> None:
    payload = b"H" * 2048
    committed = http_submit(client, "http-delta-1", payload)
    assert committed["seq"] == 1
    assert committed["registration"] == "delta"
    assert isinstance(committed["meta_bytes"], int) and committed["meta_bytes"] > 0

    status = client.get("/api/v1/manifest/status")
    assert status.status_code == 200
    st = status.json()
    assert st["delta_file_count"] == 1 and st["delta_seqs"] == [1]
    assert st["manifest_exists"] is False

    health = client.get("/healthz").json()
    assert health["pending_deltas"] == 1
    assert health["manifest_base_seq"] == 0

    merged = client.post("/api/v1/manifest/merge", json={"cleanup": True})
    assert merged.status_code == 200, merged.text
    m = merged.json()
    assert m["snapshot_seq"] == 1 and m["manifest_tiles"] == 1
    assert m["removed_delta_files"] == 1 and m["remaining_delta_count"] == 0

    # 别名路径同样可用（再交一片后走别名归并）。
    http_submit(client, "http-delta-2", b"I" * 1024)
    alias = client.post("/api/v1/handover/merge")  # 无 body 也应可用
    assert alias.status_code == 200, alias.text
    assert alias.json()["snapshot_seq"] == 2

    # 清单文件确实落在数据目录且为原格式。
    mp = tmp_path / "package.bin.manifest.json"
    manifest = json.loads(mp.read_text("utf-8"))
    assert manifest["format"] == MANIFEST_FORMAT and manifest["version"] == MANIFEST_VERSION
    assert {t["tile_id"] for t in manifest["tiles"]} == {"http-delta-1", "http-delta-2"}

    # /docs 与 openapi 暴露新端点（/docs 是 Swagger UI，契约来自 /openapi.json）。
    spec = client.get("/openapi.json").json()
    assert "/api/v1/manifest/merge" in spec["paths"]
    assert "/api/v1/manifest/status" in spec["paths"]
    assert "/api/v1/handover/merge" in spec["paths"]
    docs = client.get("/docs").text.lower()
    assert "swagger" in docs


def test_http_reset_clears_delta_records_and_restart_is_clean(tmp_path) -> None:
    settings = Settings(
        package_path=tmp_path / "package.bin",
        package_size=1 << 20,
        default_ttl_seconds=5,
        max_ttl_seconds=3600,
        reap_interval_seconds=0.05,
        fsync_writes=False,
        manifest_enabled=True,
        enable_admin_reset=True,
    )
    app = create_app(settings)
    with TestClient(app) as c:
        http_submit(c, "reset-me", b"R" * 512)
        c.post("/api/v1/manifest/merge")
        assert (tmp_path / "package.bin.manifest.json").exists()
        r = c.post("/api/v1/admin/reset")
        assert r.status_code == 200
        assert c.get("/api/v1/tiles/reset-me").status_code == 404
    assert not (tmp_path / "package.bin.manifest.json").exists()
    assert not (tmp_path / "package.bin.manifest.d").exists()

    # 模拟清零后重启：新应用打开同一目录，看不到旧片。
    app2 = create_app(settings)
    with TestClient(app2) as c2:
        h = c2.get("/healthz").json()
        assert h["committed_tiles"] == 0 and h["pending_deltas"] == 0
        assert c2.get("/api/v1/tiles/reset-me").status_code == 404
