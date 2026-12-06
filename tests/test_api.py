"""HTTP 层测试：FastAPI TestClient 走完整请求/响应链路。"""

from __future__ import annotations

import base64
import hashlib
import time

import pytest
from fastapi.testclient import TestClient

from app.config import Settings
from app.main import create_app


@pytest.fixture
def settings(tmp_path) -> Settings:
    return Settings(
        package_path=tmp_path / "package.bin",
        package_size=1 << 20,
        default_ttl_seconds=5,
        max_ttl_seconds=3600,
        reap_interval_seconds=0.05,
        fsync_writes=False,
        manifest_enabled=True,
        enable_admin_reset=True,
    )


@pytest.fixture
def client(settings: Settings):
    app = create_app(settings)
    with TestClient(app) as c:
        yield c


def test_docs_openapi_health(client: TestClient) -> None:
    r = client.get("/docs")
    assert r.status_code == 200
    assert "swagger" in r.text.lower()

    spec = client.get("/openapi.json").json()
    paths = set(spec["paths"])
    assert "/api/v1/claims" in paths
    assert "/api/v1/claims/{reservation_id}/write" in paths
    assert "/api/v1/tiles/{tile_id}/data" in paths

    h = client.get("/healthz").json()
    assert h["status"] == "ok"
    assert h["package_size"] == 1 << 20


def test_claim_write_read_roundtrip_raw(client: TestClient) -> None:
    payload = bytes((i * 3 + 1) % 256 for i in range(4096))
    r = client.post("/api/v1/claims", json={"tile_id": "tile-roundtrip", "size": len(payload)})
    assert r.status_code == 201, r.text
    claim = r.json()
    assert claim["offset"] == 0
    assert claim["length"] == 4096
    assert claim["write_token"].startswith("wt_")
    assert claim["expires_at"]

    w = client.put(
        f"/api/v1/claims/{claim['reservation_id']}/write",
        content=payload,
        headers={"X-Write-Token": claim["write_token"]},
    )
    assert w.status_code == 200, w.text
    committed = w.json()
    assert committed["sha256"] == hashlib.sha256(payload).hexdigest()
    assert committed["offset"] == 0

    meta = client.get("/api/v1/tiles/tile-roundtrip")
    assert meta.status_code == 200
    assert meta.json()["sha256"] == committed["sha256"]

    data = client.get("/api/v1/tiles/tile-roundtrip/data")
    assert data.status_code == 200
    assert data.content == payload
    assert data.headers["x-sha256"] == committed["sha256"]

    listing = client.get("/api/v1/tiles").json()
    assert [t["tile_id"] for t in listing] == ["tile-roundtrip"]


def test_post_raw_write_alias(client: TestClient) -> None:
    payload = b"POST-RAW-WRITE-" * 64  # 960 bytes
    claim = client.post("/api/v1/claims", json={"tile_id": "post-raw", "size": len(payload)}).json()
    r = client.post(
        f"/api/v1/claims/{claim['reservation_id']}/write",
        content=payload,
        headers={"X-Write-Token": claim["write_token"]},
    )
    assert r.status_code == 200, r.text
    assert r.json()["sha256"] == hashlib.sha256(payload).hexdigest()
    assert client.get("/api/v1/tiles/post-raw/data").content == payload


def test_json_commit_endpoint_and_aliases(client: TestClient) -> None:
    payload = b"JSON-TILE-" * 16  # 160 bytes
    r = client.post("/api/v1/segments/claim", json={"tile_id": "json-tile", "size": len(payload)})
    assert r.status_code == 201
    claim = r.json()

    j = client.post(
        f"/api/v1/claims/{claim['reservation_id']}/commit",
        json={
            "write_token": claim["write_token"],
            "tile_data_base64": base64.b64encode(payload).decode(),
        },
    )
    assert j.status_code == 200, j.text
    assert j.json()["tile_id"] == "json-tile"

    data = client.get("/api/v1/tiles/json-tile/data")
    assert data.content == payload

    # 段别名提交路径同样可用（新申领走 /api/v1/claim 短别名）。
    r2 = client.post("/api/v1/claim", json={"tile_id": "alias-tile", "size": 32})
    assert r2.status_code == 201
    c2 = r2.json()
    w2 = client.post(
        f"/api/v1/segments/{c2['reservation_id']}/commit",
        json={"write_token": c2["write_token"], "tile_data_base64": base64.b64encode(b"A" * 32).decode()},
    )
    assert w2.status_code == 200, w2.text


def test_validation_and_size_limits(client: TestClient) -> None:
    assert client.post("/api/v1/claims", json={"tile_id": "x", "size": 0}).status_code == 422
    assert client.post("/api/v1/claims", json={"tile_id": "", "size": 10}).status_code == 422
    r = client.post("/api/v1/claims", json={"tile_id": "too-big", "size": (1 << 20) + 1})
    assert r.status_code == 413
    assert r.json()["error"] == "SIZE_EXCEEDS_PACKAGE"

    # TTL 超服务端上限（fixture max_ttl=3600；schema 允许到 86400，故能到 store）。
    r = client.post("/api/v1/claims", json={"tile_id": "ttl-bad", "size": 16, "ttl_seconds": 7200})
    assert r.status_code == 422
    assert r.json()["error"] == "TTL_TOO_LARGE"

    # TTL 超出 schema 硬上限 -> 统一校验错误。
    r = client.post("/api/v1/claims", json={"tile_id": "ttl-bad2", "size": 16, "ttl_seconds": 99999})
    assert r.status_code == 422
    assert r.json()["error"] == "VALIDATION_ERROR"


def test_length_mismatch_and_bad_credential(client: TestClient) -> None:
    claim = client.post("/api/v1/claims", json={"tile_id": "len", "size": 100}).json()
    rid, tok = claim["reservation_id"], claim["write_token"]

    bad_len = client.put(f"/api/v1/claims/{rid}/write", content=b"x" * 99,
                         headers={"X-Write-Token": tok})
    assert bad_len.status_code == 422
    assert bad_len.json()["error"] == "LENGTH_MISMATCH"

    bad_tok = client.put(f"/api/v1/claims/{rid}/write", content=b"x" * 100,
                         headers={"X-Write-Token": "nope"})
    assert bad_tok.status_code == 401
    assert bad_tok.json()["error"] == "INVALID_WRITE_CREDENTIAL"

    missing = client.put(f"/api/v1/claims/{rid}/write", content=b"x" * 100)
    assert missing.status_code == 401

    ok = client.put(f"/api/v1/claims/{rid}/write", content=b"x" * 100,
                     headers={"X-Write-Token": tok})
    assert ok.status_code == 200


def test_fragmentation_http_error_payload(client: TestClient) -> None:
    size_total = 1 << 20
    c = 128 * 1024
    tail = c // 2  # 64 KiB，比洞 c 小
    fill_total = size_total - tail
    n_full = fill_total // c
    last = fill_total - n_full * c
    sizes = [c] * n_full + ([last] if last > 0 else [])
    assert sizes == [c] * 7 + [tail]

    # 第 2 个 c 块用 1s TTL 制造中间洞，其余长 TTL 占位。
    victim = None
    for j, seg_size in enumerate(sizes):
        is_victim = j == 1 and seg_size == c
        body = {"tile_id": f"f-{j}", "size": seg_size,
                "ttl_seconds": 1 if is_victim else 600}
        r = client.post("/api/v1/claims", json=body)
        assert r.status_code == 201
        if is_victim:
            victim = r.json()

    # 等真实 TTL 到期（reaper 0.05s 巡检 + stats 也会清扫）。
    deadline = time.time() + 5
    while time.time() < deadline:
        stats = client.get("/api/v1/stats").json()
        vr = next(r for r in stats["reservations"] if r["reservation_id"] == victim["reservation_id"])
        if vr["state"] == "EXPIRED":
            break
        time.sleep(0.1)
    else:
        raise AssertionError("victim reservation did not expire")

    q = c + tail // 2  # c < q <= c + tail
    r = client.post("/api/v1/claims", json={"tile_id": "q", "size": q})
    assert r.status_code == 409
    body = r.json()
    assert body["error"] == "NO_CONTIGUOUS_FREE_SEGMENT"
    assert body["largest_free_run"] == c
    assert body["total_free_bytes"] == c + tail


def test_expiry_reclaim_late_commit_over_http(client: TestClient) -> None:
    size = 32 * 1024
    a = client.post("/api/v1/claims", json={"tile_id": "late-a", "size": size, "ttl_seconds": 1}).json()

    deadline = time.time() + 5
    while time.time() < deadline:
        stats = client.get("/api/v1/stats").json()
        ra = next(r for r in stats["reservations"] if r["reservation_id"] == a["reservation_id"])
        if ra["state"] == "EXPIRED":
            break
        time.sleep(0.1)
    else:
        raise AssertionError("A did not expire")

    b = client.post("/api/v1/claims", json={"tile_id": "late-b", "size": size, "ttl_seconds": 60}).json()
    assert b["offset"] == a["offset"]  # 干净包 first-fit 拿回同一段

    payload_b = b"B" * size
    wb = client.put(f"/api/v1/claims/{b['reservation_id']}/write",
                    content=payload_b, headers={"X-Write-Token": b["write_token"]})
    assert wb.status_code == 200

    payload_a = b"A" * size
    wa = client.put(f"/api/v1/claims/{a['reservation_id']}/write",
                    content=payload_a, headers={"X-Write-Token": a["write_token"]})
    assert wa.status_code == 409
    assert wa.json()["error"] == "RESERVATION_EXPIRED"

    read_b = client.get("/api/v1/tiles/late-b/data")
    assert read_b.content == payload_b
    assert client.get("/api/v1/tiles/late-a").status_code == 404


def test_admin_reset_gated_and_works(tmp_path) -> None:
    disabled = Settings(
        package_path=tmp_path / "pkg-disabled.bin",
        package_size=1 << 20,
        default_ttl_seconds=5,
        max_ttl_seconds=3600,
        reap_interval_seconds=0.05,
        fsync_writes=False,
        manifest_enabled=True,
        enable_admin_reset=False,
    )
    app = create_app(disabled)
    with TestClient(app) as c:
        r = c.post("/api/v1/admin/reset")
        assert r.status_code == 403
        assert r.json()["error"] == "ADMIN_RESET_DISABLED"

    enabled = Settings(
        package_path=tmp_path / "pkg-enabled.bin",
        package_size=1 << 20,
        default_ttl_seconds=5,
        max_ttl_seconds=3600,
        reap_interval_seconds=0.05,
        fsync_writes=False,
        manifest_enabled=True,
        enable_admin_reset=True,
    )
    app2 = create_app(enabled)
    with TestClient(app2) as c:
        c.post("/api/v1/claims", json={"tile_id": "before-reset", "size": 128})
        r = c.post("/api/v1/admin/reset")
        assert r.status_code == 200
        stats = r.json()
        assert stats["committed_tiles"] == 0
        assert stats["active_reservations"] == 0
        assert stats["free_bytes"] == enabled.package_size
        assert c.get("/api/v1/tiles/before-reset").status_code == 404


def test_unknown_tile_404(client: TestClient) -> None:
    r = client.get("/api/v1/tiles/nope")
    assert r.status_code == 404
    assert r.json()["error"] == "TILE_NOT_FOUND"
    assert client.get("/api/v1/tiles/nope/data").status_code == 404
