"""PackageStore 核心语义测试：不经过 HTTP，直接压测分配器。"""

from __future__ import annotations

import os
import threading
import time

import pytest

from app.allocator import ACTIVE, EXPIRED, COMMITTED, PackageStore
from app.errors import ServiceError


@pytest.fixture
def store(tmp_path) -> PackageStore:
    s = PackageStore(
        package_path=tmp_path / "package.bin",
        package_size=1 << 20,  # 1 MiB
        default_ttl_seconds=5,
        max_ttl_seconds=3600,
        manifest_enabled=True,
    )
    yield s
    s.close()


def test_first_fit_claims_are_contiguous_and_disjoint(store: PackageStore) -> None:
    r1 = store.claim("tile-1", 100_000).reservation
    r2 = store.claim("tile-2", 100_000).reservation
    r3 = store.claim("tile-3", 100_000).reservation
    assert (r1.offset, r1.offset + r1.length) == (0, 100_000)
    assert (r2.offset, r2.offset + r2.length) == (100_000, 200_000)
    assert (r3.offset, r3.offset + r3.length) == (200_000, 300_000)
    assert len({r1.offset, r2.offset, r3.offset}) == 3
    assert store.stats()["largest_free_run"] == (1 << 20) - 300_000


def test_size_larger_than_package_rejected(store: PackageStore) -> None:
    with pytest.raises(ServiceError) as ei:
        store.claim("big", (1 << 20) + 1)
    assert ei.value.status_code == 413
    assert ei.value.code == "SIZE_EXCEEDS_PACKAGE"


def test_fragmentation_reports_largest_free_run_even_when_total_suffices(
    store: PackageStore,
) -> None:
    # 1 MiB 包：主块 c=128KiB，尾部故意留 tail=64KiB（比洞小）。
    # 填充序列 = 7 个 c 块 + 1 个 64KiB 块，恰好占满 S-tail。
    c = 128 * 1024
    tail = c // 2
    size_total = 1 << 20
    fill_total = size_total - tail
    n_full = fill_total // c
    last = fill_total - n_full * c
    sizes = [c] * n_full + ([last] if last > 0 else [])
    assert sizes == [c] * 7 + [tail]
    victim_idx = 1  # 第 2 个 c 块，到期后形成长度 c 的洞

    victim = None
    for j, seg_size in enumerate(sizes):
        ttl = 1 if j == victim_idx and seg_size == c else 600
        r = store.claim(f"fill-{j}", seg_size, ttl_seconds=ttl).reservation
        if j == victim_idx:
            victim = r
    assert victim is not None

    # 强制到期（不依赖真实 sleep）。
    victim.deadline_mono = time.monotonic() - 1
    expired = store.sweep_expired()
    assert [r.reservation_id for r in expired] == [victim.reservation_id]
    assert victim.state == EXPIRED

    tail_start = size_total - tail
    stats = store.stats()
    assert stats["free_runs"] == [
        {"start": c, "end": 2 * c, "length": c},
        {"start": tail_start, "end": size_total, "length": tail},
    ]
    assert stats["largest_free_run"] == c
    assert stats["free_bytes"] == c + tail

    # q = c + tail//2：大于最大段 c，但总量 c+tail 足够。
    q = c + tail // 2
    assert c < q <= c + tail
    with pytest.raises(ServiceError) as ei:
        store.claim("too-big", q)
    err = ei.value
    assert err.status_code == 409
    assert err.code == "NO_CONTIGUOUS_FREE_SEGMENT"
    assert err.extra["largest_free_run"] == c
    assert err.extra["total_free_bytes"] == c + tail
    assert err.extra["requested_size"] == q

    # 失败的申领不改变状态；申领 c 长度应命中刚释放的洞（first-fit 最低）。
    hole = store.claim("hole", c).reservation
    assert hole.offset == c


def test_expired_segment_can_be_reclaimed_same_offset_and_late_commit_fenced(
    store: PackageStore,
) -> None:
    size = 64 * 1024
    a = store.claim("tile-a", size, ttl_seconds=1).reservation
    off_a, rid_a, tok_a = a.offset, a.reservation_id, a.write_token
    assert off_a == 0

    # A 到期释放。
    a.deadline_mono = time.monotonic() - 1
    store.sweep_expired()
    assert a.state == EXPIRED

    # B 同长度重领 -> 同一偏移、新凭证。
    b = store.claim("tile-b", size, ttl_seconds=60).reservation
    assert b.offset == off_a == 0
    assert b.reservation_id != rid_a
    assert b.write_token != tok_a

    payload_b = bytes((i * 7 + 3) % 256 for i in range(size))
    rec_b = store.commit(b.reservation_id, b.write_token, payload_b)
    assert rec_b.tile_id == "tile-b"
    _, on_disk = store.read_tile_bytes("tile-b")
    assert on_disk == payload_b

    # 旧凭证的迟到提交：必须被拒，且不得写盘。
    payload_a_late = bytes((i * 13 + 1) % 256 for i in range(size))
    assert payload_a_late != payload_b
    with pytest.raises(ServiceError) as ei:
        store.commit(rid_a, tok_a, payload_a_late)
    assert ei.value.status_code == 409
    assert ei.value.code == "RESERVATION_EXPIRED"

    # 区段内容仍是 B；A 编号未登记。
    _, region = store.read_tile_bytes("tile-b")
    assert region == payload_b
    assert store._fd is not None
    import os

    on_disk_region = os.pread(store._fd, size, off_a)
    assert on_disk_region == payload_b
    with pytest.raises(ServiceError) as ei2:
        store.get_tile("tile-a")
    assert ei2.value.code == "TILE_NOT_FOUND"


def test_wrong_token_and_length_mismatch_write_nothing(store: PackageStore) -> None:
    r = store.claim("tile-x", 1024).reservation
    payload = b"Z" * 1024

    with pytest.raises(ServiceError) as ei:
        store.commit(r.reservation_id, "wt-bogus", payload)
    assert ei.value.status_code == 401
    assert ei.value.code == "INVALID_WRITE_CREDENTIAL"

    with pytest.raises(ServiceError) as ei2:
        store.commit(r.reservation_id, r.write_token, b"Z" * 1023)
    assert ei2.value.status_code == 422
    assert ei2.value.code == "LENGTH_MISMATCH"
    assert ei2.value.extra["expected_length"] == 1024
    assert ei2.value.extra["received_length"] == 1023

    # 长度不符后仍可用正确长度提交。
    rec = store.commit(r.reservation_id, r.write_token, payload)
    assert rec.sha256 == __import__("hashlib").sha256(payload).hexdigest()
    assert r.state == COMMITTED

    # 同字节重放幂等；不同内容冲突。
    again = store.commit(r.reservation_id, r.write_token, payload)
    assert again.reservation_id == r.reservation_id
    with pytest.raises(ServiceError) as ei3:
        store.commit(r.reservation_id, r.write_token, b"Y" * 1024)
    assert ei3.value.code == "RESERVATION_COMMITTED"


def test_same_tile_active_claim_is_idempotent(store: PackageStore) -> None:
    first = store.claim("dup-tile", 512, ttl_seconds=30)
    second = store.claim("dup-tile", 512, ttl_seconds=30)
    assert second.reused is True
    assert second.reservation.reservation_id == first.reservation.reservation_id
    assert second.reservation.write_token == first.reservation.write_token

    with pytest.raises(ServiceError) as ei:
        store.claim("dup-tile", 513)
    assert ei.value.code == "TILE_RESERVATION_SIZE_MISMATCH"

    store.commit(first.reservation.reservation_id, first.reservation.write_token, b"Q" * 512)
    with pytest.raises(ServiceError) as ei2:
        store.claim("dup-tile", 512)
    assert ei2.value.code == "TILE_ALREADY_REGISTERED"


def test_manifest_restart_restores_registry_and_allocation(tmp_path) -> None:
    path = tmp_path / "pkg.bin"
    manifest_path = tmp_path / "pkg.bin.manifest.json"
    delta_dir = tmp_path / "pkg.bin.manifest.d"
    s1 = PackageStore(path, package_size=4096, manifest_enabled=True)
    r = s1.claim("persist-1", 1024).reservation
    data = b"P" * 1024
    rec1 = s1.commit(r.reservation_id, r.write_token, data)
    r2 = s1.claim("persist-2", 512).reservation
    rec2 = s1.commit(r2.reservation_id, r2.write_token, b"R" * 512)
    assert rec1.seq == 1 and rec2.seq == 2
    s1.close()

    # 新语义：每次提交只落本片增量文件，提交后尚不存在整份清单。
    assert not manifest_path.exists()
    delta_files = sorted(delta_dir.glob("delta-*.delta.json"))
    assert len(delta_files) == 2

    # 模拟进程重启：新 Store 重放增量目录恢复包与编号索引。
    s2 = PackageStore(path, package_size=4096, manifest_enabled=True)
    try:
        rec, got = s2.read_tile_bytes("persist-1")
        assert got == data and rec.offset == 0 and rec.length == 1024 and rec.seq == 1
        _, got2 = s2.read_tile_bytes("persist-2")
        assert got2 == b"R" * 512
        stats = s2.stats()
        # 两段已登记区段不可再分配；剩余空闲为 [1536,4096)。
        assert stats["free_runs"] == [{"start": 1536, "end": 4096, "length": 2560}]
        assert stats["persistence"]["delta_file_count"] == 2
        assert stats["persistence"]["next_seq"] == 3
        # 重启后旧租约不存在，旧凭证提交 -> 404。
        with pytest.raises(ServiceError) as ei:
            s2.commit(r.reservation_id, r.write_token, data)
        assert ei.value.code == "RESERVATION_NOT_FOUND"

        # 重启后继续提交，序号单调递增到 3，并只新增一个 delta 文件。
        r3 = s2.claim("persist-3", 256).reservation
        rec3 = s2.commit(r3.reservation_id, r3.write_token, b"S" * 256)
        assert rec3.seq == 3
        assert len(list(delta_dir.glob("delta-*.delta.json"))) == 3
    finally:
        s2.close()


def test_concurrent_claims_from_threads_never_overlap(tmp_path) -> None:
    store = PackageStore(tmp_path / "parallel.bin", package_size=64 << 20)
    n = 40
    sizes = [4096 + i * 1000 for i in range(n)]  # 总计约 8.2MiB
    results: list[tuple[int, int, str] | Exception] = [None] * n  # type: ignore[list-item]
    barrier = threading.Barrier(n)

    def worker(i: int) -> None:
        barrier.wait()
        try:
            res = store.claim(f"conc-{i}", sizes[i], ttl_seconds=120)
            results[i] = (res.reservation.offset, res.reservation.length, res.reservation.reservation_id)
        except Exception as exc:  # noqa: BLE001
            results[i] = exc

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(n)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    intervals = []
    for i, res in enumerate(results):
        assert not isinstance(res, Exception), f"worker {i} failed: {res!r}"
        offset, length, _rid = res  # type: ignore[misc]
        assert length == sizes[i]
        intervals.append((offset, offset + length))
    intervals.sort()
    for i in range(1, len(intervals)):
        assert intervals[i][0] >= intervals[i - 1][1], f"overlap: {intervals[i-1]} vs {intervals[i]}"
    store.close()
