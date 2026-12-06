"""航测切片定长离线包 —— 核心区段分配器。

设计要点（与需求逐条对应）：

* 包体是一个定长普通文件（``package.bin``），所有瓦片都写到该文件的固定偏移；
* 申领在 ``threading.RLock`` 保护下做“first-fit 连续空段”分配，因此多进程/多线程
  并发申领得到的区段必然互不重叠；
* 每个申领生成一个随机写入凭证（write token）和单调时钟截止时间（TTL）；
* 过期租约在任何分配/提交/巡检时被清扫，区段合并回空闲链表，可被再次申领；
* 提交（写入完整片）在同一把锁内完成“校验凭证 -> 校验未过期 -> 校验长度 ->
  pwrite 落盘 -> 登记瓦片 -> 持久化清单”，因此迟到的旧凭证提交会被拒绝，
  且绝不可能写入已经被重领的区段；
* 当没有任何足够长的连续空段时，抛出带 ``largest_free_run`` 的结构化错误，
  即使总余量仍然充足。

清单（``package.bin.manifest.json``）只记录已提交瓦片，用于服务重启后按编号读回
以及防止重启后把已写区段当成空闲。未提交租约是短命状态，重启后一律视为过期。
"""

from __future__ import annotations

import hashlib
import hmac
import json
import os
import secrets
import threading
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from .errors import ServiceError

ACTIVE = "ACTIVE"
EXPIRED = "EXPIRED"
COMMITTED = "COMMITTED"

MANIFEST_SUFFIX = ".manifest.json"
MANIFEST_FORMAT = "tile-packager-manifest"
MANIFEST_VERSION = 1


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def iso_z(dt: datetime) -> str:
    """转成带 Z 的 UTC ISO 字符串（毫秒精度）。"""
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


@dataclass(frozen=True)
class TileRecord:
    """已登记瓦片：编号 -> 包内区段。"""

    tile_id: str
    reservation_id: str
    offset: int
    length: int
    sha256: str
    committed_at: datetime

    def to_dict(self) -> dict[str, Any]:
        return {
            "tile_id": self.tile_id,
            "reservation_id": self.reservation_id,
            "offset": self.offset,
            "length": self.length,
            "end": self.offset + self.length,
            "sha256": self.sha256,
            "committed_at": iso_z(self.committed_at),
        }


@dataclass
class Reservation:
    """一次申领产生的限时占位。"""

    reservation_id: str
    tile_id: str
    offset: int
    length: int
    write_token: str
    created_mono: float
    deadline_mono: float
    expires_at: datetime
    ttl_seconds: int
    state: str = ACTIVE
    expired_at: datetime | None = None
    committed: TileRecord | None = None

    def public_dict(self, now_mono: float | None = None) -> dict[str, Any]:
        now = time.monotonic() if now_mono is None else now_mono
        remaining = max(0.0, self.deadline_mono - now)
        return {
            "reservation_id": self.reservation_id,
            "tile_id": self.tile_id,
            "offset": self.offset,
            "length": self.length,
            "end": self.offset + self.length,
            "state": self.state,
            "ttl_seconds": self.ttl_seconds,
            "expires_at": iso_z(self.expires_at),
            "expires_in_seconds": round(remaining, 3) if self.state == ACTIVE else 0.0,
            "expired_at": iso_z(self.expired_at) if self.expired_at else None,
            "committed_tile": self.committed.to_dict() if self.committed else None,
        }


@dataclass(frozen=True)
class ClaimResult:
    reservation: Reservation
    reused: bool


class PackageStore:
    """定长包 + 区段分配器 + 瓦片登记。线程安全。"""

    def __init__(
        self,
        package_path: str | Path,
        package_size: int,
        default_ttl_seconds: int = 30,
        max_ttl_seconds: int = 3600,
        fsync_writes: bool = False,
        manifest_enabled: bool = True,
    ) -> None:
        self.package_path = Path(package_path)
        self.package_size = int(package_size)
        if self.package_size < 1:
            raise ValueError("package_size must be >= 1")
        self.default_ttl_seconds = int(default_ttl_seconds)
        self.max_ttl_seconds = int(max_ttl_seconds)
        self.fsync_writes = bool(fsync_writes)
        self.manifest_enabled = bool(manifest_enabled)
        self.manifest_path = self.package_path.with_name(
            self.package_path.name + MANIFEST_SUFFIX
        )

        self._lock = threading.RLock()
        self._fd: int | None = None
        # 始终保持为按起点排序、互不相邻（相邻会合并）的最大空闲区间列表。
        self._free: list[tuple[int, int]] = []
        self._reservations: dict[str, Reservation] = {}
        self._tile_index: dict[str, TileRecord] = {}

        self._open_package()

    # ------------------------------------------------------------------ 初始化

    def _open_package(self) -> None:
        self.package_path.parent.mkdir(parents=True, exist_ok=True)
        fd = os.open(self.package_path, os.O_RDWR | os.O_CREAT, 0o644)
        self._fd = fd
        st = os.fstat(fd)

        if self.manifest_enabled and self.manifest_path.exists():
            self._load_manifest_locked()
            if st.st_size < self.package_size:
                # 包文件被截断过：按定长配置重新延展（稀疏）。
                os.ftruncate(fd, self.package_size)
        else:
            # 没有清单（或禁用清单）：把包体初始化为配置的定长。
            os.ftruncate(fd, self.package_size)
            try:
                os.posix_fallocate(fd, 0, self.package_size)
            except OSError:
                # 某些文件系统不支持 fallocate；ftruncate 已生成稀疏定长文件。
                pass
            self._free = [(0, self.package_size)]

    def _load_manifest_locked(self) -> None:
        try:
            with open(self.manifest_path, "r", encoding="utf-8") as f:
                manifest = json.load(f)
        except (OSError, json.JSONDecodeError) as exc:
            raise RuntimeError(f"无法读取包清单 {self.manifest_path}: {exc}") from exc

        if manifest.get("format") != MANIFEST_FORMAT or manifest.get("version") != MANIFEST_VERSION:
            raise RuntimeError(f"不支持的包清单格式: {self.manifest_path}")
        if int(manifest.get("package_size", -1)) != self.package_size:
            raise RuntimeError(
                f"清单记录的包大小 {manifest.get('package_size')} 与配置 "
                f"{self.package_size} 不一致；请使用新的数据目录或显式匹配 PACKAGE_SIZE"
            )

        occupied: list[tuple[int, int, TileRecord]] = []
        seen_tiles: set[str] = set()
        for item in manifest.get("tiles", []):
            tile_id = str(item["tile_id"])
            if tile_id in seen_tiles:
                raise RuntimeError(f"清单中瓦片编号重复: {tile_id}")
            seen_tiles.add(tile_id)
            offset = int(item["offset"])
            length = int(item["length"])
            if offset < 0 or length <= 0 or offset + length > self.package_size:
                raise RuntimeError(f"清单中瓦片 {tile_id} 区段越界: offset={offset} length={length}")
            rec = TileRecord(
                tile_id=tile_id,
                reservation_id=str(item.get("reservation_id", "manifest")),
                offset=offset,
                length=length,
                sha256=str(item.get("sha256", "")),
                committed_at=datetime.fromisoformat(
                    str(item["committed_at"]).replace("Z", "+00:00")
                ),
            )
            occupied.append((offset, offset + length, rec))

        occupied.sort(key=lambda x: x[0])
        free_runs: list[tuple[int, int]] = []
        cursor = 0
        for start, end, rec in occupied:
            if start < cursor:
                raise RuntimeError(f"清单中已登记瓦片区段重叠: {rec.tile_id}")
            if start > cursor:
                free_runs.append((cursor, start))
            cursor = end
            self._tile_index[rec.tile_id] = rec
        if cursor < self.package_size:
            free_runs.append((cursor, self.package_size))
        self._free = free_runs

    def _persist_manifest_locked(self) -> None:
        if not self.manifest_enabled:
            return
        payload = {
            "format": MANIFEST_FORMAT,
            "version": MANIFEST_VERSION,
            "package_size": self.package_size,
            "updated_at": iso_z(utc_now()),
            "tiles": [rec.to_dict() for rec in self._tile_index.values()],
        }
        tmp_path = self.manifest_path.with_name(
            f"{self.manifest_path.name}.tmp.{os.getpid()}.{uuid.uuid4().hex[:8]}"
        )
        try:
            with open(tmp_path, "w", encoding="utf-8") as f:
                json.dump(payload, f, ensure_ascii=False, indent=2)
                f.write("\n")
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp_path, self.manifest_path)
            try:
                dir_fd = os.open(self.manifest_path.parent, os.O_RDONLY)
                try:
                    os.fsync(dir_fd)
                finally:
                    os.close(dir_fd)
            except OSError:
                pass
        finally:
            try:
                if tmp_path.exists():
                    tmp_path.unlink()
            except OSError:
                pass

    def close(self) -> None:
        with self._lock:
            if self._fd is not None:
                os.close(self._fd)
                self._fd = None

    # ------------------------------------------------------------- 空闲区间

    def _release_locked(self, start: int, end: int) -> None:
        """把 [start, end) 放回空闲链表并与相邻区间合并。"""
        runs = self._free
        starts = [s for s, _ in runs]
        i = 0
        while i < len(starts) and starts[i] < start:
            i += 1
        # 与前一个区间合并（若相邻或重叠）。
        if i > 0 and runs[i - 1][1] >= start:
            prev_start, prev_end = runs[i - 1]
            start = min(start, prev_start)
            end = max(end, prev_end)
            runs.pop(i - 1)
            i -= 1
        # 与后续区间合并。
        while i < len(runs) and runs[i][0] <= end:
            next_start, next_end = runs[i]
            end = max(end, next_end)
            runs.pop(i)
        runs.insert(i, (start, end))

    def _allocate_first_fit_locked(self, size: int) -> tuple[int, int] | None:
        """first-fit：返回最低的能容纳 size 的连续空段。"""
        for i, (start, end) in enumerate(self._free):
            if end - start >= size:
                self._free.pop(i)
                offset = start
                allocated_end = start + size
                if allocated_end < end:
                    self._free.insert(i, (allocated_end, end))
                return offset, allocated_end
        return None

    def _free_runs_locked(self) -> list[dict[str, int]]:
        return [
            {"start": s, "end": e, "length": e - s}
            for s, e in self._free
        ]

    def _largest_free_run_locked(self) -> int:
        return max((e - s for s, e in self._free), default=0)

    def _total_free_locked(self) -> int:
        return sum(e - s for s, e in self._free)

    # --------------------------------------------------------------- 租约

    def sweep_expired(self) -> list[Reservation]:
        """清扫所有已到期未提交的占位，释放其区段。返回被清扫的租约。"""
        with self._lock:
            return self._sweep_locked()

    def _sweep_locked(self, now_mono: float | None = None) -> list[Reservation]:
        now = time.monotonic() if now_mono is None else now_mono
        expired: list[Reservation] = []
        for res in self._reservations.values():
            if res.state == ACTIVE and res.deadline_mono <= now:
                res.state = EXPIRED
                res.expired_at = utc_now()
                self._release_locked(res.offset, res.offset + res.length)
                expired.append(res)
        return expired

    def _normalize_tile_id(self, tile_id: Any) -> str:
        tile = str(tile_id).strip()
        if not tile:
            raise ServiceError(422, "INVALID_TILE_ID", "tile_id 不能为空")
        if len(tile) > 128:
            raise ServiceError(422, "INVALID_TILE_ID", "tile_id 长度不能超过 128")
        return tile

    def claim(
        self,
        tile_id: str | int,
        size: int,
        ttl_seconds: int | None = None,
    ) -> ClaimResult:
        """凭瓦片编号与字节数申领连续空段。"""
        tile = self._normalize_tile_id(tile_id)

        if isinstance(size, bool) or not isinstance(size, int):
            raise ServiceError(422, "INVALID_SIZE", "size 必须是正整数（字节）")
        if size <= 0:
            raise ServiceError(422, "INVALID_SIZE", "size 必须大于 0")
        if size > self.package_size:
            with self._lock:
                largest = self._largest_free_run_locked()
            raise ServiceError(
                413,
                "SIZE_EXCEEDS_PACKAGE",
                f"申领长度 {size} 超过定长包大小 {self.package_size}",
                extra={
                    "requested_size": size,
                    "package_size": self.package_size,
                    "largest_free_run": largest,
                },
            )

        if ttl_seconds is None:
            ttl = self.default_ttl_seconds
        else:
            if isinstance(ttl_seconds, bool) or not isinstance(ttl_seconds, int):
                raise ServiceError(422, "INVALID_TTL", "ttl_seconds 必须是整数秒")
            ttl = ttl_seconds
            if ttl < 1:
                raise ServiceError(422, "INVALID_TTL", "ttl_seconds 必须 >= 1")
            if ttl > self.max_ttl_seconds:
                raise ServiceError(
                    422,
                    "TTL_TOO_LARGE",
                    f"ttl_seconds={ttl} 超过上限 {self.max_ttl_seconds}",
                    extra={"max_ttl_seconds": self.max_ttl_seconds},
                )

        with self._lock:
            self._sweep_locked()

            # 已登记编号不可重复登记。
            existing_tile = self._tile_index.get(tile)
            if existing_tile is not None:
                raise ServiceError(
                    409,
                    "TILE_ALREADY_REGISTERED",
                    f"瓦片编号 {tile!r} 已完整写入并登记",
                    extra={"tile": existing_tile.to_dict()},
                )

            # 同一编号仍有有效占位时，按相同长度幂等返回原凭证（重试安全）。
            for res in self._reservations.values():
                if res.tile_id == tile and res.state == ACTIVE:
                    if res.length == size:
                        return ClaimResult(reservation=res, reused=True)
                    raise ServiceError(
                        409,
                        "TILE_RESERVATION_SIZE_MISMATCH",
                        f"瓦片编号 {tile!r} 已有长度 {res.length} 的有效占位，"
                        f"与本次申领长度 {size} 不一致",
                        extra={"reservation": res.public_dict()},
                    )

            allocated = self._allocate_first_fit_locked(size)
            if allocated is None:
                total_free = self._total_free_locked()
                largest = self._largest_free_run_locked()
                runs = self._free_runs_locked()
                raise ServiceError(
                    409,
                    "NO_CONTIGUOUS_FREE_SEGMENT",
                    f"总空闲 {total_free} 字节但没有长度 >= {size} 的连续空段；"
                    f"最大连续空段为 {largest} 字节",
                    extra={
                        "requested_size": size,
                        "total_free_bytes": total_free,
                        "largest_free_run": largest,
                        "free_runs": runs,
                    },
                )

            offset, _end = allocated
            now_mono = time.monotonic()
            reservation = Reservation(
                reservation_id="rsv_" + uuid.uuid4().hex,
                tile_id=tile,
                offset=offset,
                length=size,
                write_token="wt_" + secrets.token_urlsafe(24),
                created_mono=now_mono,
                deadline_mono=now_mono + ttl,
                expires_at=utc_now() + timedelta(seconds=ttl),
                ttl_seconds=ttl,
            )
            self._reservations[reservation.reservation_id] = reservation
            return ClaimResult(reservation=reservation, reused=False)

    # --------------------------------------------------------------- 提交

    def commit(
        self,
        reservation_id: str,
        write_token: str | None,
        data: bytes | bytearray,
    ) -> TileRecord:
        """校验凭证并把完整瓦片写到申领偏移，成功后登记。

        整个“校验+写入+登记”在同一把锁内完成，保证与过期清扫/重领互斥：
        一旦本方法发现租约已过期，绝不会执行任何写操作。
        """
        if not isinstance(data, (bytes, bytearray)):
            raise ServiceError(400, "INVALID_BODY", "写入内容必须是字节")
        payload = bytes(data)

        with self._lock:
            # 先清扫：到期租约立即释放，随后按状态拒绝迟到提交。
            self._sweep_locked()

            res = self._reservations.get(reservation_id)
            if res is None:
                raise ServiceError(
                    404,
                    "RESERVATION_NOT_FOUND",
                    f"申领 {reservation_id} 不存在（服务重启会清空未提交租约）",
                )

            expected_token = res.write_token
            provided = write_token or ""
            if not isinstance(provided, str) or not hmac.compare_digest(
                expected_token, provided
            ):
                raise ServiceError(
                    401,
                    "INVALID_WRITE_CREDENTIAL",
                    "写入凭证无效或缺失；凭证随申领响应返回，且仅在有效期内可用",
                )

            if res.state == COMMITTED and res.committed is not None:
                # 同一凭证的重复提交：内容一致则幂等返回，内容不一致则冲突。
                digest = hashlib.sha256(payload).hexdigest()
                if len(payload) == res.length and digest == res.committed.sha256:
                    return res.committed
                raise ServiceError(
                    409,
                    "RESERVATION_COMMITTED",
                    "该申领已提交登记，重复提交的内容与首次不一致",
                    extra={"tile": res.committed.to_dict()},
                )

            if res.state == EXPIRED:
                raise ServiceError(
                    409,
                    "RESERVATION_EXPIRED",
                    "占位已到期且未提交，区段可能已被重新申领；迟到的提交被拒绝，"
                    "不会写入重领后的区段",
                    extra={
                        "reservation_id": res.reservation_id,
                        "tile_id": res.tile_id,
                        "offset": res.offset,
                        "length": res.length,
                        "expired_at": iso_z(res.expired_at) if res.expired_at else None,
                    },
                )

            # ACTIVE 但刚好跨过截止时间（例如读取请求体耗时较长）。
            if time.monotonic() >= res.deadline_mono:
                res.state = EXPIRED
                res.expired_at = utc_now()
                self._release_locked(res.offset, res.offset + res.length)
                raise ServiceError(
                    409,
                    "RESERVATION_EXPIRED",
                    "提交时占位已到期；请重新申领后使用新凭证写入",
                    extra={
                        "reservation_id": res.reservation_id,
                        "tile_id": res.tile_id,
                        "offset": res.offset,
                        "length": res.length,
                        "expired_at": iso_z(res.expired_at),
                    },
                )

            if len(payload) != res.length:
                raise ServiceError(
                    422,
                    "LENGTH_MISMATCH",
                    f"必须按申领长度 {res.length} 字节写完整片，实际收到 {len(payload)} 字节；"
                    "本次未写入任何数据",
                    extra={
                        "expected_length": res.length,
                        "received_length": len(payload),
                        "offset": res.offset,
                    },
                )

            assert self._fd is not None
            self._pwrite_all_locked(self._fd, payload, res.offset)
            if self.fsync_writes:
                os.fsync(self._fd)

            digest = hashlib.sha256(payload).hexdigest()
            record = TileRecord(
                tile_id=res.tile_id,
                reservation_id=res.reservation_id,
                offset=res.offset,
                length=res.length,
                sha256=digest,
                committed_at=utc_now(),
            )
            res.state = COMMITTED
            res.committed = record
            self._tile_index[record.tile_id] = record
            self._persist_manifest_locked()
            return record

    def _pwrite_all_locked(self, fd: int, payload: bytes, offset: int) -> None:
        view = memoryview(payload)
        written = 0
        while written < len(payload):
            n = os.pwrite(fd, view[written:], offset + written)
            if n is None or n <= 0:
                raise OSError("os.pwrite 写入失败")
            written += n

    # --------------------------------------------------------------- 读回

    def get_tile(self, tile_id: str) -> TileRecord:
        tile = self._normalize_tile_id(tile_id)
        with self._lock:
            rec = self._tile_index.get(tile)
            if rec is None:
                raise ServiceError(
                    404,
                    "TILE_NOT_FOUND",
                    f"瓦片编号 {tile!r} 尚未完整写入并登记",
                )
            return rec

    def read_tile_bytes(self, tile_id: str) -> tuple[TileRecord, bytes]:
        tile = self._normalize_tile_id(tile_id)
        with self._lock:
            rec = self._tile_index.get(tile)
            if rec is None:
                raise ServiceError(
                    404,
                    "TILE_NOT_FOUND",
                    f"瓦片编号 {tile!r} 尚未完整写入并登记",
                )
            assert self._fd is not None
            chunks: list[bytes] = []
            remaining = rec.length
            pos = rec.offset
            while remaining > 0:
                chunk = os.pread(self._fd, remaining, pos)
                if not chunk:
                    raise ServiceError(
                        500,
                        "PACKAGE_READ_ERROR",
                        f"从包文件读取瓦片 {tile!r} 时遇到意外 EOF",
                    )
                chunks.append(chunk)
                pos += len(chunk)
                remaining -= len(chunk)
            return rec, b"".join(chunks)

    def list_tiles(self) -> list[TileRecord]:
        with self._lock:
            return [self._tile_index[t] for t in sorted(self._tile_index)]

    # --------------------------------------------------------------- 运维

    def stats(self) -> dict[str, Any]:
        with self._lock:
            self._sweep_locked()
            reservations = [r.public_dict() for r in self._reservations.values()]
            tiles = [rec.to_dict() for rec in self._tile_index.values()]
            return {
                "package_path": str(self.package_path),
                "package_size": self.package_size,
                "free_bytes": self._total_free_locked(),
                "largest_free_run": self._largest_free_run_locked(),
                "free_runs": self._free_runs_locked(),
                "active_reservations": sum(
                    1 for r in self._reservations.values() if r.state == ACTIVE
                ),
                "expired_reservations": sum(
                    1 for r in self._reservations.values() if r.state == EXPIRED
                ),
                "committed_tiles": len(self._tile_index),
                "reservations": reservations,
                "tiles": tiles,
                "server_time": iso_z(utc_now()),
            }

    def reset(self) -> dict[str, Any]:
        """演示/测试用：清空全部租约与登记，并把包体归零为定长。"""
        with self._lock:
            self._reservations.clear()
            self._tile_index.clear()
            self._free = [(0, self.package_size)]
            assert self._fd is not None
            os.ftruncate(self._fd, 0)
            os.ftruncate(self._fd, self.package_size)
            try:
                os.posix_fallocate(self._fd, 0, self.package_size)
            except OSError:
                pass
            if self.manifest_enabled and self.manifest_path.exists():
                try:
                    self.manifest_path.unlink()
                except OSError:
                    pass
            return self.stats()
