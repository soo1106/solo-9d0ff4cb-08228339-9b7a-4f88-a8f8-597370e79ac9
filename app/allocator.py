"""航测切片定长离线包 —— 核心区段分配器 + 增量登记日志 + 交班归并。

设计要点（对应第二轮改造需求）：

* 包体是一个定长普通文件（``package.bin``），所有瓦片都写到该文件的固定偏移；
* 申领在 ``threading.RLock`` 保护下做“first-fit 连续空段”分配，因此多进程/多线程
  并发申领得到的区段必然互不重叠；
* 每个申领生成一个随机写入凭证（write token）和单调时钟截止时间（TTL）；
* 过期租约在任何分配/提交/巡检时被清扫，区段合并回空闲链表，可被再次申领；
* 提交（写入完整片）在同一把锁内完成“校验凭证 -> 校验未过期 -> 校验长度 ->
  pwrite 落盘 -> 生成该片的**增量登记文件**（原子发布）-> 更新编号索引”。
  每次提交只写本片自己的 delta 文件（约几百字节，与已登记瓦片总数无关），
  不再重写整份清单；
* 增量登记目录 ``package.bin.manifest.d/`` 下每个已确认片一个
  ``delta-<seq>-<rand>.delta.json``（临时文件 + fsync + ``os.replace`` 原子发布，
  内含记录的 SHA-256 校验）。进程重启时重放全部完整 delta；写了一半的临时文件
  （``*.tmp.*``）从不被扫描，内容损坏/校验失败的最终文件会被隔离且不生效；
* 交班归并 :meth:`PackageStore.merge_manifest` 在同一把锁内取一个**已提交时点**
  水位 ``snapshot_seq``，把“原格式清单（``package.bin.manifest.json``，
  ``tile-packager-manifest`` v1）+ 水位之前的全部增量”写成一份完整清单
  （临时文件 + fsync + 原子替换 + 目录 fsync），随后删除已纳入的 delta。
  归并期间到达的新提交要么在水位之前（已进清单），要么在水位之后（delta 保留、
  不进本次清单），因此交接清单严格对应同一个已提交时点；
* 归并在“清单原子落盘之后、清理 delta 之前”中断也安全：新清单带
  ``base_seq`` 水位，重启后水位以内的旧 delta 幂等跳过并由启动 GC 清理，
  水位以外的 delta 继续重放。归并失败时旧清单与全部 delta 原样保留，可重试；
* 已有原格式清单（无 ``base_seq``/``seq`` 扩展字段的旧包）可直接启动：
  清单载入为基线，之后的新提交从 seq=1 开始写 delta，归并后仍是同一原格式。

清单（``package.bin.manifest.json``）只记录已提交瓦片，用于服务重启后按编号读回
以及防止重启后把已写区段当成空闲。未提交租约是短命状态，重启后一律视为过期。
"""

from __future__ import annotations

import hashlib
import hmac
import json
import os
import secrets
import shutil
import signal
import threading
import time
import uuid
from dataclasses import dataclass, replace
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

# 增量登记目录后缀：package.bin + ".manifest.d" -> package.bin.manifest.d/
DELTA_DIR_SUFFIX = ".manifest.d"
DELTA_FORMAT = "tile-packager-delta"
DELTA_VERSION = 1
DELTA_PREFIX = "delta-"
DELTA_SUFFIX = ".delta.json"
QUARANTINE_DIRNAME = "quarantine"


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def iso_z(dt: datetime) -> str:
    """转成带 Z 的 UTC ISO 字符串（毫秒精度）。"""
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def canonical_json_bytes(obj: Any) -> bytes:
    """确定性 canonical JSON（用于增量记录校验和）。"""
    return json.dumps(
        obj, ensure_ascii=False, sort_keys=True, separators=(",", ":")
    ).encode("utf-8")


def fsync_dir(path: Path) -> None:
    try:
        dir_fd = os.open(path, os.O_RDONLY)
        try:
            os.fsync(dir_fd)
        finally:
            os.close(dir_fd)
    except OSError:
        # 某些文件系统不支持目录 fsync；原子 replace 的语义本身仍成立。
        pass


@dataclass(frozen=True)
class TileRecord:
    """已登记瓦片：编号 -> 包内区段。

    ``seq`` 是该片在增量提交日志中的全局单调序号（来自原格式清单的旧瓦片为 0，
    表示“基线清单内、无增量序号”）；会写入清单/增量记录以便核对时点边界。
    ``delta_bytes`` 是本片增量登记文件的逻辑字节数，仅用于响应/观测，不序列化。
    """

    tile_id: str
    reservation_id: str
    offset: int
    length: int
    sha256: str
    committed_at: datetime
    seq: int = 0
    delta_bytes: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "tile_id": self.tile_id,
            "reservation_id": self.reservation_id,
            "offset": self.offset,
            "length": self.length,
            "end": self.offset + self.length,
            "sha256": self.sha256,
            "committed_at": iso_z(self.committed_at),
            "seq": self.seq,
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
    """定长包 + 区段分配器 + 增量登记日志 + 交班归并。线程安全。"""

    def __init__(
        self,
        package_path: str | Path,
        package_size: int,
        default_ttl_seconds: int = 30,
        max_ttl_seconds: int = 3600,
        fsync_writes: bool = False,
        manifest_enabled: bool = True,
        merge_hold_ms: float = 0.0,
        merge_fault_point: str = "",
    ) -> None:
        self.package_path = Path(package_path)
        self.package_size = int(package_size)
        if self.package_size < 1:
            raise ValueError("package_size must be >= 1")
        self.default_ttl_seconds = int(default_ttl_seconds)
        self.max_ttl_seconds = int(max_ttl_seconds)
        self.fsync_writes = bool(fsync_writes)
        self.manifest_enabled = bool(manifest_enabled)
        # 演示/恢复演练用：归并临界区内额外持锁等待毫秒；以及在指定崩溃点 SIGKILL。
        self.merge_hold_ms = max(0.0, float(merge_hold_ms or 0.0))
        self.merge_fault_point = str(merge_fault_point or "")

        self.manifest_path = self.package_path.with_name(
            self.package_path.name + MANIFEST_SUFFIX
        )
        self.delta_dir = self.package_path.with_name(
            self.package_path.name + DELTA_DIR_SUFFIX
        )

        self._lock = threading.RLock()
        self._fd: int | None = None
        # 始终保持为按起点排序、互不相邻（相邻会合并）的最大空闲区间列表。
        self._free: list[tuple[int, int]] = []
        self._reservations: dict[str, Reservation] = {}
        self._tile_index: dict[str, TileRecord] = {}

        # 归并水位：清单已纳入到哪个 delta seq（旧格式清单无此字段时为 0）。
        self._base_seq = 0
        # 下一个待分配的 delta 序号。
        self._next_seq = 1
        # 当前磁盘上有效 delta：seq -> 文件名（仅顶层最终文件）。
        self._delta_files: dict[int, str] = {}
        self._invalid_deltas: list[dict[str, str]] = []
        self._manifest_tile_count = 0
        self._last_merge: dict[str, Any] | None = None
        self._last_delta_bytes = 0

        self._open_package()

    # ------------------------------------------------------------------ 初始化

    def _open_package(self) -> None:
        self.package_path.parent.mkdir(parents=True, exist_ok=True)
        fd = os.open(self.package_path, os.O_RDWR | os.O_CREAT, 0o644)
        self._fd = fd
        st = os.fstat(fd)

        # 上一进程在清单原子替换前崩溃可能留下清单临时文件；它们从不被加载。
        for tmp in self.package_path.parent.glob(self.manifest_path.name + ".tmp.*"):
            try:
                tmp.unlink()
            except OSError:
                pass

        if self.manifest_enabled and self.manifest_path.exists():
            self._load_manifest_locked()
            if st.st_size < self.package_size:
                # 包文件被截断过：按定长配置重新延展（稀疏）。
                os.ftruncate(fd, self.package_size)
            # 清单是基线；再重放清单之后产生的增量。
            self._recover_deltas_locked()
            # 崩溃在“清单已替换、delta 未清理”窗口时，启动即补做清理。
            self._cleanup_deltas_up_to_locked(self._base_seq)
        else:
            # 没有原格式清单（或禁用清单）：把包体初始化为配置的定长。
            os.ftruncate(fd, self.package_size)
            try:
                os.posix_fallocate(fd, 0, self.package_size)
            except OSError:
                # 某些文件系统不支持 fallocate；ftruncate 已生成稀疏定长文件。
                pass
            self._free = [(0, self.package_size)]
            if self.manifest_enabled:
                # 首次启动（清单尚不存在）但 delta 目录可能已有记录
                # （例如崩溃发生在首次归并写清单之前）。
                self._recover_deltas_locked()
                self._cleanup_deltas_up_to_locked(self._base_seq)

        if self.manifest_enabled:
            self._rebuild_layout_locked()

    def _record_from_dict(self, item: dict[str, Any]) -> TileRecord:
        return TileRecord(
            tile_id=str(item["tile_id"]),
            reservation_id=str(item.get("reservation_id", "manifest")),
            offset=int(item["offset"]),
            length=int(item["length"]),
            sha256=str(item.get("sha256", "")),
            committed_at=datetime.fromisoformat(
                str(item["committed_at"]).replace("Z", "+00:00")
            ),
            seq=int(item.get("seq", 0) or 0),
        )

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

        self._base_seq = int(manifest.get("base_seq", 0) or 0)
        seen_tiles: set[str] = set()
        for item in manifest.get("tiles", []):
            tile_id = str(item["tile_id"])
            if tile_id in seen_tiles:
                raise RuntimeError(f"清单中瓦片编号重复: {tile_id}")
            seen_tiles.add(tile_id)
            rec = self._record_from_dict(item)
            if rec.offset < 0 or rec.length <= 0 or rec.offset + rec.length > self.package_size:
                raise RuntimeError(
                    f"清单中瓦片 {tile_id} 区段越界: offset={rec.offset} length={rec.length}"
                )
            self._tile_index[rec.tile_id] = rec
        self._manifest_tile_count = len(self._tile_index)

    def _rebuild_layout_locked(self) -> None:
        """从编号索引重建互不重叠的空闲区间（清单 + delta 合并后的统一布局）。"""
        occupied = sorted(
            ((rec.offset, rec.offset + rec.length, rec.tile_id) for rec in self._tile_index.values()),
            key=lambda x: x[0],
        )
        free_runs: list[tuple[int, int]] = []
        cursor = 0
        for start, end, tile_id in occupied:
            if start < cursor:
                raise RuntimeError(f"已登记瓦片区段重叠: {tile_id}")
            if start > cursor:
                free_runs.append((cursor, start))
            cursor = end
        if cursor > self.package_size:
            raise RuntimeError(f"已登记瓦片区段越界: 末尾 {cursor} > {self.package_size}")
        if cursor < self.package_size:
            free_runs.append((cursor, self.package_size))
        self._free = free_runs

    # --------------------------------------------------------- 增量登记日志

    def _delta_path(self, seq: int) -> Path:
        name = f"{DELTA_PREFIX}{seq:012d}-{uuid.uuid4().hex[:10]}{DELTA_SUFFIX}"
        return self.delta_dir / name

    def _build_delta_envelope(self, rec: TileRecord, seq: int) -> dict[str, Any]:
        record = rec.to_dict()
        record["seq"] = seq
        return {
            "format": DELTA_FORMAT,
            "version": DELTA_VERSION,
            "seq": seq,
            "delta_id": "dl_" + uuid.uuid4().hex,
            "created_at": iso_z(utc_now()),
            "record": record,
            "record_sha256": hashlib.sha256(canonical_json_bytes(record)).hexdigest(),
        }

    def _atomic_write_bytes_locked(self, target: Path, data: bytes) -> None:
        """同目录临时文件 -> fsync -> os.replace -> 目录 fsync 的原子发布。"""
        target.parent.mkdir(parents=True, exist_ok=True)
        tmp_path = target.with_name(
            f"{target.name}.tmp.{os.getpid()}.{uuid.uuid4().hex[:8]}"
        )
        try:
            with open(tmp_path, "wb") as f:
                f.write(data)
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp_path, target)
            fsync_dir(target.parent)
        finally:
            try:
                if tmp_path.exists():
                    tmp_path.unlink()
            except OSError:
                pass

    def _append_delta_locked(self, rec: TileRecord) -> TileRecord:
        """把本片登记写成一个独立增量文件；返回带 delta_bytes 的记录。"""
        if not self.manifest_enabled:
            return rec
        seq = self._next_seq
        envelope = self._build_delta_envelope(rec, seq)
        data = (json.dumps(envelope, ensure_ascii=False, indent=2) + "\n").encode("utf-8")
        path = self._delta_path(seq)
        self._atomic_write_bytes_locked(path, data)
        meta_bytes = len(data)
        record = replace(rec, seq=seq, delta_bytes=meta_bytes)
        self._next_seq = seq + 1
        self._delta_files[seq] = path.name
        self._last_delta_bytes = meta_bytes
        return record

    def _quarantine_delta_locked(self, path: Path, reason: str) -> None:
        qdir = self.delta_dir / QUARANTINE_DIRNAME
        try:
            qdir.mkdir(parents=True, exist_ok=True)
            target = qdir / f"{path.name}.invalid-{int(time.time() * 1000)}"
            os.replace(path, target)
            quarantined = str(target)
        except OSError as exc:
            quarantined = f"隔离失败: {exc}"
        self._invalid_deltas.append(
            {"file": path.name, "reason": reason, "quarantined_to": quarantined}
        )

    def _recover_deltas_locked(self) -> None:
        """重放 delta 目录：只认真正完整、校验通过的最终登记文件。"""
        if not self.delta_dir.exists():
            self._next_seq = max(self._base_seq + 1, 1)
            return

        # 崩溃在“写临时文件”中途留下的 *.tmp.* 永远不是有效登记，直接清理。
        for tmp in self.delta_dir.glob("*.tmp.*"):
            try:
                tmp.unlink()
            except OSError:
                pass

        paths = sorted(
            self.delta_dir.glob(f"{DELTA_PREFIX}*{DELTA_SUFFIX}"),
            key=lambda p: p.name,
        )
        for path in paths:
            try:
                envelope = json.loads(path.read_text(encoding="utf-8"))
                if envelope.get("format") != DELTA_FORMAT:
                    raise ValueError(f"增量格式标识错误: {envelope.get('format')!r}")
                if envelope.get("version") != DELTA_VERSION:
                    raise ValueError(f"不支持的增量版本: {envelope.get('version')!r}")
                seq = int(envelope["seq"])
                rec_dict = envelope["record"]
                expected_digest = str(envelope.get("record_sha256", ""))
                actual_digest = hashlib.sha256(canonical_json_bytes(rec_dict)).hexdigest()
                if not hmac.compare_digest(expected_digest, actual_digest):
                    raise ValueError("记录校验和不匹配（登记可能写了一半或已损坏）")
                rec = self._record_from_dict(rec_dict)
                if rec.seq != seq:
                    raise ValueError(f"序号不一致: envelope={seq} record={rec.seq}")
            except (OSError, json.JSONDecodeError, KeyError, TypeError, ValueError) as exc:
                # 没写完整/损坏的登记绝不生效：隔离后继续恢复其余已确认片。
                self._quarantine_delta_locked(path, f"{type(exc).__name__}: {exc}")
                continue

            existing = self._tile_index.get(rec.tile_id)
            if existing is not None:
                # 该编号已在基线清单中：典型的“清单已替换、delta 未清理”中断窗口。
                if existing.sha256 != rec.sha256 or existing.offset != rec.offset:
                    self._quarantine_delta_locked(
                        path,
                        f"增量与基线清单中同编号 {rec.tile_id} 的区段/校验不一致",
                    )
                    continue
                self._delta_files[seq] = path.name
                continue

            self._tile_index[rec.tile_id] = rec
            self._delta_files[seq] = path.name

        max_seq = max(self._delta_files.keys(), default=0)
        self._next_seq = max(self._base_seq, max_seq) + 1

    def _cleanup_deltas_up_to_locked(self, watermark_seq: int) -> int:
        """删除序号 <= 水位的已纳入 delta 文件，返回删除个数。"""
        removed = 0
        for seq in sorted(self._delta_files):
            if seq > watermark_seq:
                continue
            name = self._delta_files.pop(seq)
            try:
                (self.delta_dir / name).unlink()
                removed += 1
            except OSError:
                # 删除失败不影响清单正确性；下次启动/归并会再次尝试 GC。
                self._delta_files[seq] = name
        if removed:
            fsync_dir(self.delta_dir)
        return removed

    # ------------------------------------------------------------- 交班归并

    def _fault_point(self, point: str) -> None:
        """恢复演练钩子：在指定归并崩溃点以 SIGKILL 硬中断本进程。

        仅当环境/配置显式设置 ``MERGE_FAULT_POINT`` 时触发，常规运行始终为空。
        """
        if self.merge_fault_point and self.merge_fault_point == point:
            os.kill(os.getpid(), signal.SIGKILL)

    def _build_manifest_payload_locked(self, base_seq: int) -> dict[str, Any]:
        return {
            "format": MANIFEST_FORMAT,
            "version": MANIFEST_VERSION,
            "package_size": self.package_size,
            "updated_at": iso_z(utc_now()),
            # 水位：本清单已包含所有 seq <= base_seq 的增量。
            # 原格式读取方会忽略该扩展字段；tiles 内每项额外的 seq 同理。
            "base_seq": base_seq,
            "tiles": [rec.to_dict() for rec in self._tile_index.values()],
        }

    def merge_manifest(self, cleanup: bool = True) -> dict[str, Any]:
        """把当前全部增量在**同一个已提交时点**并回原格式清单。

        整个快照选取 + 清单写入 + 增量清理都在同一把锁内，与提交/申领互斥：
        归并期间到达的提交要么在快照水位之前（其记录已在索引中、进入清单），
        要么在水位之后（新 delta 保留，不进入本次清单）。
        """
        if not self.manifest_enabled:
            raise ServiceError(
                409,
                "MANIFEST_PERSIST_DISABLED",
                "清单持久化已禁用（MANIFEST_ENABLED=0），没有增量登记可归并",
            )

        with self._lock:
            self._sweep_locked()
            started = time.monotonic()
            # 快照时点：当前已分配的最大序号。锁保证此后的提交序号都更大。
            snapshot_seq = self._next_seq - 1
            if self.merge_hold_ms > 0:
                # 演示/压测窗口：持锁等待，放大“归并进行中”的重叠区间。
                time.sleep(self.merge_hold_ms / 1000.0)

            payload = self._build_manifest_payload_locked(base_seq=snapshot_seq)
            data = (json.dumps(payload, ensure_ascii=False, indent=2) + "\n").encode("utf-8")
            tmp_path = self.manifest_path.with_name(
                f"{self.manifest_path.name}.tmp.{os.getpid()}.{uuid.uuid4().hex[:8]}"
            )
            try:
                try:
                    with open(tmp_path, "wb") as f:
                        f.write(data)
                        f.flush()
                        os.fsync(f.fileno())
                    self._fault_point("before_manifest_replace")
                    os.replace(tmp_path, self.manifest_path)
                    fsync_dir(self.manifest_path.parent)
                    self._fault_point("after_manifest_replace_before_cleanup")
                except OSError as exc:
                    raise ServiceError(
                        500,
                        "MANIFEST_MERGE_FAILED",
                        f"归并清单写入失败，增量登记保持不变，可重试归并: {exc}",
                        extra={
                            "manifest_path": str(self.manifest_path),
                            "snapshot_seq": snapshot_seq,
                            "error_type": type(exc).__name__,
                        },
                    ) from exc
            finally:
                try:
                    if tmp_path.exists():
                        tmp_path.unlink()
                except OSError:
                    pass

            # 清单已 durable：推进水位，再清理已纳入的 delta。
            self._base_seq = snapshot_seq
            self._manifest_tile_count = len(self._tile_index)
            incorporated = sum(1 for seq in self._delta_files if seq <= snapshot_seq)
            removed = self._cleanup_deltas_up_to_locked(snapshot_seq) if cleanup else 0
            remaining_seqs = sorted(self._delta_files)

            result = {
                "manifest_path": str(self.manifest_path),
                "manifest_format": MANIFEST_FORMAT,
                "manifest_version": MANIFEST_VERSION,
                "manifest_bytes": len(data),
                "snapshot_seq": snapshot_seq,
                "base_seq": snapshot_seq,
                "manifest_tiles": self._manifest_tile_count,
                "incorporated_delta_count": incorporated,
                "removed_delta_files": removed,
                "cleanup": bool(cleanup),
                "remaining_delta_count": len(remaining_seqs),
                "remaining_delta_seqs": remaining_seqs,
                "merged_at": iso_z(utc_now()),
                "duration_seconds": round(time.monotonic() - started, 4),
            }
            self._last_merge = result
            return result

    def manifest_status(self) -> dict[str, Any]:
        """对外的归并/增量持久化状态（加锁一致快照）。"""
        with self._lock:
            return self.manifest_status_locked()

    def manifest_status_locked(self) -> dict[str, Any]:
        manifest_bytes = None
        manifest_exists = self.manifest_path.exists()
        if manifest_exists:
            try:
                manifest_bytes = self.manifest_path.stat().st_size
            except OSError:
                manifest_bytes = None
        return {
            "persistence_enabled": self.manifest_enabled,
            "persistence_mode": "delta-log+merged-manifest"
            if self.manifest_enabled
            else "memory-only",
            "manifest_path": str(self.manifest_path),
            "manifest_exists": manifest_exists,
            "manifest_bytes": manifest_bytes,
            "manifest_base_seq": self._base_seq,
            "manifest_tile_count": self._manifest_tile_count,
            "delta_dir": str(self.delta_dir),
            "delta_file_count": len(self._delta_files),
            "delta_seqs": sorted(self._delta_files.keys()),
            "next_seq": self._next_seq,
            "last_delta_bytes": self._last_delta_bytes,
            "invalid_delta_records": list(self._invalid_deltas),
            "last_merge": self._last_merge,
        }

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
        """校验凭证并把完整瓦片写到申领偏移，成功后写本片增量登记。

        整个“校验+写入+增量登记”在同一把锁内完成，保证与过期清扫/重领/归并互斥：
        一旦本方法发现租约已过期，绝不会执行任何写操作。增量文件原子发布成功后
        才更新内存索引并返回——因此调用方收到 200 时该片登记已持久化。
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
            # 只持久化本片的增量登记（O(本片记录) 字节，与已登记总数无关）。
            record = self._append_delta_locked(record)

            res.state = COMMITTED
            res.committed = record
            self._tile_index[record.tile_id] = record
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
                "persistence": self.manifest_status_locked(),
                "server_time": iso_z(utc_now()),
            }

    def reset(self) -> dict[str, Any]:
        """演示/测试用：清空全部租约与登记（含增量目录与清单），并把包体归零。

        清零后即使重启进程，也不会再读到任何旧片：清单与 delta 目录都已删除，
        启动时按空包重建布局。
        """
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
            if self.manifest_enabled:
                if self.manifest_path.exists():
                    try:
                        self.manifest_path.unlink()
                    except OSError:
                        pass
                # 清理清单原子替换留下的临时文件。
                for tmp in self.manifest_path.parent.glob(
                    self.manifest_path.name + ".tmp.*"
                ):
                    try:
                        tmp.unlink()
                    except OSError:
                        pass
                # 整个增量目录（含 quarantine 与临时文件）一并清除。
                shutil.rmtree(self.delta_dir, ignore_errors=True)
                self._base_seq = 0
                self._next_seq = 1
                self._delta_files.clear()
                self._invalid_deltas.clear()
                self._manifest_tile_count = 0
                self._last_merge = None
                self._last_delta_bytes = 0
            return self.stats()

    def close(self) -> None:
        with self._lock:
            if self._fd is not None:
                os.close(self._fd)
                self._fd = None
