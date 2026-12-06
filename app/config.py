"""运行配置（全部可由环境变量覆盖，Docker Compose 也通过这里注入）。"""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


def _env_int(name: str, default: int, minimum: int | None = None) -> int:
    raw = os.getenv(name)
    if raw is None or raw.strip() == "":
        value = default
    else:
        try:
            value = int(raw.strip())
        except ValueError as exc:
            raise ValueError(f"环境变量 {name}={raw!r} 不是整数") from exc
    if minimum is not None and value < minimum:
        raise ValueError(f"环境变量 {name}={value} 必须 >= {minimum}")
    return value


def _env_bool(name: str, default: bool = False) -> bool:
    raw = os.getenv(name)
    if raw is None or raw.strip() == "":
        return default
    return raw.strip().lower() in ("1", "true", "yes", "on")


def _env_float(name: str, default: float, minimum: float | None = None) -> float:
    raw = os.getenv(name)
    if raw is None or raw.strip() == "":
        value = default
    else:
        try:
            value = float(raw.strip())
        except ValueError as exc:
            raise ValueError(f"环境变量 {name}={raw!r} 不是数字") from exc
    if minimum is not None and value < minimum:
        raise ValueError(f"环境变量 {name}={value} 必须 >= {minimum}")
    return value


@dataclass(frozen=True)
class Settings:
    package_path: Path
    package_size: int
    default_ttl_seconds: int
    max_ttl_seconds: int
    reap_interval_seconds: float
    fsync_writes: bool
    manifest_enabled: bool
    enable_admin_reset: bool
    merge_hold_ms: float = 0.0
    merge_fault_point: str = ""
    host: str = "0.0.0.0"
    port: int = 8000

    @classmethod
    def from_env(cls) -> "Settings":
        # 默认相对路径 data/：本地 `uvicorn app.main:app` 直接可用；
        # Docker Compose 显式注入 PACKAGE_PATH=/data/package.bin 并挂载卷。
        data_dir = Path(os.getenv("PACKAGE_DATA_DIR", "data"))
        package_path = Path(os.getenv("PACKAGE_PATH", str(data_dir / "package.bin")))
        return cls(
            package_path=package_path,
            package_size=_env_int("PACKAGE_SIZE", 64 * 1024 * 1024, minimum=1),
            default_ttl_seconds=_env_int("CLAIM_DEFAULT_TTL_SECONDS", 30, minimum=1),
            max_ttl_seconds=_env_int("CLAIM_MAX_TTL_SECONDS", 3600, minimum=1),
            reap_interval_seconds=float(os.getenv("REAP_INTERVAL_SECONDS", "1.0")),
            fsync_writes=_env_bool("PACKAGE_FSYNC", False),
            manifest_enabled=_env_bool("MANIFEST_ENABLED", True),
            enable_admin_reset=_env_bool("ENABLE_ADMIN_RESET", False),
            merge_hold_ms=_env_float("MERGE_HOLD_MS", 0.0, minimum=0.0),
            merge_fault_point=os.getenv("MERGE_FAULT_POINT", "").strip(),
            host=os.getenv("HOST", "0.0.0.0"),
            port=_env_int("PORT", 8000, minimum=1),
        )
