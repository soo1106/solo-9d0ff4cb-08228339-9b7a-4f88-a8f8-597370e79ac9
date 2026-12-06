"""请求/响应模型（仅 HTTP 层使用；核心分配器不依赖 FastAPI）。"""

from __future__ import annotations

from typing import Any

from pydantic import BaseModel, Field


class ClaimRequest(BaseModel):
    tile_id: str | int = Field(
        ...,
        min_length=1,
        max_length=128,
        description="瓦片编号（字符串或整数均可），在包内唯一对应一片瓦片",
        examples=["tile-20261205-0001"],
    )
    size: int = Field(
        ...,
        ge=1,
        description="本次瓦片的精确字节数；服务端据此分配等长连续空段",
        examples=[204800],
    )
    ttl_seconds: int | None = Field(
        default=None,
        ge=1,
        le=86400,
        description="写入凭证有效期（秒）；缺省使用服务端 CLAIM_DEFAULT_TTL_SECONDS",
        examples=[30],
    )


class ClaimResponse(BaseModel):
    reservation_id: str = Field(description="申领占位 ID，提交路径使用")
    tile_id: str
    offset: int = Field(description="包文件内的起始字节偏移（定长包）")
    length: int = Field(description="申领长度，提交字节数必须恰好等于它")
    end: int
    write_token: str = Field(description="限时写入凭证，仅在有效期内有效，仅返回一次")
    credential_header: str = "X-Write-Token"
    write_endpoint: str
    commit_endpoint: str
    expires_at: str = Field(description="凭证/占位到期时间（UTC ISO8601）")
    ttl_seconds: int
    package_size: int
    reused: bool = Field(description="是否为同一 tile_id+size 有效占位的幂等返回")


class CommitJsonRequest(BaseModel):
    write_token: str = Field(..., min_length=1, description="申领时返回的 write_token")
    tile_data_base64: str = Field(
        ...,
        min_length=1,
        description="完整瓦片字节的 base64 编码；解码后长度必须等于申领 length",
    )


class TileResponse(BaseModel):
    tile_id: str
    reservation_id: str
    offset: int
    length: int
    end: int
    sha256: str
    committed_at: str
    data_url: str
    seq: int | None = Field(
        default=None,
        description="增量提交序号（基线原格式清单中的旧瓦片为 0；新提交从 1 递增）",
    )
    registration: str | None = Field(
        default=None,
        description="本次提交的登记落点：delta=只写本片增量文件；列表/查询时为空",
    )
    meta_bytes: int | None = Field(
        default=None,
        description="本次增量登记文件的逻辑字节数（单片元数据写入量，与瓦片总数无关）",
    )


class HealthResponse(BaseModel):
    status: str
    service: str
    package_path: str
    package_size: int
    free_bytes: int
    largest_free_run: int
    active_reservations: int
    committed_tiles: int
    pending_deltas: int = Field(default=0, description="尚未归并进原格式清单的增量登记数")
    manifest_base_seq: int | None = Field(default=None, description="清单已纳入的增量水位")
    server_time: str


class MergeRequest(BaseModel):
    cleanup: bool = Field(
        default=True,
        description="归并成功后是否删除已纳入清单的增量记录（默认 true：随包体交接并清理）",
    )


class MergeResultResponse(BaseModel):
    manifest_path: str
    manifest_format: str
    manifest_version: int
    manifest_bytes: int
    snapshot_seq: int = Field(description="本次交接清单对应的同一个已提交时点水位")
    base_seq: int
    manifest_tiles: int
    incorporated_delta_count: int
    removed_delta_files: int
    cleanup: bool
    remaining_delta_count: int
    remaining_delta_seqs: list[int]
    merged_at: str
    duration_seconds: float


class ManifestStatusResponse(BaseModel):
    persistence_enabled: bool
    persistence_mode: str
    manifest_path: str
    manifest_exists: bool
    manifest_bytes: int | None = None
    manifest_base_seq: int
    manifest_tile_count: int
    delta_dir: str
    delta_file_count: int
    delta_seqs: list[int]
    next_seq: int
    last_delta_bytes: int
    invalid_delta_records: list[dict[str, Any]]
    last_merge: dict[str, Any] | None = None


class ErrorResponse(BaseModel):
    error: str
    message: str
    extra: dict[str, Any] | None = None
