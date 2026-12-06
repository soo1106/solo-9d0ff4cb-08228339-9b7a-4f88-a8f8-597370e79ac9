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


class HealthResponse(BaseModel):
    status: str
    service: str
    package_path: str
    package_size: int
    free_bytes: int
    largest_free_run: int
    active_reservations: int
    committed_tiles: int
    server_time: str


class ErrorResponse(BaseModel):
    error: str
    message: str
    extra: dict[str, Any] | None = None
