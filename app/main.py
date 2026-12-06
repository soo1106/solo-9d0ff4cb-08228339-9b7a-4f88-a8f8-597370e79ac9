"""FastAPI 应用：航测切片瓦片 -> 同一定长离线包的本地打包 API。

启动：
    uvicorn app.main:app --host 0.0.0.0 --port 8000
文档：
    http://127.0.0.1:8000/docs
"""

from __future__ import annotations

import base64
import binascii
import logging
import threading
from contextlib import asynccontextmanager
from pathlib import Path
from urllib.parse import quote

from fastapi import FastAPI, Header, Request
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import HTMLResponse, JSONResponse, Response
from fastapi.encoders import jsonable_encoder
from starlette.concurrency import run_in_threadpool

from . import __version__
from .allocator import PackageStore, TileRecord, iso_z
from .config import Settings
from .errors import ServiceError
from .schemas import (
    ClaimRequest,
    ClaimResponse,
    CommitJsonRequest,
    HealthResponse,
    ManifestStatusResponse,
    MergeRequest,
    MergeResultResponse,
    TileResponse,
)

logger = logging.getLogger("tile-packager")

TAG_CLAIM = "claims 申领与限时凭证"
TAG_TILES = "tiles 登记与按编号读回"
TAG_HANDOVER = "handover 增量登记与交班归并"
TAG_OPS = "ops 运维/观测"
TAG_META = "meta 健康与文档"

ROOT_HTML = """<!doctype html>
<html lang="zh-CN">
<head>
<meta charset="utf-8"/>
<meta name="viewport" content="width=device-width, initial-scale=1"/>
<title>航测切片定长离线包 · 增量登记与交班归并 API</title>
<style>
  :root { color-scheme: light; }
  body { font-family: -apple-system, "Segoe UI", "Noto Sans CJK SC", "Microsoft YaHei", sans-serif;
         margin: 0; background: #0f172a; color: #e2e8f0; line-height: 1.6; }
  main { max-width: 960px; margin: 0 auto; padding: 48px 24px 80px; }
  h1 { font-size: 28px; margin: 0 0 8px; }
  h2 { margin-top: 40px; }
  .sub { color: #94a3b8; margin-bottom: 32px; }
  .grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(240px, 1fr)); gap: 16px; }
  .card { background: #1e293b; border: 1px solid #334155; border-radius: 12px; padding: 20px;
          text-decoration: none; color: inherit; display: block; transition: border-color .15s, transform .15s; }
  .card:hover { border-color: #38bdf8; transform: translateY(-2px); }
  .card h2 { font-size: 17px; margin: 0 0 6px; color: #7dd3fc; }
  .card p { margin: 0; color: #cbd5e1; font-size: 14px; }
  ol.flow { background: #1e293b; border: 1px solid #334155; border-radius: 12px; padding: 20px 20px 20px 40px; }
  ol.flow li { margin: 6px 0; }
  code { background: #0b1220; border: 1px solid #334155; border-radius: 5px; padding: 1px 6px;
         font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace; font-size: 13px; }
  pre { background: #0b1220; border: 1px solid #334155; border-radius: 12px; padding: 16px; overflow-x: auto;
        font-size: 13px; }
  .ok { color: #4ade80; }
  .tag { display: inline-block; font-size: 12px; color: #0b1220; background: #7dd3fc; border-radius: 999px;
         padding: 1px 10px; margin-left: 8px; vertical-align: middle; }
</style>
</head>
<body>
<main>
  <h1>航测切片 · 定长离线包打包 API <span class="tag">增量登记 · 单点归并</span></h1>
  <div class="sub">多个切片进程凭 <code>tile_id</code> + <code>size</code> 申领互不重叠的连续空段，
    获得文件偏移与限时写入凭证；<b>每交一片只写本片的增量登记</b>
    （<code>package.bin.manifest.d/delta-&lt;seq&gt;-*.json</code>，写入量不随瓦片总数增长），
    写满完整片后即可按编号读回。交班时调用归并接口，把增量在<b>同一个已提交时点</b>并回
    原格式清单 <code>package.bin.manifest.json</code>，与包体 <code>package.bin</code> 一起交接，
    并清理已纳入的增量记录。</div>
  <div class="grid">
    <a class="card" href="/docs"><h2>Swagger /docs</h2><p>交互式演示：申领 → 带凭证写入（只产生本片增量）→ 归并 → 按编号读回</p></a>
    <a class="card" href="/redoc"><h2>ReDoc /redoc</h2><p>只读的接口说明书</p></a>
    <a class="card" href="/openapi.json"><h2>OpenAPI JSON</h2><p>机器可读的接口契约</p></a>
    <a class="card" href="/api/v1/manifest/status"><h2>归并状态</h2><p>清单水位 base_seq、待归并增量序号、损坏记录隔离情况</p></a>
    <a class="card" href="/healthz"><h2>/healthz</h2><p>包大小、空闲量、最大连续空段、租约、瓦片与待归并增量数</p></a>
    <a class="card" href="/api/v1/stats"><h2>/api/v1/stats</h2><p>空闲区间、全部租约、已登记瓦片与持久化状态全景</p></a>
  </div>
  <h2>最小流程（提交 → 增量登记 → 交班归并）</h2>
  <ol class="flow">
    <li><code>POST /api/v1/claims</code>，body：<code>{"tile_id":"tile-0001","size":204800,"ttl_seconds":30}</code>
      → 得到 <code>offset</code>、<code>reservation_id</code>、<code>write_token</code>、<code>expires_at</code>。</li>
    <li><code>PUT /api/v1/claims/{reservation_id}/write</code>，请求头 <code>X-Write-Token: &lt;write_token&gt;</code>，
      body 为恰好 <code>size</code> 字节的瓦片原始数据。成功响应含 <code>seq</code> 与 <code>meta_bytes</code>；
      服务端仅原子写入本片的 delta 文件，<b>不重写整份清单</b>。</li>
    <li><code>GET /api/v1/tiles/tile-0001/data</code> 按编号读回；<code>GET /api/v1/tiles/tile-0001</code> 看元数据与 SHA-256。</li>
    <li>交班时 <code>POST /api/v1/manifest/merge</code>（可带 <code>{"cleanup":true}</code>）：
      返回 <code>snapshot_seq</code> —— 交接清单严格对应这一个已提交时点；
      清单写成原格式 <code>package.bin.manifest.json</code>（带 <code>base_seq</code> 水位扩展），
      已纳入的 delta 文件被删除；归并期间新提交的片若序号晚于水位，会保留为增量，不丢、可再归并。</li>
    <li>把 <code>package.bin</code> 与 <code>package.bin.manifest.json</code> 随包交接即可；
      对方用本服务启动会直接加载原格式清单（旧包也兼容）。中断/崩溃后重启会重放全部完整增量，
      写了一半的登记不生效；<code>POST /api/v1/admin/reset</code> 清零清单与增量后重启，读不到任何旧片。</li>
    <li>占位到期未提交会释放并可被重领；旧凭证的迟到提交返回 <code>409 RESERVATION_EXPIRED</code>，不会写入重领区段。</li>
  </ol>
  <pre># 1) 申领
curl -sS -X POST http://127.0.0.1:8000/api/v1/claims \\
  -H 'Content-Type: application/json' \\
  -d '{"tile_id":"tile-0001","size":204800}'

# 2) 写满完整片（只落本片增量登记）
curl -sS -X PUT http://127.0.0.1:8000/api/v1/claims/&lt;reservation_id&gt;/write \\
  -H 'X-Write-Token: &lt;write_token&gt;' --data-binary @tile-0001.bin

# 3) 交班：增量并回原格式清单并清理已纳入记录
curl -sS -X POST http://127.0.0.1:8000/api/v1/manifest/merge \\
  -H 'Content-Type: application/json' -d '{"cleanup":true}'

# 4) 按编号读回 / 查看归并水位
curl -sS http://127.0.0.1:8000/api/v1/tiles/tile-0001/data -o tile-0001.read.bin
curl -sS http://127.0.0.1:8000/api/v1/manifest/status</pre>
  <p class="ok">服务版本 v""" + __version__ + """ · 单片提交只写本片增量；归并产出同一提交时点的原格式清单，随包体交接。</p>
</main>
</body>
</html>
"""


def _tile_response(rec: TileRecord) -> TileResponse:
    data = rec.to_dict()
    return TileResponse(
        **data,
        data_url=f"/api/v1/tiles/{quote(rec.tile_id, safe='')}/data",
        registration="delta" if rec.seq > 0 else None,
        meta_bytes=rec.delta_bytes or None,
    )


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or Settings.from_env()
    store = PackageStore(
        package_path=settings.package_path,
        package_size=settings.package_size,
        default_ttl_seconds=settings.default_ttl_seconds,
        max_ttl_seconds=settings.max_ttl_seconds,
        fsync_writes=settings.fsync_writes,
        manifest_enabled=settings.manifest_enabled,
        merge_hold_ms=settings.merge_hold_ms,
        merge_fault_point=settings.merge_fault_point,
    )

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        stop_event = threading.Event()

        def _reap_loop() -> None:
            interval = max(0.05, settings.reap_interval_seconds)
            while not stop_event.wait(interval):
                try:
                    expired = store.sweep_expired()
                    if expired:
                        logger.info(
                            "reaper 清扫 %d 个到期占位: %s",
                            len(expired),
                            [r.reservation_id for r in expired],
                        )
                except Exception:  # noqa: BLE001 - 巡检线程不能退出
                    logger.exception("lease reaper sweep failed")

        reaper = threading.Thread(target=_reap_loop, name="lease-reaper", daemon=True)
        reaper.start()
        logger.info(
            "tile-packager %s 启动: package=%s size=%d bytes ttl=%ss(默认) reset=%s",
            __version__,
            settings.package_path,
            settings.package_size,
            settings.default_ttl_seconds,
            settings.enable_admin_reset,
        )
        try:
            yield
        finally:
            stop_event.set()
            reaper.join(timeout=2)
            store.close()
            logger.info("tile-packager 已关闭")

    app = FastAPI(
        title="航测切片定长离线包打包 API",
        version=__version__,
        description=(
            "航测切片进程把瓦片写入同一个**定长离线包**的本地打包服务。\n\n"
            "核心契约：\n"
            "1. `POST /api/v1/claims` 凭瓦片编号与字节数申领连续空段，返回文件偏移与限时写入凭证；\n"
            "2. 多进程可并发占段，分配器加锁保证区段互不重叠；\n"
            "3. `PUT /api/v1/claims/{id}/write` 凭凭证按申领长度写完整片后，**只写本片的增量登记** "
            "（`package.bin.manifest.d/delta-<seq>-*.json`），元数据写入量不随已登记瓦片数增长；\n"
            "4. 占位到期未提交即释放，可重领；旧凭证的迟到提交返回 409 且绝不写入重领区段；\n"
            "5. 总量够但无足够长连续段时返回 409 与 `largest_free_run`；\n"
            "6. 交班时 `POST /api/v1/manifest/merge` 把增量在**同一个已提交时点**并回原格式清单 "
            "`package.bin.manifest.json`（含 `base_seq` 水位），随包体交接并清理已纳入的 delta；"
            "归并期间的新提交按序号边界保留为增量，不丢片；\n"
            "7. 重启自动重放完整增量；写一半的登记不生效；已有原格式清单的包可直接启动；"
            "`/api/v1/admin/reset` 清零清单与增量后重启读不到旧片。\n\n"
            "机器写入推荐原始字节端点；`/commit` JSON+base64 端点便于在本页直接调试。"
        ),
        lifespan=lifespan,
    )
    app.state.settings = settings
    app.state.store = store

    app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_credentials=False,
        allow_methods=["*"],
        allow_headers=["*"],
    )

    @app.exception_handler(ServiceError)
    async def _service_error_handler(_request: Request, exc: ServiceError) -> JSONResponse:
        return JSONResponse(status_code=exc.status_code, content=exc.to_body())

    @app.exception_handler(RequestValidationError)
    async def _validation_error_handler(
        _request: Request, exc: RequestValidationError
    ) -> JSONResponse:
        return JSONResponse(
            status_code=422,
            content={
                "error": "VALIDATION_ERROR",
                "message": "请求参数校验失败",
                "details": jsonable_encoder(exc.errors()),
            },
        )

    @app.exception_handler(Exception)
    async def _unhandled_error_handler(_request: Request, exc: Exception) -> JSONResponse:
        logger.exception("unhandled error: %s", exc)
        return JSONResponse(
            status_code=500,
            content={"error": "INTERNAL_ERROR", "message": "服务内部错误，请查看服务日志"},
        )

    # ------------------------------------------------------------- 元信息

    @app.get("/", include_in_schema=False)
    def root() -> HTMLResponse:
        return HTMLResponse(ROOT_HTML)

    @app.get(
        "/healthz",
        response_model=HealthResponse,
        tags=[TAG_META],
        summary="健康检查与容量概览",
    )
    def healthz() -> HealthResponse:
        s = store.stats()
        persistence = s.get("persistence", {})
        return HealthResponse(
            status="ok",
            service="tile-packager",
            package_path=s["package_path"],
            package_size=s["package_size"],
            free_bytes=s["free_bytes"],
            largest_free_run=s["largest_free_run"],
            active_reservations=s["active_reservations"],
            committed_tiles=s["committed_tiles"],
            pending_deltas=persistence.get("delta_file_count", 0),
            manifest_base_seq=persistence.get("manifest_base_seq"),
            server_time=s["server_time"],
        )

    @app.get("/api/v1/version", tags=[TAG_META], summary="服务版本")
    def version() -> dict[str, str]:
        return {"service": "tile-packager", "version": __version__}

    @app.get(
        "/api/v1/stats",
        tags=[TAG_OPS],
        summary="分配器全景：空闲连续段、租约状态、已登记瓦片",
    )
    def stats() -> dict:
        return store.stats()

    # ------------------------------------------------------------- 申领

    @app.post(
        "/api/v1/claims",
        response_model=ClaimResponse,
        status_code=201,
        tags=[TAG_CLAIM],
        summary="凭瓦片编号 + 字节数申领连续空段（主端点）",
        responses={
            409: {"description": "瓦片已登记 / 同编号占位长度冲突 / 无足够长连续空段（含 largest_free_run）"},
            413: {"description": "申领长度超过定长包大小"},
            422: {"description": "参数非法"},
        },
    )
    @app.post(
        "/api/v1/segments/claim",
        response_model=ClaimResponse,
        status_code=201,
        tags=[TAG_CLAIM],
        summary="申领连续空段（别名 /api/v1/segments/claim）",
    )
    @app.post(
        "/api/v1/claim",
        response_model=ClaimResponse,
        status_code=201,
        tags=[TAG_CLAIM],
        summary="申领连续空段（短别名 /api/v1/claim）",
    )
    def create_claim(payload: ClaimRequest) -> ClaimResponse:
        result = store.claim(payload.tile_id, payload.size, payload.ttl_seconds)
        r = result.reservation
        return ClaimResponse(
            reservation_id=r.reservation_id,
            tile_id=r.tile_id,
            offset=r.offset,
            length=r.length,
            end=r.offset + r.length,
            write_token=r.write_token,
            write_endpoint=f"/api/v1/claims/{r.reservation_id}/write",
            commit_endpoint=f"/api/v1/claims/{r.reservation_id}/commit",
            expires_at=iso_z(r.expires_at),
            ttl_seconds=r.ttl_seconds,
            package_size=settings.package_size,
            reused=result.reused,
        )

    # ------------------------------------------------------------- 写入/提交

    @app.put(
        "/api/v1/claims/{reservation_id}/write",
        response_model=TileResponse,
        tags=[TAG_CLAIM],
        operation_id="write_tile_raw_put",
        summary="凭限时凭证写入完整瓦片（原始字节，机器主路径 PUT）",
        openapi_extra={
            "requestBody": {
                "required": True,
                "content": {
                    "application/octet-stream": {
                        "schema": {"type": "string", "format": "binary"},
                        "description": "恰好等于申领 length 字节的完整瓦片",
                    }
                },
            }
        },
        responses={
            200: {"model": TileResponse, "description": "写满并登记成功（重复相同提交幂等）"},
            401: {"description": "缺少或错误的写入凭证"},
            404: {"description": "申领不存在"},
            409: {"description": "占位已过期（迟到提交被拒）/ 已用不同内容提交"},
            422: {"description": "写入长度与申领长度不一致"},
        },
    )
    @app.post(
        "/api/v1/claims/{reservation_id}/write",
        response_model=TileResponse,
        tags=[TAG_CLAIM],
        operation_id="write_tile_raw_post",
        summary="凭限时凭证写入完整瓦片（POST 等价路径，原始字节）",
        openapi_extra={
            "requestBody": {
                "required": True,
                "content": {
                    "application/octet-stream": {
                        "schema": {"type": "string", "format": "binary"},
                        "description": "恰好等于申领 length 字节的完整瓦片",
                    }
                },
            }
        },
        responses={
            200: {"model": TileResponse, "description": "写满并登记成功（重复相同提交幂等）"},
            401: {"description": "缺少或错误的写入凭证"},
            404: {"description": "申领不存在"},
            409: {"description": "占位已过期（迟到提交被拒）/ 已用不同内容提交"},
            422: {"description": "写入长度与申领长度不一致"},
        },
    )
    async def write_tile_raw(
        reservation_id: str,
        request: Request,
        x_write_token: str | None = Header(default=None, alias="X-Write-Token"),
        authorization: str | None = Header(default=None),
    ) -> TileResponse:
        token = x_write_token
        if not token and authorization:
            scheme, _, credential = authorization.partition(" ")
            if scheme.lower() == "bearer" and credential.strip():
                token = credential.strip()
        if not token:
            raise ServiceError(
                401,
                "MISSING_WRITE_CREDENTIAL",
                "缺少写入凭证：请在请求头携带 X-Write-Token: <write_token> "
                "（或 Authorization: Bearer <write_token>）",
            )
        data = await request.body()
        record = await run_in_threadpool(store.commit, reservation_id, token, data)
        return _tile_response(record)

    @app.post(
        "/api/v1/claims/{reservation_id}/commit",
        response_model=TileResponse,
        tags=[TAG_CLAIM],
        summary="提交瓦片（JSON + base64，便于 /docs 直接调试）",
        responses={
            200: {"model": TileResponse},
            400: {"description": "base64 非法"},
            401: {"description": "凭证错误"},
            409: {"description": "已过期 / 重复提交内容冲突"},
            422: {"description": "长度不一致"},
        },
    )
    @app.post(
        "/api/v1/segments/{reservation_id}/commit",
        response_model=TileResponse,
        tags=[TAG_CLAIM],
        summary="提交瓦片（别名 /api/v1/segments/{id}/commit）",
    )
    async def commit_tile_json(
        reservation_id: str, payload: CommitJsonRequest
    ) -> TileResponse:
        try:
            data = base64.b64decode(payload.tile_data_base64, validate=True)
        except (binascii.Error, ValueError) as exc:
            raise ServiceError(400, "BAD_BASE64", f"tile_data_base64 不是合法 base64：{exc}") from exc
        record = await run_in_threadpool(
            store.commit, reservation_id, payload.write_token, data
        )
        return _tile_response(record)

    # ------------------------------------------------------------- 读回

    @app.get(
        "/api/v1/tiles",
        response_model=list[TileResponse],
        tags=[TAG_TILES],
        summary="列出所有已完整写入并登记的瓦片",
    )
    def list_tiles() -> list[TileResponse]:
        return [_tile_response(rec) for rec in store.list_tiles()]

    @app.get(
        "/api/v1/tiles/{tile_id}",
        response_model=TileResponse,
        tags=[TAG_TILES],
        summary="按瓦片编号查询登记元数据（偏移/长度/SHA-256）",
        responses={404: {"description": "编号未登记（未申领成功、未写满或已过期）"}},
    )
    def get_tile_metadata(tile_id: str) -> TileResponse:
        return _tile_response(store.get_tile(tile_id))

    @app.get(
        "/api/v1/tiles/{tile_id}/data",
        tags=[TAG_TILES],
        summary="按瓦片编号读回原始字节（直接从定长包对应偏移 pread）",
        responses={
            200: {
                "content": {"application/octet-stream": {"schema": {"type": "string", "format": "binary"}}},
                "description": "瓦片原始字节；响应头 X-SHA256 可校验",
            },
            404: {"description": "编号未登记"},
        },
    )
    def get_tile_data(tile_id: str) -> Response:
        rec, data = store.read_tile_bytes(tile_id)
        return Response(
            content=data,
            media_type="application/octet-stream",
            headers={
                "Content-Length": str(len(data)),
                "X-Tile-Id": rec.tile_id,
                "X-SHA256": rec.sha256,
                "Cache-Control": "no-store",
            },
        )

    @app.get(
        "/api/v1/manifest/status",
        response_model=ManifestStatusResponse,
        tags=[TAG_HANDOVER],
        summary="增量登记/归并持久化状态：清单水位、待归并序号、损坏记录",
    )
    def manifest_status() -> ManifestStatusResponse:
        return ManifestStatusResponse(**store.manifest_status())

    @app.post(
        "/api/v1/manifest/merge",
        response_model=MergeResultResponse,
        tags=[TAG_HANDOVER],
        summary="交班归并：把本片增量在同一个已提交时点并回原格式清单并清理已纳入记录",
        responses={
            200: {"model": MergeResultResponse, "description": "归并成功；清单对应 snapshot_seq 时点"},
            409: {"description": "清单持久化已禁用（MANIFEST_ENABLED=0）"},
            500: {"description": "清单写入失败（增量保留，可重试）MANIFEST_MERGE_FAILED"},
        },
    )
    @app.post(
        "/api/v1/handover/merge",
        response_model=MergeResultResponse,
        tags=[TAG_HANDOVER],
        summary="交班归并别名 /api/v1/handover/merge（行为与 /api/v1/manifest/merge 相同）",
    )
    def merge_manifest(payload: MergeRequest | None = None) -> MergeResultResponse:
        cleanup = True if payload is None else payload.cleanup
        result = store.merge_manifest(cleanup=cleanup)
        return MergeResultResponse(**result)

    # ------------------------------------------------------------- 运维

    @app.post(
        "/api/v1/admin/sweep",
        tags=[TAG_OPS],
        summary="立即清扫到期占位并返回被释放的租约",
    )
    def admin_sweep() -> dict:
        expired = store.sweep_expired()
        return {
            "expired_count": len(expired),
            "expired": [r.public_dict() for r in expired],
            "stats": store.stats(),
        }

    @app.post(
        "/api/v1/admin/reset",
        tags=[TAG_OPS],
        summary="清空全部租约/登记、删除清单与增量目录并把包体归零（演示与测试用，需 ENABLE_ADMIN_RESET=1）",
        responses={403: {"description": "重置开关未启用"}},
    )
    def admin_reset() -> dict:
        if not settings.enable_admin_reset:
            raise ServiceError(
                403,
                "ADMIN_RESET_DISABLED",
                "管理重置端点未启用；以 ENABLE_ADMIN_RESET=1 启动服务后可用",
            )
        return store.reset()

    return app


# 供 `uvicorn app.main:app` 使用；配置来自环境变量。
settings = Settings.from_env()
app = create_app(settings)
