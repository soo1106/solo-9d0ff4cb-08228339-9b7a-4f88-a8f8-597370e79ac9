# 航测切片 · 定长离线包打包 API

航测切片进程把瓦片写入**同一个定长离线包文件**的本地 FastAPI 服务。
进程凭「瓦片编号 + 字节数」申领一段**连续空段**，拿到**文件偏移**和**限时写入凭证**；
多个进程可以并发占位、区段互不重叠；只有按申领长度写满完整片并通过凭证校验后，
瓦片才会登记并开放按编号读回。占位到期未提交即释放、可被重领，旧凭证的迟到提交
会被拒绝且绝不可能写入重领后的区段。

- 交互文档：服务启动后打开 <http://127.0.0.1:8000/docs>（Swagger UI）
- 接口契约：<http://127.0.0.1:8000/openapi.json>
- 健康/容量：<http://127.0.0.1:8000/healthz>，全量分配状态：<http://127.0.0.1:8000/api/v1/stats>

## 快速开始（Docker Compose，推荐）

```bash
docker compose up --build
# 浏览器打开 http://127.0.0.1:8000/docs
```

- 定长包固定为容器内 `/data/package.bin`（默认 `PACKAGE_SIZE=67108864` = 64 MiB），
  通过绑定挂载持久化到宿主 `./data/`；同名 `package.bin.manifest.json` 是已登记瓦片清单。
- 首次启动自动创建定长包（稀疏文件，表观长度即定长）。改 `PACKAGE_SIZE` 请使用空的新数据目录，
  否则清单会因包大小不一致而拒绝启动（避免静默错配）。
- 想在宿主直接跑实测脚本：

```bash
python3 scripts/verify_e2e.py \
  --base-url http://127.0.0.1:8000 \
  --package-file data/package.bin \
  --out e2e-result.json
```

脚本只用 Python 标准库，覆盖 24 线程并发占段/写入、真实 2 秒过期重领与迟到提交围栏、
碎片 `largest_free_run`、凭证/长度/幂等等 46 项检查。

## 无 Docker 的本地运行

```bash
python3 -m pip install -r requirements.txt          # 运行依赖
# 方式一：一键起服务 + 跑实测（脚本会自行启停 uvicorn）
bash scripts/local_demo.sh
# 方式二：手动起服务
PACKAGE_PATH=./.localrun/data/package.bin ENABLE_ADMIN_RESET=1 \
  python3 -m uvicorn app.main:app --host 127.0.0.1 --port 8000
python3 scripts/verify_e2e.py --package-file ./.localrun/data/package.bin
# 单元/接口测试
python3 -m pip install -r requirements-dev.txt
python3 -m pytest tests -q
```

## API 契约（v1）

| 方法与路径 | 作用 |
| --- | --- |
| `POST /api/v1/claims` | 申领连续空段。Body：`{"tile_id": "t-0001", "size": 204800, "ttl_seconds": 30}`（`ttl_seconds` 可缺省）。返回 `201`：`reservation_id`、`offset`、`length`、`end`、`write_token`、`expires_at`、`write_endpoint` |
| `POST /api/v1/segments/claim`、`POST /api/v1/claim` | 申领别名，行为完全相同 |
| `PUT /api/v1/claims/{reservation_id}/write` | 机器主写入路径：请求头 `X-Write-Token: <write_token>`（也接受 `Authorization: Bearer <token>`），Body 为**恰好 `length` 字节**的瓦片原始字节；`POST` 同路径等价 |
| `POST /api/v1/claims/{reservation_id}/commit` | 便于 /docs 调试的 JSON 提交：`{"write_token": "...", "tile_data_base64": "..."}`；别名 `POST /api/v1/segments/{reservation_id}/commit` |
| `GET /api/v1/tiles/{tile_id}` | 按编号查登记元数据（偏移、长度、SHA-256、提交时间、`data_url`） |
| `GET /api/v1/tiles/{tile_id}/data` | 按编号读回原始字节（直接 `pread` 包文件对应偏移），响应头含 `X-SHA256` |
| `GET /api/v1/tiles` | 已登记瓦片列表 |
| `GET /api/v1/stats` | 空闲连续段、全部租约状态、已登记瓦片（观测/排障） |
| `POST /api/v1/admin/sweep` | 立即清扫到期占位 |
| `POST /api/v1/admin/reset` | 清空租约/登记并归零包体（需 `ENABLE_ADMIN_RESET=1`，演示/测试用） |
| `GET /healthz`、`GET /api/v1/version`、`GET /openapi.json`、`/docs`、`/redoc` | 健康、版本、契约与文档 |

### 典型流程（curl）

```bash
# 1) 申领：凭编号 + 字节数换偏移与凭证
curl -sS -X POST http://127.0.0.1:8000/api/v1/claims \
  -H 'Content-Type: application/json' \
  -d '{"tile_id":"tile-0001","size":204800,"ttl_seconds":30}'
# => {"reservation_id":"rsv_...","offset":0,"length":204800,
#     "write_token":"wt_...","expires_at":"2026-12-05T22:30:00.000Z", ...}

# 2) 写满完整片（字节数必须恰好等于 length）
curl -sS -X PUT http://127.0.0.1:8000/api/v1/claims/rsv_xxxx/write \
  -H 'X-Write-Token: wt_xxxx' --data-binary @tile-0001.bin
# => 200 {"tile_id":"tile-0001","offset":0,"length":204800,"sha256":"..."}

# 3) 按编号读回
curl -sS http://127.0.0.1:8000/api/v1/tiles/tile-0001/data -o tile-0001.read.bin
sha256sum tile-0001.bin tile-0001.read.bin
```

### 错误码

| HTTP | `error` | 含义 |
| --- | --- | --- |
| 400 | `BAD_BASE64` / `INVALID_BODY` | JSON 提交的 base64 非法 / 写入体不是字节 |
| 401 | `MISSING_WRITE_CREDENTIAL` / `INVALID_WRITE_CREDENTIAL` | 缺少或不匹配限时凭证（恒定时间比较） |
| 404 | `RESERVATION_NOT_FOUND` / `TILE_NOT_FOUND` | 申领不存在（含重启后未持久化的租约）/ 瓦片未登记 |
| 409 | `NO_CONTIGUOUS_FREE_SEGMENT` | **总余量够但没有足够长连续空段**；响应含 `requested_size`、`total_free_bytes`、`largest_free_run`、`free_runs` |
| 409 | `TILE_ALREADY_REGISTERED` | 同一瓦片编号已完整登记 |
| 409 | `TILE_RESERVATION_SIZE_MISMATCH` | 同编号有有效占位但长度不同 |
| 409 | `RESERVATION_EXPIRED` | 占位到期；旧凭证迟到提交被拒（不会写入重领区段） |
| 409 | `RESERVATION_COMMITTED` | 已提交且重复内容不一致（同字节重放幂等返回 200） |
| 413 | `SIZE_EXCEEDS_PACKAGE` | 申领长度超过定长包本身 |
| 422 | `VALIDATION_ERROR` / `INVALID_SIZE` / `INVALID_TTL` / `LENGTH_MISMATCH` / `TTL_TOO_LARGE` | 参数或写入长度不符（长度不符时**不写任何字节**） |
| 403 | `ADMIN_RESET_DISABLED` | 未开启重置开关 |

## 并发与一致性模型

- `PackageStore` 用一把 `threading.RLock` 把「清扫过期 → first-fit 分配/释放 → 凭证校验 →
  长度校验 → `os.pwrite` 落盘 → 登记 → 清单原子替换」串成临界区；FastAPI 的同步端点跑在
  线程池，原始字节端点读完请求体后把提交放入线程池执行，因此多进程/多线程并发请求
  得到的区段严格不重叠，过期与重领/迟到提交之间也不存在竞态窗口。
- TTL 用 `time.monotonic()` 截止时间；后台守护线程按 `REAP_INTERVAL_SECONDS` 巡检，
  每次申领/提交/统计也会顺手清扫，所以到期判定不依赖后台线程准时。
- 清单只持久化**已提交瓦片**（临时文件 + `os.replace` 原子落盘 + 目录 fsync）。
  重启后按清单重建占用布局与编号索引；未提交租约视为过期，其区段回到空闲池，
  客户端用旧凭证提交会得到 `RESERVATION_NOT_FOUND`/`RESERVATION_EXPIRED`，重新申领即可。
- 同一 `tile_id + size` 的有效占位重复申领幂等返回原凭证（便于进程重试）；
  同一凭证同字节重复提交幂等返回原登记。

## 配置项（环境变量）

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `PACKAGE_PATH` | `data/package.bin` | 定长包文件路径（Compose 中为 `/data/package.bin`） |
| `PACKAGE_SIZE` | `67108864`（64 MiB） | 定长包字节数 |
| `PACKAGE_DATA_DIR` | `data` | 未显式设置 `PACKAGE_PATH` 时的数据目录 |
| `CLAIM_DEFAULT_TTL_SECONDS` | `30` | 申领缺省凭证有效期 |
| `CLAIM_MAX_TTL_SECONDS` | `3600` | 单次 `ttl_seconds` 上限 |
| `REAP_INTERVAL_SECONDS` | `1` | 后台过期巡检间隔 |
| `PACKAGE_FSYNC` | `0` | 提交后是否 `fsync` 包文件 |
| `MANIFEST_ENABLED` | `1` | 是否启用已登记瓦片清单持久化 |
| `ENABLE_ADMIN_RESET` | `0` | 是否开放 `/api/v1/admin/reset`（Compose 置 `1`） |
| `HOST` / `PORT` | `0.0.0.0` / `8000` | uvicorn 监听（容器启动命令固定 0.0.0.0:8000） |

## 目录结构

```
app/            FastAPI 应用与核心分配器（allocator.py 不依赖 Web 框架，可单测）
  config.py     环境变量配置
  errors.py     结构化业务错误
  schemas.py    Pydantic 模型
  allocator.py  定长包、空闲区间、租约/凭证、过期回收、提交围栏、清单持久化
  main.py       路由、异常处理、后台巡检线程、/docs 与根页面
scripts/
  verify_e2e.py  纯标准库端到端实测（46 项检查，输出 JSON 结果）
  local_demo.sh  无 Docker 一键本地演示
tests/          pytest：分配器语义 + HTTP 全链路（18 个用例）
Dockerfile      python:3.11-slim + 锁定依赖 + 健康检查
docker-compose.yml  单服务编排，绑定挂载 ./data，注入演示配置
requirements.txt / requirements-dev.txt
DELIVERY.md     交付报告：实现对照、实测记录、环境限制与余项
```
