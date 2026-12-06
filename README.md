# 航测切片 · 定长离线包打包 API（增量登记 · 交班归并）

航测切片进程把瓦片写入**同一个定长离线包文件**的本地 FastAPI 服务。
进程凭「瓦片编号 + 字节数」申领一段**连续空段**，拿到**文件偏移**和**限时写入凭证**；
多个进程可以并发占位、区段互不重叠；只有按申领长度写满完整片并通过凭证校验后，
瓦片才会登记并开放按编号读回。占位到期未提交即释放、可被重领，旧凭证的迟到提交
会被拒绝且绝不可能写入重领后的区段。

**第二轮改造：单片提交只写本片的增量登记**（`data/package.bin.manifest.d/delta-<seq>-*.json`，
每个 delta 是带校验和的原子文件，单片元数据写入量恒定在约 0.6 KB，不随已登记瓦片数增长，
不再每交一片重写整份清单）。交班时调用 `POST /api/v1/manifest/merge`，把增量在
**同一个已提交时点**（响应/清单中的 `snapshot_seq`/`base_seq` 水位）并回**原格式清单**
`data/package.bin.manifest.json`（`tile-packager-manifest` v1 的超集，旧读取方仍可加载），
清单与 `package.bin` 随包体交接，并清理已纳入的 delta；归并期间到达的新提交按序号边界
保留为增量，不丢片。中断/崩溃重启自动重放完整 delta，写一半的登记不生效；
已有原格式清单的包可直接启动；`admin/reset` 清零清单与增量后重启读不到旧片。

- 交互文档：服务启动后打开 <http://127.0.0.1:8000/docs>（Swagger UI，含「增量登记与交班归并」分组）
- 接口契约：<http://127.0.0.1:8000/openapi.json>
- 健康/容量：<http://127.0.0.1:8000/healthz>，全量分配状态：<http://127.0.0.1:8000/api/v1/stats>
- 归并水位/增量状态：<http://127.0.0.1:8000/api/v1/manifest/status>

## 快速开始（Docker Compose，推荐）

```bash
docker compose up --build
# 浏览器打开 http://127.0.0.1:8000/docs
```

- 定长包固定为容器内 `/data/package.bin`（默认 `PACKAGE_SIZE=67108864` = 64 MiB），
  通过绑定挂载持久化到宿主 `./data/`；同名 `package.bin.manifest.json` 是**归并后的原格式清单**，
  `package.bin.manifest.d/` 是**待归并的单片增量目录**。
- 首次启动自动创建定长包（稀疏文件，表观长度即定长）。改 `PACKAGE_SIZE` 请使用空的新数据目录，
  否则清单会因包大小不一致而拒绝启动（避免静默错配）。
- 已有第一轮版本产出的 `package.bin.manifest.json`（无 `base_seq` 扩展）可直接挂载启动，无需迁移。
- 想在宿主直接跑实测脚本（仅 Python 标准库）：

```bash
# 基线 46+9 项：并发占段/写入、过期重领与迟到围栏、碎片、凭证幂等、归并冒烟
python3 scripts/verify_e2e.py \
  --base-url http://127.0.0.1:8000 \
  --package-file data/package.bin \
  --out e2e-result.json

# 第二轮专项 25 项：300 片单片写入量实测、归并期间 24 并发提交的单点快照边界、
# 清单↔包体逐字节核验、delta 清理、全量读回
python3 scripts/verify_incremental.py suite \
  --base-url http://127.0.0.1:8000 \
  --data-dir data \
  --out .localrun/incr-suite.json

# 中断恢复矩阵（自行拉起/杀掉多个本地 uvicorn：故障点 SIGKILL、只读目录归并失败、
# 损坏 delta 隔离、旧清单交接、清零重启；无 Docker 环境也可完整复现）
bash scripts/verify_recovery.sh
```

`verify_recovery.sh` 默认用 `python3 -m uvicorn` 等价复现容器 CMD；
若系统 Python 缺依赖但工作区有 `.home/.local` 引导环境会自动复用。

## 无 Docker 的本地运行

```bash
python3 -m pip install -r requirements.txt          # 运行依赖
# 方式一：一键起服务 + 跑基线 E2E 与增量归并套件（脚本会自行启停 uvicorn）
bash scripts/local_demo.sh
# 方式二：手动起服务
PACKAGE_PATH=./.localrun/data/package.bin ENABLE_ADMIN_RESET=1 \
  python3 -m uvicorn app.main:app --host 127.0.0.1 --port 8000
python3 scripts/verify_e2e.py --package-file ./.localrun/data/package.bin
python3 scripts/verify_incremental.py suite --data-dir ./.localrun/data
# 中断/恢复/兼容/清零矩阵（自动管理多个临时服务）
bash scripts/verify_recovery.sh
# 单元/接口测试（32 个用例）
python3 -m pip install -r requirements-dev.txt
python3 -m pytest tests -q
```

## API 契约（v1）

| 方法与路径 | 作用 |
| --- | --- |
| `POST /api/v1/claims` | 申领连续空段。Body：`{"tile_id": "t-0001", "size": 204800, "ttl_seconds": 30}`（`ttl_seconds` 可缺省）。返回 `201`：`reservation_id`、`offset`、`length`、`end`、`write_token`、`expires_at`、`write_endpoint` |
| `POST /api/v1/segments/claim`、`POST /api/v1/claim` | 申领别名，行为完全相同 |
| `PUT /api/v1/claims/{reservation_id}/write` | 机器主写入路径：请求头 `X-Write-Token: <write_token>`（也接受 `Authorization: Bearer <token>`），Body 为**恰好 `length` 字节**的瓦片原始字节；`POST` 同路径等价。成功响应在原登记字段外新增 `seq`（本片增量序号）、`registration="delta"`、`meta_bytes`（本片 delta 文件字节数） |
| `POST /api/v1/claims/{reservation_id}/commit` | 便于 /docs 调试的 JSON 提交：`{"write_token": "...", "tile_data_base64": "..."}`；别名 `POST /api/v1/segments/{reservation_id}/commit` |
| `POST /api/v1/manifest/merge` | **交班归并**：把全部待归并增量在同一个已提交时点 `snapshot_seq` 并回原格式清单 `package.bin.manifest.json`（含 `base_seq` 水位），默认 `cleanup=true` 删除已纳入的 delta。Body 可空或 `{"cleanup": true}`；返回清单路径/字节数、`snapshot_seq`、纳入与删除文件数、保留的晚于水位序号、耗时 |
| `POST /api/v1/handover/merge` | 交班归并别名，行为相同 |
| `GET /api/v1/manifest/status` | 持久化状态：清单是否存在/水位/瓦片数、delta 目录与序号列表、`next_seq`、最后一次归并结果、损坏被隔离的记录 |
| `GET /api/v1/tiles/{tile_id}` | 按编号查登记元数据（偏移、长度、SHA-256、提交时间、`seq`、`data_url`） |
| `GET /api/v1/tiles/{tile_id}/data` | 按编号读回原始字节（直接 `pread` 包文件对应偏移），响应头含 `X-SHA256` |
| `GET /api/v1/tiles` | 已登记瓦片列表（清单基线 + 增量合并视图） |
| `GET /api/v1/stats` | 空闲连续段、全部租约状态、已登记瓦片、`persistence`（清单/增量全景） |
| `POST /api/v1/admin/sweep` | 立即清扫到期占位 |
| `POST /api/v1/admin/reset` | 清空租约/登记、**删除清单与整个增量目录**并归零包体（需 `ENABLE_ADMIN_RESET=1`，演示/测试用）；清零后重启也读不到旧片 |
| `GET /healthz`、`GET /api/v1/version`、`GET /openapi.json`、`/docs`、`/redoc` | 健康（含 `committed_tiles`/`pending_deltas`/`manifest_base_seq`）、版本、契约与文档 |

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

# 4) 交班：增量并回原格式清单（单点快照）并清理已纳入 delta
curl -sS -X POST http://127.0.0.1:8000/api/v1/manifest/merge \
  -H 'Content-Type: application/json' -d '{"cleanup":true}'
# => {"snapshot_seq":1,"base_seq":1,"manifest_tiles":1,
#     "incorporated_delta_count":1,"removed_delta_files":1,
#     "remaining_delta_count":0,"remaining_delta_seqs":[], ...}
# 交接物：data/package.bin + data/package.bin.manifest.json（同目录即随包交接）
```

### 增量登记与归并的一致性模型

- **单片提交 O(本片记录)**：提交临界区内完成 pwrite 后，把本片记录封成带
  `record_sha256` 的 envelope，写入 `package.bin.manifest.d/delta-<12位序号>-<rand>.delta.json`
  （同目录临时文件 + `fsync` + `os.replace` + 目录 fsync 原子发布）。每次提交的元数据
  写入量只取决于本片字段（实测约 564–577 字节），与已登记瓦片总数无关；序号在锁内单调分配。
- **归并是一个线性化时点**：`merge_manifest` 在同一把锁内取 `snapshot_seq = next_seq-1`，
  用当前编号索引构造原格式清单并原子替换，然后删除 `seq <= snapshot_seq` 的 delta。
  归并期间到达的提交要么在水位之前（已在索引/清单中），要么在水位之后（delta 保留、
  不进本次清单）。因此交接清单与包体布局严格对应**同一个已提交时点**；晚于水位的片
  经 API 与重启后都可读，再次归并即并入。
- **崩溃安全**：
  - 提交时 delta 未原子发布 → 只有 `*.tmp.*` 残留，启动清理；该提交未返回 200，不生效，
    租约重启清空、区段可重领；
  - 归并在清单替换前中断 → 旧清单/无清单 + 全部 delta，重启重放后可重新归并；
  - 归并在清单替换后、delta 清理前中断 → 新清单带 `base_seq=S`，重启加载清单后幂等跳过
    `seq<=S` 的陈旧 delta 并在启动时 GC，`seq>S` 的增量继续重放；
  - 损坏/截断/校验和不符的最终 delta 被移入 `delta/quarantine/` 并在
    `/api/v1/manifest/status` 的 `invalid_delta_records` 中可见，绝不参与索引。
- **旧包兼容**：第一轮的 `package.bin.manifest.json`（无 `base_seq`、瓦片无 `seq`）
  直接加载为基线（水位 0）；此后新提交从 seq=1 写 delta，归并产物仍是
  `format=tile-packager-manifest, version=1` 的原格式清单（仅增加可选 `base_seq`/`seq`，
  旧读取方忽略未知字段即可）。
- **清零语义**：`POST /api/v1/admin/reset` 删除清单、清单临时文件与整个 delta 目录
  （含 quarantine），并把包体归零；进程重启后按空包初始化，旧片不可能复活。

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
| 409 | `MANIFEST_PERSIST_DISABLED` | `MANIFEST_ENABLED=0` 时调用归并（无增量持久化） |
| 500 | `MANIFEST_MERGE_FAILED` | 归并清单写入/替换失败（响应含 `error_type`/`snapshot_seq`；delta 原样保留，可重试） |
| 422 | `VALIDATION_ERROR` / `INVALID_SIZE` / `INVALID_TTL` / `LENGTH_MISMATCH` / `TTL_TOO_LARGE` | 参数或写入长度不符（长度不符时**不写任何字节**） |
| 403 | `ADMIN_RESET_DISABLED` | 未开启重置开关 |

## 并发与一致性模型

- `PackageStore` 用一把 `threading.RLock` 把「清扫过期 → first-fit 分配/释放 → 凭证校验 →
  长度校验 → `os.pwrite` 落盘 → 登记 → 清单原子替换」串成临界区；FastAPI 的同步端点跑在
  线程池，原始字节端点读完请求体后把提交放入线程池执行，因此多进程/多线程并发请求
  得到的区段严格不重叠，过期与重领/迟到提交之间也不存在竞态窗口。
- TTL 用 `time.monotonic()` 截止时间；后台守护线程按 `REAP_INTERVAL_SECONDS` 巡检，
  每次申领/提交/统计也会顺手清扫，所以到期判定不依赖后台线程准时。
- 持久化分两层：**提交层**是每片一个原子 delta 文件（只写本片增量，O(本片) 元数据）；
  **交接层**是归并产出的原格式清单（临时文件 + `os.replace` 原子落盘 + 目录 fsync，
  带 `base_seq` 水位）。重启时先加载清单基线、再重放 delta 目录并重建占用布局与编号索引；
  未提交租约视为过期，其区段回到空闲池，客户端用旧凭证提交会得到
  `RESERVATION_NOT_FOUND`/`RESERVATION_EXPIRED`，重新申领即可。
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
| `PACKAGE_FSYNC` | `0` | 提交后是否 `fsync` 包文件（delta 与清单始终 fsync+原子替换） |
| `MANIFEST_ENABLED` | `1` | 是否启用清单+增量持久化（置 0 则纯内存，重启全丢，归并端点返回 409） |
| `MERGE_HOLD_MS` | `0` | 归并临界区额外持锁毫秒数；仅并发/恢复演练用来放大「归并进行中」窗口 |
| `MERGE_FAULT_POINT` | 空 | 崩溃演练钩子：`before_manifest_replace` / `after_manifest_replace_before_cleanup`，归并到达该点即 SIGKILL；常规运行必须留空（`scripts/verify_recovery.sh` 使用） |
| `ENABLE_ADMIN_RESET` | `0` | 是否开放 `/api/v1/admin/reset`（Compose 置 `1`） |
| `HOST` / `PORT` | `0.0.0.0` / `8000` | uvicorn 监听（容器启动命令固定 0.0.0.0:8000） |

## 目录结构

```
app/            FastAPI 应用与核心分配器（allocator.py 不依赖 Web 框架，可单测）
  config.py     环境变量配置（含 MERGE_HOLD_MS / MERGE_FAULT_POINT 演练开关）
  errors.py     结构化业务错误
  schemas.py    Pydantic 模型（含 MergeResult/ManifestStatus；Tile 新增 seq/meta_bytes）
  allocator.py  定长包、空闲区间、租约/凭证、过期回收、提交围栏、
                单片 delta 原子登记与校验重放、单点快照归并/清理、崩溃恢复、旧清单兼容
  main.py       路由（含 /api/v1/manifest/merge、/status、/handover/merge）、
                异常处理、后台巡检线程、根演示页、/docs
scripts/
  verify_e2e.py         纯标准库端到端实测（55 项检查，含归并冒烟，输出 JSON）
  verify_incremental.py  增量专项：写入量测量 + 归并并发快照边界 + 交接核验（25 项），
                         另提供 lab-* 子命令供恢复编排
  verify_recovery.sh    中断/失败/损坏/旧包/清零恢复矩阵（7 组场景，自动启停 uvicorn）
  local_demo.sh         无 Docker 一键本地演示：起服务 + verify_e2e + verify_incremental
tests/          pytest：分配器语义 + HTTP 全链路 + 增量/归并/恢复（32 个用例）
Dockerfile      python:3.11-slim + 锁定依赖 + 健康检查
docker-compose.yml  单服务编排，绑定挂载 ./data（包体+清单+delta 目录），注入演示配置
requirements.txt / requirements-dev.txt
DELIVERY.md     交付报告：实现对照、实测记录（写入量/并发归并/中断恢复）、环境限制与余项
```

运行期磁盘布局（`PACKAGE_PATH` 同目录）：

```
data/
├── package.bin                      # 定长包体（裸瓦片容器，偏移即位置）
├── package.bin.manifest.json        # 归并产出的原格式清单（tile-packager-manifest v1 + 可选 base_seq/seq）
└── package.bin.manifest.d/          # 待归并的单片增量目录
    ├── delta-000000000001-<rand>.delta.json   # 一个已确认片一个原子登记（含 record_sha256）
    └── quarantine/                  # 损坏/不完整 delta 的隔离区（不生效、可排查）
```
