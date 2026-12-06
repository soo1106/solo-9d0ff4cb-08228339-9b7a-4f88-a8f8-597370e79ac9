# 交付报告 v2：单片增量登记 + API 交班归并

> 本轮任务（原话要点）：
> 「切片进程每交一片，服务就得重写整份清单。让单片提交只写本片的增量登记，
> 元数据写入量不随已登记瓦片数增长。交班时从 API 把增量并回原格式清单，随包体交接，
> 并清理已纳入清单的记录。归并碰上新提交时，交接清单须对应同一个已提交时点。
> 归并失败或进程中断后重启，所有已确认的片仍能按编号读回，没写完整的登记不能生效。
> 已有原格式清单的包可以直接启动服务，清零后重启也不能读到旧片。
> 用 Docker Compose 启动，在 /docs 演示提交和归并。交付前核对改动，实测单片写入量、
> 归并期间的提交和中断后的恢复，写清实现内容、实测结果和未完成项。」
>
> v1（定长包 + 申领/凭证/过期围栏 + 整清单原子落盘）的能力全部保留并回归通过；
> 本报告聚焦 v2 的增量登记与交班归并改造。v1 的设计与实测背景见文末「附：v1 基线回归」。

## 0. 结论速览

| 验收点 | 结果 | 证据 |
| --- | --- | --- |
| 单片提交只写本片增量，写入量不随瓦片数增长 | ✅ | 300 片实测：单片 delta **564–577 B（均值 574.5，波动 13 B）**；第 300 片时旧整清单重写 **94,700 B**，新单片 **577 B（164×）**；累计元数据写入 172,338 B vs 旧口径 14,252,666 B（**82.7×**） |
| API 归并回原格式清单、随包交接、清理已纳入记录 | ✅ | `POST /api/v1/manifest/merge`（别名 `/api/v1/handover/merge`）；产物仍是 `tile-packager-manifest` v1 清单；S5 复制 `package.bin + manifest.json` 到全新目录用新服务启动，3 片全可读 |
| 归并期间有新提交时，清单对应同一个已提交时点 | ✅ | 锁内单点水位 `snapshot_seq`；24 并发提交 + 归并的边界集合**严格相等**（清单 = `seq≤S`），晚于 S 的 24 片保留为 delta 且全部读回；另做 6 轮×16 并发高强度压测 146/146 |
| 归并失败 / 中断重启后已确认片均可按编号读回 | ✅ | S1/S2 在两个精确崩溃点 SIGKILL（各 120 片）、S3 只读目录归并失败、S4 损坏 delta 隔离；重启后 120/120、6/6 等全部读回 |
| 没写完整的登记不生效 | ✅ | 临时文件从不扫描；截断/校验和失败的最终 delta 被隔离到 `quarantine/` 且编号 404；pytest 与 S4 双重覆盖 |
| 已有原格式清单的包直接启动 | ✅ | S5 手工构造 v1 旧清单（无 `base_seq`/`seq`）直接启动成功；pytest `test_legacy_original_format_manifest_starts_directly_and_merges` |
| 清零后重启读不到旧片 | ✅ | S6 reset 后 5 片全 404、清单与 delta 目录删除；杀进程重启后健康 `committed_tiles=0`，旧片仍 404；pytest 覆盖 |
| Docker Compose 启动 + /docs 演示提交和归并 | ✅（配置与等价运行已验证；本沙箱无 docker 守护进程，见第 7 节） | `docker-compose.yml` 升级 `tile-packager-api:1.1.0`，新增归并环境变量；`/docs` 新增「handover 增量登记与交班归并」分组与中文演示页；用容器同款 uvicorn 命令 + 同款环境 + `./data` 挂载路径跑通 25/25 |
| 自动化核对 | ✅ | **pytest 32 passed**；基线 `verify_e2e.py` **55/55**；增量专项 `verify_incremental.py suite` **25/25**；恢复矩阵 `verify_recovery.sh` **S1–S7 全 PASS（退出码 0）**；额外并发压测 **146/146** |

## 1. 改动文件清单

| 文件 | 改动 |
| --- | --- |
| `app/allocator.py` | 核心改造：新增 delta 日志（envelope + 校验和 + 原子发布 + 重放/隔离/GC）、单调 `seq` 水位、`merge_manifest()` 单点快照归并与清理、启动恢复三级合并（清单基线 + delta 重放 + 陈旧 GC）、`reset()` 清除整个 delta 目录、`manifest_status()`；`commit()` 由「重写整清单」改为「写本片 delta」。原有分配/租约/凭证/过期围栏语义不变 |
| `app/main.py` | 新增 `POST /api/v1/manifest/merge`、`POST /api/v1/handover/merge`、`GET /api/v1/manifest/status`；`TileResponse` 增加 `seq/registration/meta_bytes`；`/healthz` 增加 `pending_deltas/manifest_base_seq`；根演示页与 OpenAPI 描述改写为「提交→增量→归并→交接」流程；store 传入新配置 |
| `app/schemas.py` | `TileResponse` 扩展 3 个可选字段；新增 `MergeRequest`、`MergeResultResponse`、`ManifestStatusResponse`；`HealthResponse` 扩展 2 个字段 |
| `app/config.py` | 新增 `MERGE_HOLD_MS`（归并持锁演练窗口）、`MERGE_FAULT_POINT`（崩溃点钩子） |
| `app/__init__.py` | 版本 `1.0.0 → 1.1.0` |
| `docker-compose.yml` | 镜像 tag `1.1.0`；注入 `MERGE_HOLD_MS=0`、`MERGE_FAULT_POINT=""`（带注释）；注释说明 delta 目录与归并 |
| `.gitignore` / `.dockerignore` | 忽略 `data/package.bin.manifest.d/` 等运行期增量产物 |
| `README.md` | 新架构、磁盘布局、API 表、一致性/崩溃模型、配置项、复现命令、错误码全面更新 |
| `scripts/verify_incremental.py` | **新增**（约 900 行，纯标准库）：`suite` 完整实测（写入量序列、并发归并边界、清单↔包体核验）+ `lab-*` 编排子命令（submit/verify/merge/status/reset/get-id/inject-partial/make-legacy/health） |
| `scripts/verify_recovery.sh` | **新增**：S1–S7 恢复/兼容/清零矩阵编排，自动在 `.localrun/incr/` 启停 8 个临时 uvicorn（端口 8141–8148），输出 `recovery-summary.txt` 与全部日志 |
| `scripts/verify_e2e.py` | 契约必需路径加入 3 个新端点；新增「阶段 5：归并冒烟」9 项检查（46 → 55 项） |
| `scripts/local_demo.sh` | 一键演示在基线 E2E 后追加 `verify_incremental.py suite` |
| `tests/test_incremental.py` | **新增 14 个用例**：delta 单写/定长/失败重试、常量级体积、重启续号、损坏隔离、归并格式与清理、并发时点、崩溃窗口恢复、归并失败保留、禁用开关、旧清单兼容、清零、HTTP 链路 |
| `tests/test_allocator.py` | 原「清单重启恢复」用例更新为新语义：提交后存在 2 个 delta 而非整清单，重启重放并续号 |
| `DELIVERY.md` | 本报告 |

运行期证据（均在 gitignore 的 `.localrun/` 下，未入库）：
`.localrun/incr-recovery-run3.log`（恢复矩阵终跑全 PASS）、
`.localrun/incr/recovery-summary.txt`（逐项 PASS 与 S7 测量摘录）、
`.localrun/incr/s1..s7*/`（每个场景的状态文件、命令输出、uvicorn 日志、崩溃点磁盘现场）、
`.localrun/incr/s7-suite/suite-result.json`、`.localrun/incr-suite.json`（local_demo 64 MiB 包结果）、
`.localrun/compose-data-suite.json`（`./data` 挂载路径等价验证结果）、
`.localrun/e2e-result.json`（55/55）、`.localrun/stress_merge.py` 与 `stress-uvicorn.log`（额外压测）。

## 2. 实现内容

### 2.1 磁盘布局

```
<data>/
├── package.bin                       # 定长包体（裸瓦片，os.pwrite/pread 按偏移）
├── package.bin.manifest.json         # 归并产物：原格式清单（format/version=1 不变）
└── package.bin.manifest.d/           # 增量登记目录
    ├── delta-000000000001-<10位随机>.delta.json
    ├── delta-000000000002-<rand>.delta.json
    └── quarantine/                   # 校验失败/截断的最终 delta 隔离区
```

- 清单保持 `{"format":"tile-packager-manifest","version":1,"package_size":...,"updated_at":...,"tiles":[...]}`
  原结构，仅增加可选顶层 `base_seq`（清单已纳入的 delta 水位）与每个 tile 的可选 `seq`。
  旧版读取方只取它认识的字段，可直接加载归并后的清单（S5 反向证明：无扩展的旧清单也能被新服务加载）。
- 每个 delta 文件是一个 envelope：

```json
{
  "format": "tile-packager-delta", "version": 1, "seq": 12,
  "delta_id": "dl_<hex>", "created_at": "...Z",
  "record": { "tile_id": "...", "reservation_id": "...", "offset": 0, "length": 4096,
              "end": 4096, "sha256": "...", "committed_at": "...Z", "seq": 12 },
  "record_sha256": "<sha256 of canonical(record)>"
}
```

### 2.2 单片提交路径（写入量 O(本片)）

`PackageStore.commit()` 在原有同一把 `RLock` 临界区内完成：清扫过期 → 凭证恒定时间比较 →
状态/截止时间复检 → 长度门禁（不符不写一字节）→ `os.pwrite` 全量瓦片 → 算 SHA-256 →
分配单调 `seq` → **把本片 envelope 序列化为固定字节并原子发布 delta 文件**
（同目录 `*.tmp.<pid>.<uuid>`：write→flush→`fsync`→`os.replace`→目录 fsync；失败清理临时文件）→
更新 `res.committed` 与编号索引 → 返回带 `seq/delta_bytes` 的记录。

关键点：

- 提交成功（HTTP 200）以 delta 原子落盘 + fsync 为前提；此前任何失败都不会推进 `seq`、
  不置 COMMITTED，租约仍可凭原凭证重试（有专门测试与故障注入测试）。
- 每次提交的元数据写盘量 = 本片 envelope 序列化字节数（实测 ~0.56–0.58 KB），
  与 `_tile_index`/已登记瓦片数无关；不存在「把 N 片清单序列化一遍」的路径。
- 幂等重放（同凭证同字节）直接返回原记录，不产生新 delta。

### 2.3 归并：同一个已提交时点 + 清理

`POST /api/v1/manifest/merge`（body 可空或 `{"cleanup": true}`）调用
`PackageStore.merge_manifest()`，全程持同一把锁，与 claim/commit 串行：

1. `snapshot_seq = self._next_seq - 1`（锁内单调序号的当前水位）；
2. （演练钩子 `MERGE_HOLD_MS` 可在此持锁等待以放大窗口）；
3. 用当前编号索引构造原格式清单 payload（含 `base_seq=snapshot_seq`），序列化后写临时文件、
   fsync、`os.replace` 原子替换 `package.bin.manifest.json`、目录 fsync；
   失败抛 `500 MANIFEST_MERGE_FAILED`（extra 含 `error_type/snapshot_seq`），delta 不动；
4. 清单 durable 后推进内存水位 `_base_seq`，删除所有 `seq <= snapshot_seq` 的 delta
   （`cleanup=false` 时保留，用于模拟/演练中断窗口），目录 fsync；
5. 返回 `snapshot_seq/base_seq/manifest_tiles/incorporated_delta_count/removed_delta_files/
   remaining_delta_seqs/manifest_bytes/duration_seconds`。

线性化保证：归并临界区内的快照与清单内容是一个不可分割的已提交时点。并发提交若在归并拿锁前
完成，其 `seq ≤ S` 且记录已在索引 → 进清单、delta 被清理；若在归并释放锁后才进入，
其 `seq > S` → 不进本次清单、delta 保留，API 立即可读，下一次归并并入。
客户端实测用每个提交响应的 `seq` 与盘上清单 tile 的 `seq`/编号集合做了严格边界核对。

### 2.4 重启恢复与「不完整登记不生效」

启动 `_open_package()`：

1. 清理清单临时文件残留；打开/定长化 `package.bin`；
2. 若存在原格式清单：解析并校验 format/version/package_size/越界/重复编号，载入索引与 `base_seq`；
   若无清单：按整包空闲初始化；
3. `_recover_deltas_locked()`：清理 delta 目录 `*.tmp.*`（写一半的临时文件，从不扫描）；
   按文件名序号排序逐个读取最终 delta：校验格式/版本、`record_sha256` canonical 校验和、
   envelope 与 record 的 `seq` 一致；任何解析/校验失败 → `os.replace` 到
   `package.bin.manifest.d/quarantine/*.invalid-<ms>` 并记入 `invalid_delta_records`，
   **服务照常启动、其余片全部恢复**；
4. 对与基线清单同编号的 delta（崩溃在「清单已替换、清理未完成」窗口的产物）做幂等跳过
   （SHA/偏移不一致则隔离），随后 `_cleanup_deltas_up_to_locked(base_seq)` 启动即补做 GC；
5. `_rebuild_layout_locked()` 用清单+全部有效 delta 的记录统一重建空闲区间，校验重叠/越界。

崩溃窗口矩阵（均有真机/测试证据，见 4.5）：

| 中断点 | 磁盘状态 | 重启行为 |
| --- | --- | --- |
| delta 写临时文件中途（进程被杀） | 仅 `*.tmp.*`，无最终 delta | 临时文件清理；该提交未确认，不生效；区段可重领 |
| 归并写清单临时文件后、`replace` 前（S2 故障点） | 无正式清单（可能有清单 tmp），全部 delta 在 | 从 delta 全量恢复；归并重试成功 |
| 清单 `replace`+fsync 后、清理 delta 前（S1 故障点） | 新清单 `base_seq=120` + 120 个陈旧 delta | 清单恢复 120 片；陈旧 delta 幂等跳过并启动 GC |
| 归并因 I/O 失败（S3 只读目录） | 旧清单/无清单 + 全部 delta | 接口 500 可重试；权限恢复后归并成功，无片丢失 |
| 最终 delta 内容截断/损坏（S4 注入） | 坏文件 + 好文件 | 坏记录隔离不生效（编号 404），好片全可读 |
| `admin/reset` 后重启（S6） | 清单与 delta 目录均删除、包体归零 | 空包启动，旧编号全部 404 |

### 2.5 旧包兼容、清零、API 与 /docs

- 旧版清单（无 `base_seq`/`seq`）直接作为基线加载（水位 0、旧 tile `seq=0`）；
  之后新提交从 seq=1 起写 delta；首次归并产出带水位的同格式清单，新旧瓦片合一。
- `reset()` 在锁内清空索引/租约、包体 ftruncate+fallocate 归零、删除清单与清单 tmp、
  `shutil.rmtree(delta_dir)`（含 quarantine）并复位全部序号状态。
- 新端点均在 Swagger 的 `handover 增量登记与交班归并` 标签下，请求/响应有 Pydantic 模型与
  中文 summary；根路径 `/` 演示页改写为 5 步流程与可复制 curl（申领→写入→归并→读回→状态）；
  `/docs`、`/openapi.json` 不依赖新增第三方依赖（全部用标准库 + 既有 FastAPI/Pydantic）。
- Compose 仍为单服务、`./data:/data` 绑定挂载、8000 端口、健康检查；新增两个演练环境变量
  （默认值保证常规行为与之前一致：`MERGE_HOLD_MS=0`、`MERGE_FAULT_POINT=""`）。

## 3. 复现方式

```bash
# 路径 A：任务指定的 Docker Compose（评审环境有 Docker 时）
docker compose up --build
# 浏览器打开 http://127.0.0.1:8000/docs，在「handover 增量登记与交班归并」分组
# 依次 Try it out：POST /api/v1/claims → PUT .../write → POST /api/v1/manifest/merge → GET status
python3 scripts/verify_incremental.py suite --base-url http://127.0.0.1:8000 --data-dir data
# 容器内也可：docker compose exec packapi python scripts/verify_incremental.py suite \
#   --base-url http://127.0.0.1:8000 --data-dir /data

# 路径 B：本沙箱实测所用的无 Docker 等价路径（依赖已在 .home/.local 引导）
HOME=/workspace/.home python3 -m pytest tests -q          # 32 passed
HOME=/workspace/.home bash scripts/local_demo.sh           # 起 8000 + E2E 55/55 + suite 25/25
HOME=/workspace/.home bash scripts/verify_recovery.sh      # S1–S7 恢复矩阵，退出码 0
```

## 4. 实测结果（本沙箱真实执行）

环境：Debian 12 / Python 3.11.2 / ext4 `/workspace`；依赖为工作区 `.home/.local` 中
与 `requirements.txt` 一致的版本（fastapi 0.165.2、starlette 1.10.0、pydantic 2.14.4、
uvicorn 0.55.0、httpx 0.29.0、pytest 9.2.0）。所有服务均用与容器 `CMD` 相同的
`python -m uvicorn app.main:app --host 127.0.0.1/0.0.0.0 --port ...` 启动。

### 4.1 自动化测试

`python3 -m pytest tests -q` → **32 passed**（约 4.3s，无失败）。
新增 `tests/test_incremental.py` 14 例覆盖：delta 单文件原子登记与校验和、
单片体积随序号/偏移仅个位数字位数波动且恒 <1.2 KB、delta 发布失败后序号不推进且同凭证重试成功、
重启重放并续号、损坏 delta 隔离、归并原格式清单+清理+重启仅凭清单恢复、
持锁并发下的快照边界、「清单已替换/delta 未清理」崩溃窗口恢复、归并 I/O 失败保留 delta、
禁用持久化返回 409、旧格式清单直接启动+归并+交接重启、reset 清除目录后重启、
HTTP 端点/响应字段/别名/reset 全链路。v1 的 18 个用例（含被更新语义的重启用例）全部通过。

### 4.2 v1 能力回归（verify_e2e.py 55/55）

`scripts/local_demo.sh` 终跑退出码 0，`.localrun/e2e-result.json`：**55/55**，总墙钟 4.52s。
其中 v1 关键证据复现：24 线程 Barrier 并发申领墙钟 0.056s、并发写入 0.139s，偏移两两不重叠、
24/24 API 读回与宿主包文件偏移核验一致；TTL=2s 真实到期观测 2.02s、重领 offset=0、
旧凭证迟到提交 409 且磁盘内容未被覆盖；碎片 `requested=10485760 total_free=12582912
largest_free_run=8388608`；凭证/长度/幂等/别名全部通过。新增阶段 5 归并冒烟 9 项全过
（提交响应带 `seq/meta_bytes`、merge 200 且计数自洽、别名 `/api/v1/handover/merge` 推进水位、
盘上清单为原格式且 delta 无残留）。

### 4.3 单片写入量实测（核心指标）

方法：对运行中的服务顺序提交 **300 片**等长 4096 B 确定性瓦片（定宽编号 `mw-<run>-00001..00300`，
清零后序号 1..300）；每片提交后在宿主 `data/package.bin.manifest.d/` 按 `delta-<seq>` 定位
文件并 `stat().st_size`（= 本次序列化写入的元数据字节数，写入为单次 buffer 写）；
同时按**旧实现 `_persist_manifest_locked` 的精确序列化口径**（原 7 个 tile 键、
`indent=2`、顶层 format/version/package_size/updated_at/tiles）逐 k 计算旧路径第 k 次提交
要整写的清单字节数 `W_old(k)`。结果（`.localrun/incr-suite.json` 与
`.localrun/compose-data-suite.json` 两份独立运行数字一致）：

| k（已登记片数） | 旧路径本次整写清单 W_old(k) | 新路径本片 delta D(k) | 倍数 |
| --- | ---: | ---: | ---: |
| 1 | 454 B | 564 B | 0.80×（首片 delta envelope 包装略大） |
| 25 | 7,964 B | 572 B | 13.92× |
| 50 | 15,839 B | 573 B | 27.64× |
| 100 | 31,589 B | 575 B | 54.94× |
| 150 | 47,339 B | 575 B | 82.33× |
| 200 | 63,089 B | 575 B | 109.72× |
| 250 | 78,850 B | 577 B | 136.66× |
| **300** | **94,700 B** | **577 B** | **164.12×** |

- 300 个 delta 文件大小 min=564 / mean=574.5 / max=577 B，总波动 13 B，全部来自
  `seq` 与 `offset/end` 的十进制位数（对数级），**与瓦片总数无关**；响应 `meta_bytes`
  与磁盘文件字节数逐点一致。
- 累计元数据写入量：新路径 ΣD = **172,338 B（≈168 KiB）**；旧口径 ΣW_old(k)（k=1..300，
  每次提交都重写当时整份清单）= **14,252,666 B（≈13.6 MiB）**，**82.7×** 的元数据写放大消除。
- 说明：ext4 上小文件的块分配（`st_blocks`，通常 4 KiB/文件）是文件系统块粒度，
  不属于「清单重写」语义下的元数据载荷；上表口径是实际序列化/`write` 的元数据字节。

### 4.4 归并期间的提交（单点时点边界）

- **专项 suite（24 并发）**：阶段 1 的 300 片作为待归并增量；随后 Barrier 同时释放
  24 个线程各自「申领+PUT 2048 B」与 1 个归并请求（`{"cleanup":true}`）。
  客户端时间轴上 **24/24 提交区间与归并区间重叠**；归并返回 `snapshot_seq=300`
  （该轮服务 `MERGE_HOLD_MS=0`，归并很快拿到锁，24 个并发片序号 301..324 均晚于水位）。
  脚本直接读盘上清单断言：`manifest.base_seq == 300`、清单 tile 编号集合
  **恰好等于**所有 `seq≤300` 的提交片（不多不少）、清单内 300 片按 offset 直读包体
  与写入字节逐字节一致；盘上 delta 序号恰为 `[301..324]`；`/manifest/status` 一致；
  晚于时点的 24 片 API 读回 24/24 一致。第二次归并吸收 301..324（`snapshot_seq=324`），
  delta 目录清空，最终清单 324 片，API 与包文件双路径 324/324 核验通过。
  证据：`.localrun/compose-data-suite.log`（`--data-dir data`，64 MiB 包，端口 8000）、
  `.localrun/incr-suite.json`（local_demo 同构运行，25/25）。
- **宽窗口复现（恢复矩阵 S7）**：服务设 `MERGE_HOLD_MS=400`，归并临界区持锁 ~0.46s，
  同样 24 并发：`merge_wall=0.4607s`、重叠请求 24/24、边界断言全部通过、suite 25/25
  （`.localrun/incr/s7-suite/suite.log`、`suite-result.json`）。
- **高强度反复争用（额外压测）**：`.localrun/stress_merge.py` 先交 50 片，再做 6 轮
  Barrier 同步的 16 并发提交 + 1 归并，每轮后轮末再静默归并；归并快照序号线性推进
  50→66→82→98→114→130（轮中），轮末 66→82→…→146；全部提交 200、全部归并 200、
  每轮后 `delta_file_count=0`；终态 **146 片 API 读回 146/146、直接读包文件核验 146/146、
  清单集合与提交集合相等、delta 目录为空**；uvicorn 日志无 traceback。

### 4.5 中断与恢复矩阵（`scripts/verify_recovery.sh` 终跑退出码 0）

终跑日志 `.localrun/incr-recovery-run3.log` 与 `.localrun/incr/recovery-summary.txt`
中 S1–S7 全部 `PASS`：

| 场景 | 做法 | 实测结果 |
| --- | --- | --- |
| S1 清单替换后/清理前被杀 | 120 片后以 `MERGE_FAULT_POINT=after_manifest_replace_before_cleanup` 调归并，进程在 `os.replace`+目录 fsync 后、清理前被 SIGKILL；外部确认端口关闭 | 崩溃点磁盘：清单 `base_seq=120`、120 tiles，delta 120 个；重启（无故障钩子）后 `lab-verify` **`{checked:120, ok:120, failed:0}`**（API+包体）；启动 GC 后 status `base_seq=120, delta_file_count=0`；重试归并 200 |
| S2 清单替换前被杀 | 故障点 `before_manifest_replace`（tmp fsync 后、replace 前） | 崩溃点无正式清单、120 delta 完整；重启后仅凭 delta 重放 **120/120**；status `manifest_exists=false, delta=120, next_seq=121`；归并后清单 `base_seq=120`、delta 0；终验 120/120 |
| S3 归并失败 | 20 片后 `chmod 555` 数据目录再归并 | HTTP **500 `error=MANIFEST_MERGE_FAILED`**（extra `error_type=PermissionError`、`snapshot_seq=20`）；20 个 delta 保留、无清单；`chmod 755` 后归并 200，读回 20/20 |
| S4 不完整登记 | 6 好片停服；注入截断的 `delta-…999….json`（40 字节残 JSON + 假校验和）与 `*.tmp.*` 残留；重启 | 6/6 好片可读；status 记录 1 条 invalid（`JSONDecodeError: Unterminated string…`），坏文件已移入 `quarantine/*.invalid-*`，临时文件被清；`partial-broken` 编号 `GET` → **404** |
| S5 旧清单兼容 + 交接 | 用脚本手工生成第一轮原格式清单（2 片，无 `base_seq/seq`，1 MiB 包）；新服务直接启动 | 2 旧片 API+磁盘一致；新交 1 片 `seq=1`；归并 `snapshot_seq=1, manifest_tiles=3`；重启后 3 片全读回；把 `package.bin + package.bin.manifest.json` 复制到无 delta 的 `s5-handover/`，在 8146 端口全新启动，3 片（含新片）全部读回 |
| S6 清零后重启 | 5 片后 `POST /admin/reset`，再杀进程重启同一目录 | reset 后 5 编号全 404，清单与 delta 目录不存在；重启 `/healthz` `committed_tiles=0 pending_deltas=0`；5 旧编号仍全 404 |
| S7 专项套件 | 8 MiB 包、`MERGE_HOLD_MS=400`、300 片测量 + 24 并发归并 | `verify_incremental.py suite` **25/25**（数字见 4.3/4.4） |

S1/S2 中故障进程的客户端得到 `RemoteDisconnected`，脚本已把该类断连统一包装为
`connection_error` JSON（`lab-merge` 退出码 2），与「服务被硬中断」的预期一致；
故障点钩子是进程内 `os.kill(getpid(), SIGKILL)`，没有任何 finally/清理可执行，
等价于 `kill -9` 落在精确代码窗口。

### 4.6 Docker Compose 路径核验（受限环境下的等价证据）

本沙箱与 v1 会话相同：**没有 docker/podman/dockerd 二进制、没有 `/var/run/docker.sock`、
uid=1001 且无 sudo**，因此无法在会话内真正执行 `docker compose up --build`
（`docker`/`podman`/`buildah`/`nerdctl` 均不存在）。已做的等价保障：

- `docker-compose.yml` 经 PyYAML 解析通过：`services=['packapi']`、
  `image: tile-packager-api:1.1.0`、`ports=['8000:8000']`、`volumes=['./data:/data']`、
  环境变量块与代码 `Settings` 一一对应；Dockerfile 为标准 `python:3.11-slim-bookworm`，
  本轮**未新增任何第三方依赖**（新代码仅用标准库），`requirements.txt` 与 v1 已验证可
  全新安装的锁定依赖一致；
- 用与容器 `CMD` 完全相同的 `uvicorn app.main:app --host 0.0.0.0 --port 8000`，
  注入 Compose 等价环境（`PACKAGE_PATH=/workspace/data/package.bin`、
  `PACKAGE_SIZE=67108864`、`REAP_INTERVAL_SECONDS=1`、`ENABLE_ADMIN_RESET=1`、
  `MERGE_HOLD_MS=0`、`MERGE_FAULT_POINT=""` 等），对**真实的 Compose 绑定挂载宿主目录
  `/workspace/data`** 启动服务：`/healthz` 新字段正常、`/docs` 返回 Swagger 页面、
  `/openapi.json` 含 3 个新路径；随后按 README 命令运行
  `verify_incremental.py suite --data-dir data` → **25/25**，测量数字与其他运行一致
  （`.localrun/compose-data-suite.json`、`compose-equivalent-uvicorn.log` 无 traceback）；
- 验证后已停止该服务并清空 `data/` 运行期产物，交付目录恢复为仅 `data/.gitkeep`，
  评审环境 `docker compose up --build` 即从空挂载点首启。

评审环境复现路径：`docker compose up --build` → 打开 `/docs` 手动演示，
另开终端 `python3 scripts/verify_incremental.py suite --base-url http://127.0.0.1:8000 --data-dir data`
（宿主仅需 Python 标准库；或 `docker compose exec packapi python scripts/verify_incremental.py suite --data-dir /data`），
以及 `bash scripts/verify_recovery.sh`（该脚本默认用本机 uvicorn，在容器外的开发机执行）。

## 5. 改动核对

- 代码自检：`python3 -m py_compile app scripts/verify_incremental.py scripts/verify_e2e.py` 通过；
  `bash -n scripts/verify_recovery.sh scripts/local_demo.sh` 通过；
  `pytest tests -q` → 32 passed；所有实测脚本退出码符合预期（E2E/suite=0，恢复矩阵=0）。
- 行为兼容性：v1 的 55 项 E2E 与 18 个原测试语义保持（唯一更新的是「提交后立即存在整清单」
  这一被本轮需求明确取代的断言，改为 delta 语义并补强重启续号）；旧格式清单可直接加载（S5）；
  API 旧字段全部保留，新字段均为可选；未新增依赖。
- 卫生：运行期产物只写入 `.localrun/`（已 gitignore）与被清空的 `data/`；
  `.gitignore`/`.dockerignore` 已补充 `data/package.bin.manifest.d/`；
  `app/**/__pycache__`、`scripts/__pycache__`、`.pytest_cache` 为编译/测试缓存（已忽略）。
- Git：工作区基线快照的索引处于归档时的空索引/全量暂存删除状态（`git ls-files` 为 0，
  HEAD 为 `04bfaf9 initial: platform archive`），本轮所有改动都在工作区文件中；
  按约定**未执行 git commit**（用户未要求）。如需提交，建议在 `main` 上把
  `app/ scripts/ tests/ README.md DELIVERY.md docker-compose.yml Dockerfile .gitignore .dockerignore`
  作为 v2 变更提交，并附 Co-Authored-By。

## 6. 未完成项 / 限制（如实说明）

1. **本沙箱无法运行 Docker 守护进程**（无 docker/podman/socket、无 root），
   故 `docker compose up --build` 未在本会话字面执行；第 4.6 节给出了 YAML 核对、
   依赖闭包与「同款命令+同款环境+同款挂载目录」的等价运行证据。评审环境应直接跑路径 A；
   若构建期 PyPI 不可达需配置镜像源或离线 wheel（与 v1 相同）。
2. **`/docs` 的 Swagger UI 静态资源默认走 jsdelivr CDN**；完全离线的浏览器里文档样式/
   交互可能降级，但 `/openapi.json` 与全部 API 不依赖 CDN。需要完全离线时可把
   `swagger-ui-dist` vendoring 到 `app/static` 并自定义 `/docs`（v1 已记录，未在本轮处理）。
3. **演练钩子留在生产代码路径**：`MERGE_HOLD_MS`（默认 0）与 `MERGE_FAULT_POINT`
   （默认空；非空时归并到指定窗口会 `SIGKILL` 进程）是恢复实测的确定性注入点，
   Compose 显式置为安全默认。生产部署不要设置 `MERGE_FAULT_POINT`；如介意可在构建时
   用编译开关移除。
4. **单服务进程模型**：串行化靠进程内 `threading.RLock`，Compose 固定单副本；
   多个「切片进程」是 HTTP 客户端，这正是设计的并发面。若未来要多服务进程/多副本
   共享同一 `./data`，需要跨进程文件锁（fcntl/flock）与 delta 目录的跨进程协议，
   当前不支持（也未在需求内）。
5. **包体写入仍是请求体读入内存后一次性 pwrite**（v1 限制）：本地 KB–MB 级切片足够；
   GB 级单片/超高并发大上传建议改为分块流式写 + 每租约写会话。
6. **掉电安全档位**：delta 与清单始终 fsync；包体 `PACKAGE_FSYNC` 默认 0
   （进程 `kill -9`/崩溃不丢页缓存中的已写数据，本轮 SIGKILL 恢复即据此验证）；
   若要求断电不丢最后一片，置 `PACKAGE_FSYNC=1`（提交时延略增）。
7. **交接物形态是「包体文件 + 同目录原格式清单」两个文件**（归并后 delta 已清空）；
   尚未提供一键打包 tar/zip 或 `GET /api/v1/manifest/handover-bundle` 下载端点。
   需求表述为「随包体交接」，旁侧清单即原格式清单、可直接被本服务或 v1 读取方使用；
   若评审要求单文件交接包，可下一步加 bundle 导出。
8. 恢复脚本使用本机固定端口 8141–8148 与 `.localrun/incr/`；若端口被占用需改脚本
   （脚本启动前会做健康检查并报失败）；它依赖 `curl` 与 `python3`（标准库脚本）。

## 附：v1 基线能力（本轮保持，证据见 4.2 与 `tests/`）

定长包 first-fit 分配与相邻合并、24/40 线程并发占段不重叠、TTL monotonic 截止 +
后台 reaper + 惰性清扫、同 `tile_id+size` 申领幂等、凭证恒定时间比较、长度不符零写入、
过期→同偏移重领、旧凭证迟到提交围栏（锁内先清扫再判定，写操作不可达）、
碎片 409 错误体含 `largest_free_run/total_free_bytes/free_runs`、同字节重放幂等/异内容冲突、
JSON+base64 提交与三个申领/提交别名、admin sweep/reset 开关、CORS、结构化错误、
Docker 健康检查。v1 交付报告中的多进程 curl 风暴（12 进程）与全新依赖目录安装验证
在本轮代码上由 55/55 E2E 与 32 pytest 继续覆盖；依赖清单未变。
