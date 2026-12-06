# 交付报告：航测切片定长离线包打包 API

> 任务：航测切片进程把瓦片写入**同一个定长离线包**；FastAPI 本地打包 API，
> 凭瓦片编号 + 字节数申领连续空段，返回文件偏移与限时写入凭证；多进程并发占段不重叠；
> 写满申领长度才登记并开放按编号读回；占位过期可重领，迟到提交不得写入重领区段；
> 总余量够但无足够长连续段时返回最大连续空段大小；Docker Compose 启动、`/docs` 演示；
> 交付前实测并行占段与过期重领。

## 1. 交付物

```
/workspace
├── app/
│   ├── main.py        # FastAPI 应用：路由、异常处理、CORS、后台巡检线程、根演示页、/docs
│   ├── allocator.py   # 核心：定长包文件、first-fit 空闲区间、租约/凭证、过期回收、
│   │                  #   提交围栏（锁内校验+pwrite+登记+清单原子持久化）、重启恢复
│   ├── config.py      # 环境变量配置（PACKAGE_SIZE / TTL / REAP / 开关等）
│   ├── schemas.py     # Pydantic 请求/响应模型
│   └── errors.py      # 结构化 ServiceError（HTTP 状态码 + 错误码 + 附加字段）
├── scripts/
│   ├── verify_e2e.py  # 纯标准库端到端实测：46 项检查，输出 JSON 结果
│   └── local_demo.sh  # 无 Docker 时一键起 uvicorn + 跑 E2E + 自动停服
├── tests/
│   ├── test_allocator.py  # 分配器语义/并发/过期围栏/清单重启（8 个用例）
│   └── test_api.py        # FastAPI TestClient 全链路（10 个用例）
├── Dockerfile             # python:3.11-slim + 锁定依赖 + HEALTHCHECK
├── docker-compose.yml     # 单服务 packapi，8000 端口，./data 绑定挂载，演示配置
├── requirements.txt       # 运行时依赖（锁定到本机实测版本）
├── requirements-dev.txt   # pytest / httpx（测试用）
├── .dockerignore / .gitignore
├── data/.gitkeep          # 挂载点目录；package.bin 与清单运行期生成且被 gitignore
└── README.md              # 使用手册与 API 契约
```

代码约 2700 行（含测试与脚本）。当前全部为工作区新增文件，**尚未 git commit**
（按约定仅在用户要求时提交；需要的话我可以在 `main` 上提交并附 Co-Authored-By）。

## 2. 需求 → 实现对照

| 需求 | 实现位置与方式 |
| --- | --- |
| 瓦片写入同一个**定长离线包** | `PackageStore` 打开 `PACKAGE_PATH`（默认 `data/package.bin`，Compose 内 `/data/package.bin`），启动时 `ftruncate`/`posix_fallocate` 到 `PACKAGE_SIZE`（默认 64 MiB）；所有瓦片用 `os.pwrite` 写到申领 `offset`，读回用 `os.pread` |
| 凭**瓦片编号 + 字节数**申领连续空段 | `POST /api/v1/claims`（`ClaimRequest{tile_id,size,ttl_seconds?}`）→ `PackageStore.claim()`；别名 `POST /api/v1/segments/claim`、`POST /api/v1/claim` |
| 返回**文件偏移**和**限时写入凭证** | 响应含 `offset/length/end` 与 `write_token`（`secrets.token_urlsafe(24)`，仅返回一次）、`reservation_id`、`expires_at`（UTC）、`ttl_seconds`、`write_endpoint` |
| 不同进程同时占段、区段不重叠 | 分配在 `threading.RLock` 临界区内做 first-fit 切分；客户端可以是任意进程/线程，服务端锁是唯一串行点。实测 24 线程 Barrier 并发 + 12 个独立 curl 进程风暴，偏移两两不重叠 |
| 只有按申领长度写**完整片**才登记、开放按编号读回 | 写入端点校验 `len(body)==length`（不符 → 422 `LENGTH_MISMATCH`，**不写一字节**）；校验通过才 `pwrite` 全量、算 SHA-256、写 `TileRecord` 与编号索引、持久化清单；`GET /api/v1/tiles/{id}` 与 `/data` 只认已登记记录 |
| 限时写入凭证 | 提交必须带 `X-Write-Token`（或 Bearer），`hmac.compare_digest` 恒定时间比较；TTL 用 `time.monotonic()` 截止时间，到期即 `EXPIRED` |
| 占位到期未提交可**重领** | 后台 reaper 线程（`REAP_INTERVAL_SECONDS=1s`）+ 每次 claim/commit/stats 都清扫；到期租约区段按相邻合并放回空闲链表；同长度新申领可拿回同一偏移（实测 offA=offB=0） |
| **迟到提交不得写入重领后的区段** | `commit()` 在同一把锁内先清扫再判定：旧租约 `EXPIRED` → 409 `RESERVATION_EXPIRED`，**在任何 write 之前拒绝**；即使请求体在读取期间跨过截止时间，锁内复检也会拒绝并释放。实测旧 A 凭证提交后，API 读回与直接读包文件偏移都仍是新 B 的字节 |
| 总量够但无足够长连续段 → 返回**最大连续空段大小** | first-fit 失败时计算 `total_free_bytes` 与 `largest_free_run`，返回 409 `NO_CONTIGUOUS_FREE_SEGMENT`，body 含 `largest_free_run`、`total_free_bytes`、`free_runs`、`requested_size`。实测构造 q=10 MiB、总空闲 12 MiB、最大段 8 MiB，返回 `largest_free_run=8388608` |
| Docker Compose 启动、`/docs` 演示 | `docker compose up --build` 后 `http://127.0.0.1:8000/docs`（Swagger，含中文接口说明与 binary 上传框）；根路径 `/` 另有中文流程导航页；`/openapi.json` 14 个路径 |
| 交付前核对与实测 | `pytest` 18 passed；`scripts/verify_e2e.py` 对真实 uvicorn 跑 46/46；多进程 curl 风暴；重启持久化；依赖全新目录安装验证（见第 4 节） |

### 关键正确性论证（竞态窗口）

最微妙的是「过期 → 重领 → 旧提交迟到」与「提交写入耗时」之间的竞态。
实现把**清扫、状态判定、凭证/长度校验、`pwrite`、登记、清单落盘**全部放在
同一把可重入锁内（`PackageStore.commit`）：

1. 旧提交读取请求体期间不持锁，租约可能到期、被清扫、区段被 B 重领甚至 B 已写完；
2. 旧提交进入 `commit` 后先拿锁并执行 `_sweep_locked()`，此时旧租约必为 `EXPIRED`
   （或在锁内复检 monotonic 截止时间），立即抛 409，**写操作代码不可达**；
3. 反之，若提交在截止前通过判定，则整个写入+登记持锁完成，reaper/其他申领无法在
   写入中途释放或复用该区段——不会出现两个瓦片写同一区间。

同 `tile_id+size` 的有效申领幂等返回原凭证；同一凭证同字节重复提交幂等返回原登记，
不同内容则 409 `RESERVATION_COMMITTED`。

## 3. 复现方式（评审环境）

```bash
# 路径 A：Docker Compose（任务指定路径）
docker compose up --build
# 浏览器打开 http://localhost:8000/docs 手动演示；另开终端跑：
python3 scripts/verify_e2e.py --base-url http://127.0.0.1:8000 \
    --package-file data/package.bin --out e2e-result.json

# 路径 B：无 Docker 的本地等价路径（本报告实测所用）
python3 -m pip install -r requirements.txt
bash scripts/local_demo.sh          # 自动起 uvicorn(127.0.0.1:8000) 并跑 46 项 E2E
python3 -m pip install -r requirements-dev.txt
python3 -m pytest tests -q          # 18 passed
```

Compose 内置健康检查（`/healthz`），`./data` 绑定挂载持久化包与清单；
`ENABLE_ADMIN_RESET=1` 仅为让验证脚本可清零复现，生产可在 compose 中置 `0`。

## 4. 实测记录（本沙箱真实执行结果）

环境：Debian 12 / Python 3.11.2 / x86_64；初始无 pip、**无 docker/podman 及 socket**
（详见第 5 节限制）。我在工作区内引导 pip（`.home/`，已 gitignore）并安装与
`requirements.txt` 一致的版本（fastapi 0.165.2、starlette 1.10.0、pydantic 2.14.4、
uvicorn 0.55.0、httpx 0.29.0、pytest 9.2.0），随后用与容器 `CMD` 相同的
`uvicorn app.main:app --host 0.0.0.0 --port 8000` 和与 compose 等价的环境变量实测。

### 4.1 自动化测试

- `python3 -m pytest tests -q` → **18 passed**（3.3–4.1s），无失败。
  覆盖：first-fit 偏移、越界/碎片错误体、强制到期回收同偏移、旧凭证迟到提交围栏 +
  直接 `os.pread` 验盘、错凭证/长度不符不写、幂等、清单重启恢复、40 线程并发申领不重叠、
  HTTP 全链路（raw PUT/POST、JSON base64、别名、TTL 校验、真实 1s TTL 过期重领、
  碎片 HTTP 错误体、reset 开关、404）。
- `python3 -m py_compile app scripts tests` → OK；`docker-compose.yml` 经 PyYAML 解析 →
  `services=['packapi']`。
- `pip install --target /tmp/pydeps-check -r requirements.txt`（全新目录）→ 退出 0，
  新环境 `import fastapi, uvicorn, pydantic` 版本正确，证明 Dockerfile 的依赖安装步骤可解析。
- 进一步用该**仅运行时依赖**目录（不含 pytest/httpx）以 `PYTHONPATH=/tmp/pydeps-check`
  启动 uvicorn（端口 8011，1 MiB 包）：`/healthz`、`/docs` 均 200，并完成
  claim → 4096 字节随机瓦片 PUT 写入（200，SHA 登记）→ 按编号读回 `cmp` 逐字节一致
  （RUNTIME-CLOSURE SMOKE: PASS），等价验证了容器镜像的依赖闭包与启动命令。

### 4.2 端到端实测（真实 uvicorn + 真实 HTTP + 真实 TTL 等待）

`scripts/verify_e2e.py` 对 64 MiB 包运行，最近一次（经 `scripts/local_demo.sh` 一键复现）：

```
结果：46/46 项检查通过；总耗时 4.47s
并行申领墙钟 0.053s（24 线程 Barrier），并行写入墙钟 0.148s
过期实测：TTL=2s，观测到到期耗时约 2.02s，重领偏移=0，段长=1048576
碎片数据：requested=10485760 total_free=12582912 largest_free_run=8388608
ALL E2E CHECKS PASSED（进程退出码 0）
```

关键通过项（完整日志与机器可读结果保存在本机 `.localrun/`，该目录已 gitignore）：

- `/docs` → 200 且为 Swagger UI；`/openapi.json` 含全部核心路径；`/healthz` 正常。
- **并行占段**：24 个线程在 Barrier 后同时 `POST /claims`，24/24 → 201；
  偏移唯一、排序后两两 `prev_end <= next_start`、全部落在 `[0,64MiB)`；
  写入前 `stats` 观测到 `active=24/24`；24 个并发 PUT 全部 200；
  API 按编号读回 24/24 字节一致；**直接打开宿主机包文件按偏移 pread 核验 24/24 落盘位置与内容一致**。
- **过期重领 + 迟到提交**：A 申领 1 MiB、TTL=2s（offset=0，旧 token）；
  轮询 stats 在 **2.02s** 后见到 `EXPIRED` 且区段回到空闲链；B 同长度重领 →
  `offset=0`（与 A 同一区段、新 rid/新 token）；B 写入 1 MiB 确定性字节并读回一致、
  包文件偏移内容一致；随后用 **A 的旧凭证**提交 A 的不同 1 MiB 内容 →
  `409 RESERVATION_EXPIRED`；之后 B 读回与包文件 `[0,1MiB)` 仍是 B 的 SHA
  （`be0bded6…` / 另一次运行 `1f4e640a…`），证明迟到字节未落盘；A 编号读回 404。
- **碎片最大空段**：构造 7×8 MiB + 1×4 MiB 填充、尾部留 4 MiB，令第 2 个 8 MiB 块
  2s 到期形成 8 MiB 洞；空闲段为 `[8MiB,16MiB)=8MiB` 与 `[60MiB,64MiB)=4MiB`；
  申领 q=10 MiB（`8 < 10 ≤ 12`）→ 409 且 `largest_free_run=8388608`、
  `total_free_bytes=12582912`；失败后申领 8 MiB 仍命中受害者洞偏移 `8388608`。
- **凭证/门禁/幂等**：少 1 字节 → 422 `LENGTH_MISMATCH(expected=2048,received=2047)`；
  错 token / 缺 token → 401；正确提交 SHA 匹配；同字节重放 → 200 幂等；
  元数据/读回正确；未知编号 404；JSON+base64 提交与 `/api/v1/segments/{id}/commit`、
  `/api/v1/segments/claim` 别名均可用。

证据文件（本机留存，未入库）：`.localrun/e2e-result.json`（46 项结构化结果）、
`.localrun/e2e-output.log`、`.localrun/local-demo-run.log`、`.localrun/uvicorn.log`（无 error/traceback）。

### 4.3 跨 OS 进程并行占段（额外加强证据）

在 16 MiB 干净包上用 shell 同时拉起 **12 个独立 `curl` 进程**各申领不同大小
（64 KiB…768 KiB）：12/12 → 201；偏移按服务端锁竞争顺序分配，12 个区间两两不重叠，
且恰好连续打包 `[0,5111808)`（尺寸总和 = 5,111,680），`stats` 显示 `active_reservations=12`。
日志：`.localrun/multiprocess-burst.log`。

### 4.4 重启持久化（清单恢复）

首轮 E2E 后包与清单中留有 2 片已登记瓦片（`misc-*`，偏移 62914560/62916608）。
杀掉 uvicorn 进程并以同一 `PACKAGE_PATH` 重启：`/healthz` 显示 `committed_tiles=2`、
`active_reservations=0`（未提交租约按设计清空）；两片经 API 读回与确定性生成字节
**逐字节一致**、SHA 一致；空闲布局精确排除清单区段
`[0,62914560)` 与 `[62916736,64MiB)`。日志：`.localrun/restart-durability.log`（PASS）。
pytest 中 `test_manifest_restart_restores_registry_and_allocation` 亦覆盖同一语义。

## 5. 环境限制（如实说明）

1. **本沙箱没有 Docker / Podman / docker socket**（`docker`、`podman`、`docker compose`
   均不存在，`/var/run/docker.sock` 无，且当前 uid=1001 无 sudo/apt 写权限），
   因此**无法在本次会话内实际执行 `docker compose up --build`**。已做的等价保障：
   - Dockerfile 为标准 `python:3.11-slim-bookworm` + `pip install -r requirements.txt`，
     锁定依赖在全新 `--target` 目录安装/导入成功；本机 Python 3.11.2 与镜像同 minor、
     所用 wheel 均为 cp311 manylinux；
   - 用与容器相同的 uvicorn 启动命令、相同的环境变量（`PACKAGE_PATH=/data` 对应本地路径、
     `PACKAGE_SIZE=67108864`、`REAP_INTERVAL_SECONDS=1`、`ENABLE_ADMIN_RESET=1`）
     完成了全部功能与并发实测；
   - Compose YAML 通过解析，端口/卷/环境/健康检查与 Dockerfile 一致。
   评审环境执行 `docker compose up --build` 即可复现第 3 节路径 A；若构建期 PyPI 不可达，
   需配置镜像源或离线 wheel。
2. `/docs` 的 Swagger UI 静态资源默认从 CDN（jsdelivr）加载；接口与 `/openapi.json`
   不依赖 CDN，离线浏览器环境下文档页面样式可能降级（API 本身全部可用）。如需完全离线，
   可后续把 `swagger-ui-dist`  vendoring 到 `app/static` 并自定义 `/docs`。
3. 当前写入端点把请求体读入内存后一次性 `pwrite`（本地切片瓦片通常 KB–MB 级，足够）；
   对 GB 级单片/超高并发大上传，后续可改为分块流式写入 + 每租约写会话。
4. 服务面向可信本地网络，未做身份鉴权与 TLS；写凭证是租约级 bearer 密钥（随机 256bit 级），
   但申领/读回/统计端点本身开放。需要跨机部署时应前置鉴权/反向代理。
5. 清单为包旁侧 JSON（原子替换）；定长 `package.bin` 本身是裸瓦片容器（无自定义文件头/索引）。
   若离线包要求单文件自描述，可把索引改为包内保留区或在导出时打包成 tar/容器格式。
6. TTL 最小粒度为秒、到期判定为惰性 + 1s 巡检；极端准时性不保证（语义上只要求“到期后可重领、
   迟到提交必拒”，已满足且有实测）。
7. Dockerfile 默认以 root 运行以规避不同宿主 `./data` 属主与非 root uid 不匹配导致的首启写失败；
   生产硬化可创建非 root 用户并 `chown` 宿主数据目录（代码与健康检查无需改动）。

## 6. 改动核对

- `git status`：新增 `app/`（5 个模块）、`scripts/`（2 个）、`tests/`（2 个）、
  `Dockerfile`、`docker-compose.yml`、`requirements.txt`、`requirements-dev.txt`、
  `.dockerignore`、`.gitignore`、`README.md`、`DELIVERY.md`、`data/.gitkeep`。
- 运行期产物（`data/package.bin`、`*.manifest.json`、`.home/`、`.localrun/`、
  `__pycache__/`、`.pytest_cache/`）均被 `.gitignore` 忽略，不会进入交付。
- 自测最终状态：**pytest 18 passed；E2E 46/46；多进程风暴 12/12；重启恢复 PASS；
  服务日志无 error/traceback；所有临时测试服务已停止，端口 8000 已释放。**
