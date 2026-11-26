# CI 构建 OOM 查询 + 诊断日志冻结取样 API（cgroup v2）

本服务包含两块围绕“每个构建独占一个 Linux cgroup v2 组”的能力：

1. **OOM 判定**：接收运行器在进程启动前/退出后的通知，采样
   `memory.events.local` 的 `oom_kill`，给出可追溯的 OOM 结论。
2. **诊断日志冻结取样（本次新增）**：构建还在改写诊断文件时，值班员按构建号
   取一份“暂停写入瞬间”的 `diagnostic.log` 副本。服务独占 `cgroup.freeze`，
   以 `cgroup.events` 的 `frozen` 值确认冻结/解冻，并完整处理 5 秒截止、
   读失败、构建退出、客户端断开、解冻待恢复、重启续做与换组隔离。

---

## 诊断日志冻结取样（cgroup.freeze）

### 文件布局

运行器按 **cgroup 组 ID** 在配置的工作根目录下分开存放文件：

```
<WORK_ROOT>/<cgroup_id>/diagnostic.log     # 唯一会被取的文件，普通文件，上限 1 MiB
```

- 固定文件名 `diagnostic.log`；最终以 `open(O_NOFOLLOW)` + `fstat(S_ISREG)`
  确认是**普通文件**，符号链接/目录/FIFO/设备一律拒绝。
- 最多读取 `SAMPLE_MAX_BYTES`（默认 `1048576` = 1 MiB），多读 1 字节判断截断，
  响应中 `truncated=true` 且 `size_bytes=1048576`。

### 取样时序与规则（与需求逐条对应）

1. **按构建号受理**：`POST /api/v1/builds/{build_id}/diagnostic-sample`。
   构建必须已有 start 通知确认的 `cgroup_path + cgroup_id`。
2. **同组互斥**：以 cgroup ID 为键的进程内锁 + `diagnostic_samples` 持久化行。
   同一组同时只受理一次取样，并发请求立即得到 `409 sample_already_in_progress`；
   不同组可并行。
3. **先确认冻结再读**（仅对仍在运行的构建；受理前已 finish 的构建免冻结直读）：
   写 `cgroup.freeze=1` → 轮询同组 `cgroup.events` 的 `frozen==1`
   （实测会等待可配置的冻结延迟）→ 才读文件。
4. **确认解冻才返回副本**：读完先把副本原子落盘到 `SAMPLE_DIR` 并提交状态，
   再写 `cgroup.freeze=0`，轮询确认 `frozen==0` 后才返回 `200 complete`
   与副本（JSON `content_base64/content`，或 `?download=1` 原始字节）。
5. **5 秒截止**：从受理起 `SAMPLE_DEADLINE_SECONDS=5` 内未完成“冻结确认 + 读取”，
   判 `aborted/deadline_exceeded`，删除副本并解冻。
6. **读文件失败**：`diagnostic.log` 缺失 → `failed/diagnostic_missing`（HTTP 404）；
   非普通文件/符号链接 → `failed/diagnostic_not_regular`（415）；
   其它 IO 错误 → `failed/diagnostic_read_error`（500）；均会解冻。
7. **构建退出**：finish 通知经 `BuildEventHub` 即时唤醒取样协程
   （并复查 DB `finish_notified`），进行中的取样判
   `aborted/build_exited`，丢弃副本并解冻。受理前已结束的构建不适用此中止。
8. **客户端断开**：路由轮询 `request.is_disconnected()`，断开后置位事件，
   取样判 `aborted/client_disconnected`，丢弃副本并解冻；
   任务被取消时用 shield 做尽力收尾。
9. **解冻未确认 → 待恢复**：`THAW_CONFIRM_TIMEOUT` 内没等到 `frozen==0`，
   行状态置 `thaw_pending`，并持久化 `pending_final_status`
   （`complete/aborted/failed`）与副本。以下任一方式继续：
   - `POST /api/v1/diagnostic-samples/{id}/recover`（重试，幂等）；
   - 再次 `POST /api/v1/builds/{build_id}/diagnostic-sample`（自动续做未终态行）；
   - `POST /api/v1/admin/recover-pending-freezes`；
   - **服务重启**：lifespan 启动后自动扫描所有非终态行并恢复，
     之后按 `RECOVERY_INTERVAL` 周期扫描（设 0 只做启动恢复）。
10. **原组消失 / 同路径换组**：每次写 `cgroup.freeze` 前都重新实测 cgroup ID。
    组没了 → `invalid/group_disappeared`；同路径已是不同 ID 的新组 →
    `invalid/group_replaced`，**绝不向该路径写 freeze**，因此旧操作不可能
    冻结/解冻新组。身份机制与 OOM 部分相同（模拟组读 `.cgroup_id`，
    真实 cgroup 回退目录 inode）。

### 取样状态机

| status | 含义 | HTTP（POST） |
| --- | --- | --- |
| `accepted` / `freeze_wait` / `reading` / `thawing` | 进行中阶段（一般只在记录/恢复时可见） | — |
| `thaw_pending` | 读取结果与待办终态已持久化，但解冻尚未确认，等待 retry/重启 | `202` |
| `complete` | 冻结读取成功且解冻已确认，副本可下载 | `200` |
| `aborted` | 截止/构建退出/客户端断开/中断；副本已丢弃（或恢复后丢弃）并已解冻 | `504`（截止）/`409` |
| `failed` | 读文件失败；已丢弃本次结果并解冻 | `404/415/500` |
| `invalid` | 原组消失或被同路径新组替换；未对新组做任何写操作 | `410` |

### 诊断 API 摘要

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| POST | `/api/v1/builds/{build_id}/diagnostic-sample` | 发起取样；若有未终态行则续做。`?download=1` 返回字节 |
| GET | `/api/v1/builds/{build_id}/diagnostic-sample` | 该构建最近一次取样（含 base64 副本） |
| GET | `/api/v1/builds/{build_id}/diagnostic-samples` | 该构建全部取样记录 |
| GET | `/api/v1/diagnostic-samples[?build_id=]` | 取样记录列表 |
| GET | `/api/v1/diagnostic-samples/{id}` | 取样详情（含 `content_base64`） |
| GET | `/api/v1/diagnostic-samples/{id}/content` | 下载 complete 样本的原始字节 |
| POST | `/api/v1/diagnostic-samples/{id}/recover` | 重试待恢复的解冻并推进终态 |
| POST | `/api/v1/builds/{build_id}/recover-freeze` | 按构建恢复最近未完成操作 |
| POST | `/api/v1/admin/recover-pending-freezes` | 扫描恢复全部待解冻操作 |
| POST | `/api/v1/admin/faults/arm-crash-before-thaw` | 故障注入（需 `ENABLE_FAULT_HOOKS=1`） |

> 为兼容不同调用习惯，另注册了别名：
> `POST/GET /api/v1/builds/{id}/diagnostic`、
> `POST /api/v1/builds/{id}/samples/diagnostic`、
> `POST /api/v1/diagnostic-samples`（JSON body `{"build_id": ...}`）。

---

## OOM 判定规则（原有能力）


1. **开工建基线**：收到 `start` 通知时读取同组 `memory.events.local` 的
   `oom_kill` 作为基线；构建期间后台循环采样，读数只追加、永不覆盖。
2. **重复通知不重置**：重复的 `start`/`finish` 通知只追加读数与审计事件，
   生命周期首达时间、基线、结论均不会被重置（数据库层 `COALESCE` + append-only 读数表）。
3. **确认增长即留证**：同一 cgroup 组（按 cgroup ID 识别，而非路径字符串）
   任一读数的 `oom_kill` 高于基线，判定 `oom_occurred`，
   并把原始 `memory.events.local` 快照落盘到证据目录。
4. **未发生的严格条件**：没有增长证据时，**只有**当存在与开工组同 ID 的
   `finish` 读数、且其值与基线完全相同，才判定 `no_oom`；否则一律
   `unknown`（读数不足，无法判断），绝不凭路径猜测。
5. **换组隔离**：采样时若原路径上的组已被删除并重建（cgroup ID 变化），
   只记录 `sample_group_replaced` 事件，新组读数**绝不**计入旧构建；
   组被删除则记录 `sample_group_deleted`，历史读数与证据继续保留。
6. **删组/重启可查**：全部读数、事件、结论落 SQLite（WAL），证据文件落盘；
   进程重启后从数据库重算结论，构建记录依旧可查。

### cgroup 身份为什么不能只看路径

cgroup v2 上组身份是内核分配的 cgroup ID（即组目录 inode 号，运行期不复用）。
同一路径的组被删除重建后路径不变、身份已变。服务端每次读取都实测组身份，
运行器也可在通知里携带 `cgroup_id` 做交叉核对，不一致直接拒绝读数并记录事件。

> 本地无 root、无法操作真实 cgroup，样例组用普通目录模拟。普通文件系统
> （overlay/tmpfs）删除目录后会立即复用 inode，因此样例组在创建时写入
> `.cgroup_id` 代际标识文件承担“cgroup ID”角色；真实环境无此文件时，
> 读取层自动回退到目录 inode（即真实 cgroup ID），生产逻辑不受影响。

## 结论状态

| status | 含义 | 触发条件 |
| --- | --- | --- |
| `oom_occurred` | 确认发生 OOM 杀进程 | 同组读数出现 `oom_kill > 基线` |
| `no_oom` | 未发生 | 同组 `finish` 读数存在且等于基线，且全程无增长 |
| `unknown` | 无法判断 | 缺开工基线 / 缺同组退出读数 / 组被删或被换导致读数不足 |
| `in_progress` | 构建进行中 | 尚未收到退出通知，持续采样 |

## 目录结构

```
app/
  config.py       环境变量配置（含 WORK_ROOT / 1MiB 上限 / 5s 截止 / 解冻超时）
  schemas.py      Pydantic 模型与 OOM 状态常量
  cgroup.py       cgroup v2 读取层（身份识别、events 解析、freeze 写与身份守卫、路径穿越）
  runnerfiles.py  工作根文件读取：<WORK_ROOT>/<id>/diagnostic.log，普通文件 + 1MiB 上限
  events.py       进程内 BuildEventHub（finish 通知唤醒取样）
  diagnostic.py   诊断取样状态机：冻结确认/读取/解冻/截止/断开/待恢复/重启续做/换组隔离
  database.py     SQLite 持久化（builds/readings/events/diagnostic_samples）
  service.py      OOM 判定核心：通知处理、采样循环、换组隔离、证据留存、结论重算
  main.py         FastAPI 路由与生命周期（启动恢复待解冻操作）
scripts/
  cgroup_ctl.py         OOM 样例组管理（create/set/recreate/remove/stat）
  sample_group.py       可延迟生效的冻结样例组 + 持续写 diagnostic.log 的模拟运行器
  demo.py               OOM 端到端演示（5 个场景，含重启持久化）
  demo_diagnostic.py    诊断取样端到端演示（等待冻结/retry/崩溃重启恢复/断开/换组）
tests/            pytest 用例（OOM 16 + 诊断状态机 18 + 诊断 HTTP 9）
examples/
  requests.http   手工 API 请求样例（OOM + 诊断取样/恢复/故障注入）
docker-compose.yml / Dockerfile
```

## 用 Docker Compose 启动

Compose 会同时启动 `api` 与一个常驻的 **可延迟生效样例组** `sample-group`
（固定 `cgroup_id=424242`、路径 `ci/runner-diag`，冻结延迟 1.5s、解冻延迟 0.8s，
持续写 `./sample-work/424242/diagnostic.log`），无需手工建组：

```bash
# 1. 启动 api + sample-group（数据/副本在命名卷 oom-data，样例目录为 bind mount）
docker compose up -d --build

# 2. 一键跑诊断取样全部关键场景（等待冻结 / retry 解冻 /
#    崩溃重启补做解冻 / 客户端断开 / 同路径换组保护，带自动断言）
docker compose --profile diag-demo run --rm diag-demo

# 3. OOM 老演示（可选）
mkdir -p sample-cgroups
python -m scripts.cgroup_ctl create ./sample-cgroups ci/runner-main 0
docker compose --profile demo run --rm demo

# 4. 手工取样（样例组 id 固定 424242；也可直接用 examples/requests.http）
curl -s -X POST http://localhost:8000/api/v1/notifications \
  -H 'Content-Type: application/json' \
  -d '{"build_id":"build-diag-0001","lifecycle":"start",
       "cgroup_path":"ci/runner-diag","cgroup_id":424242}'
curl -s -X POST \
  http://localhost:8000/api/v1/builds/build-diag-0001/diagnostic-sample \
  | python -m json.tool
```

**演示“中断后补做解冻”**：Compose 中 api 配了 `restart: unless-stopped` 且
`ENABLE_FAULT_HOOKS=1`。先
`POST /api/v1/admin/faults/arm-crash-before-thaw`，再对一个运行中的构建取样，
服务会在副本落盘后、解冻前 `os._exit(86)`；Docker 自动重启 api，启动恢复扫描会
完成解冻并把样本置为 `complete`。详见 `examples/requests.http` 第 8 节。

## 本地裸机运行（无 Docker 时）

```bash
python -m venv --without-pip .venv   # 若发行版缺 ensurepip，先 bootstrap pip
.venv/bin/python -m pip install -r requirements-dev.txt

# 诊断取样全场景（自建临时样例目录，自动拉起/强杀/重启 uvicorn）
.venv/bin/python -m scripts.demo_diagnostic --spawn-server --port 8021

# OOM 全场景（自动拉起/重启 uvicorn，使用临时样例目录）
.venv/bin/python -m scripts.demo --spawn-server --port 8011
```

也可以手动起“延迟冻结样例组 + API”：

```bash
CGROUP_ROOT=./sample-cgroups WORK_ROOT=./sample-work \
  .venv/bin/python -m scripts.sample_group run \
  --cgroup-root ./sample-cgroups --rel ci/runner-diag --cgroup-id 424242 \
  --work-root ./sample-work --freeze-delay 1.5 --thaw-delay 0.8 &

CGROUP_ROOT=./sample-cgroups WORK_ROOT=./sample-work \
DB_PATH=./data/demo.db EVIDENCE_DIR=./data/evidence SAMPLE_DIR=./data/samples \
ENABLE_FAULT_HOOKS=1 \
  .venv/bin/uvicorn app.main:app --port 8000
```

编辑 `docker-compose.yml`：把 `CGROUP_ROOT` 改为 `/sys/fs/cgroup`，并以
**可写**方式挂载 `/sys/fs/cgroup:/sys/fs/cgroup:rw`（诊断取样需要写
`cgroup.freeze`；OOM 判定本身只读）。建议配合 cgroup v2 delegation，
仅授予容器对特定 `ci/*` 子树的写权限。运行器把 diagnostic.log 放到
`WORK_ROOT/<cgroup_id>/diagnostic.log`，并以真实相对路径发通知。

## OOM API 摘要

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| POST | `/api/v1/notifications` | 运行器开工/退出通知 |
| GET  | `/api/v1/builds` | 全部构建结论 |
| GET  | `/api/v1/builds/{build_id}` | 单构建完整证据链（读数+事件+证据文件名） |
| POST | `/api/v1/admin/sample-now` | 立即采样一次（演示/排障） |
| GET  | `/health` | 健康检查（同时回显 cgroup_root/work_root） |

通知体：

```json
{
  "build_id": "build-123",
  "lifecycle": "start",
  "cgroup_path": "ci/runner-main",
  "cgroup_id": 10000
}
```

## 配置（环境变量）

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `CGROUP_ROOT` | `/sys/fs/cgroup` | cgroup v2 根（样例用普通目录） |
| `WORK_ROOT` / `RUNNER_WORK_ROOT` | `/data/work` | 运行器工作根，诊断文件在 `<id>/diagnostic.log` |
| `DB_PATH` | `/data/oom.db` | SQLite 路径（新增 `diagnostic_samples` 表，自动建表） |
| `EVIDENCE_DIR` | `/data/evidence` | OOM 证据目录 |
| `SAMPLE_DIR` | `/data/diagnostic-samples` | 诊断副本持久化目录 |
| `SAMPLE_MAX_BYTES` | `1048576` | diagnostic.log 读取上限（1 MiB） |
| `SAMPLE_DEADLINE_SECONDS` | `5` | 受理后完成冻结确认+读取的总时限 |
| `FREEZE_POLL_INTERVAL` | `0.05` | 轮询 `cgroup.events frozen` 的间隔 |
| `THAW_CONFIRM_TIMEOUT` | `5` | 等待解冻确认的时限；超时进 `thaw_pending` |
| `RECOVERY_INTERVAL` | `15` | 待恢复解冻周期扫描；`0` 表示只做启动恢复 |
| `ENABLE_FAULT_HOOKS` | `0` | 开启崩溃注入/进程自退管理接口（仅演示） |

## 测试与实测

```bash
.venv/bin/python -m pytest -q
# 43 passed
```

- 原有 16 个 OOM 用例全部保持通过（events 解析、换组身份、路径穿越、四种结论、
  重复通知不重置、谎报 ID 拒绝、删组留证、重启重算、HTTP 全链路）。
- 新增 `tests/test_diagnostic.py` 18 个：等待 frozen 确认、已结束构建免冻结、
  同组并发 `SampleBusyError`/异组并行、冻结等待超时与慢读超时的丢弃+解冻、
  文件缺失/符号链接拒绝、1 MiB 截断、构建退出中止、客户端事件中止、
  `thaw_pending`→retry、**全新实例 + 同一 DB 的重启恢复**、
  崩溃在 freeze_wait 的恢复落 aborted、组消失 invalid、同路径换组绝不写新组、
  freeze 写身份守卫。
- 新增 `tests/test_diagnostic_api.py` 9 个：JSON/下载/详情/内容路由、
  body 建单与别名、404/409、**TestClient 多线程真实并发 409**、
  **finish 通知经 HTTP 中止进行中取样**、202→recover 端点、故障钩子开关、
  管理恢复端点。
- `scripts/demo_diagnostic.py --spawn-server` 五个端到端场景在本机实测全部 PASS
  （冻结等待约 1.24s、副本为实时日志严格前缀；retry 补解冻；
  `os._exit(86)` 强杀后重启自动 complete 且副本可下载；
  真实 socket 断连落 `client_disconnected` 并解冻；换组 invalid 且新组 freeze=1
  不被改写）。OOM 老演示 `scripts/demo.py` 五个场景复测仍全部通过。

> 说明：当前开发沙箱没有 Docker/Podman，也禁止了 `kill(2)` 信号，因此
> `docker compose up` 未能在本环境实际启动；`docker-compose.yml` 已通过 YAML
> 结构校验，容器内等价路径由上述裸机 uvicorn + 模拟组全场景实测覆盖。
> 受限沙箱里演示脚本通过故障自退接口回收测试服务器；普通环境使用正常 SIGTERM。

