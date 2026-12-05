# 施工噪声告警改派 · 报送与取数服务（含日报延迟回测）

Flask 网页 + JSON API。**Parquet 按街道存明细，SQLite 管理提交、检索与回测影响记录**，
满足告警改派后区县仍按「街道 × UTC 日期」分头取数、并回算「日报延后 N 天能少补发多少次」的要求。

## 一、做成的功能

### 报送与撤回
- **成批报送**：每批是一个 JSON 数组，每条含
  `alarm_no`（告警号）、`revision`（整数修订号，≥1）、`street`（报送街道）、
  `event_time`（UTC 时刻，ISO 8601；不带时区时按 UTC 处理）、`sound_level`（声级，有限数值）。
- **撤回只填两字段**：`alarm_no` + `revision`，多填字段整批退回。
- **更正可换街道、可换 UTC 日**：直接用更高 `revision` 报送新归属；系统以每个告警号的
  最高修订为准，明细只在**现行归属**（现行街道 + 现行 UTC 日）出数，旧街道/旧日不再出数。
- **撤回的告警不出数**：撤回是该告警号的一种最高修订（tombstone），任何街道/日期都查不到。
- **迟到旧版仍留档**：低修订后到不会覆盖现行最高修订，但完整保存在 `alarm_entries`，
  可在 `/state` 页查看；旧归属不产生出数文件。
- **同号同修订原样重传只计一次**：按整批内容哈希去重（与记录顺序无关），
  返回 `duplicate`，不重复留档、不重建 Parquet。
- **内容冲突整批退回**：同号同修订内容不一致（含批次内部冲突）→ HTTP 409，
  同批所有记录都不入库；**字段校验不过** → HTTP 400，同样整批退回。
- **写入失败整批退回**：SQLite 事务回滚 + 半成品 Parquet 删除，已提交数据照旧供数
  （可用环境变量 `NOISE_FAULT_AFTER_WRITE=1` 注入故障自测）。

### 取数
- 按 `street` + `utc_date`（`YYYY-MM-DD`）查询；
- **每次查询只打开所查街道的现行 Parquet 文件**（SQLite 先查指针，再只读这一个文件，
  带 `event_date` 谓词下推）；
- 所有查询都跟同一份已提交数据走：未提交事务写的文件没有指针，外部不可见。

### 网页
- `/` 报送/撤回/查询三个面板，内置 4 组报送样例 + 1 组撤回样例（一键填入），
  可直接试「改街道」和「撤回」；
- `/state` 查看批次流水（含退回原因）、全量版本留档、现行归属、各街道 Parquet 指针、
  回测影响记录补建进度；
- `/backtest` **日报延迟回测页**（详见下节）；
- 表单与 JSON API 共用同一套存储逻辑。

### 日报延迟回测（`/backtest`）
区县按「街道 × UTC 日」每天出日报、**空报也发**；某街道日的有效明细在日报发出后变化，
就得补发一次。回测回答：统一延后 N 天截数，能少补发多少次。

- **入参**：UTC 日期段（起止 `YYYY-MM-DD`）、多个**非负整数**延迟天数（逗号/空格分隔）、
  参考受理批号（留空默认最新受理批；必须是受理批，退回批/不存在批号返回 400）。
- **影响记录怎么来**：按每个告警号的**最高修订**，顺序回放每个受理批生效前后的有效明细，
  只登记「有变化的街道 × UTC 日」——
  - 改派换日：新旧归属各记一条（`move`）；
  - 撤回：只记旧归属（`withdraw`）；
  - 街道日不变但明细内容（声级/时刻/修订）变化：记一条（`content`）；
  - 新出现/恢复出数：记 `add`；**同批同街道同日只记一次**。
  - 批内中间状态、**迟到旧版**（不推进最高修订）、**原样重传**（不产生新留档）、
    **退回批**一律不计。
- **截数与统计**：每档截数时刻 = **事件日次日 UTC 零点 + N 天**；统计参考批号以内、
  在截数时刻**之后**登记的批次所导致的补发（恰好截数时刻登记不计）。输出每档
  「补发总次数 / 受影响街道日数 / 较上一档再减少次数」，并可展开逐街道日明细
  （致因批次、登记时刻、截数时刻、变化类型）。
- **参考批约束**：参考批的登记时刻不得早于任一档位的实际截数时刻，否则请求无效（400），
  避免把尚未观察完整的窗口当成结论。
- **可复算**：固定参考批号时，结果只依赖已落库留档与影响记录，重复请求结果逐字节一致。
- **增量补建（旧库免重报）**：影响记录落库在 `bt_impact_records`，水位记录在
  `bt_build_state`，回测状态机在 `bt_alarm_heads`。后台线程按受理批顺序增量回放，
  **已处理批次不重扫**；报送可并行进行，重启后从水位接着补，不漏计、不重计。
  补建未完成时回测返回 **HTTP 202 `building`** 与进度，绝不把未补齐的结果当完整；
  网页端自动轮询，补齐后渲染完整结果。也可 `POST /api/backtest/backfill` 手动推进。

## 二、存储设计

| 存储 | 职责 |
| --- | --- |
| SQLite `batches` | 批次流水，accepted/rejected 及退回原因、请求哈希 |
| SQLite `alarm_entries` | 全量版本留档（含迟到旧版、撤回 tombstone），主键 `(alarm_no, revision)`，内容哈希冲突检测 |
| SQLite `alarm_heads` | 每个告警号的现行最高修订与现行归属/动作 |
| SQLite `street_files` | 街道 → 现行 Parquet 文件路径/版本指针 |
| Parquet（每街道一文件） | 现行有效明细：`alarm_no, revision, street, event_time(UTC), event_date, sound_level` |
| SQLite `bt_build_state` | 回测补建水位（已处理到的最大受理批号），重启续建依据 |
| SQLite `bt_alarm_heads` | 回测自建的最高修订状态机（与在线出数链路隔离，只读留档） |
| SQLite `bt_impact_records` | 影响记录：`(batch_id, street, event_date)` 主键去重 + 变化类型，回测复用、不重扫 |

提交流程（单写事务，`BEGIN IMMEDIATE` 串行化，gunicorn 单 worker 多线程）：

1. 整批先在内存做字段校验，任一不过直接退回；
2. 事务内做幂等判断与同号同修订内容哈希冲突检查；
3. 写 `alarm_entries`/推进 `alarm_heads`，只收集**真正受影响的街道**
   （新归属街道 + 改派/撤回前的旧街道）；
4. 受影响街道各写一份**新版本不可变 Parquet**（先 `.tmp` 再原子 `rename`），
   并在同一事务内切换 `street_files` 指针；
5. 事务提交成功后才删除被替换的旧文件；任何一步失败则回滚并清理半成品，旧数据继续供数。

## 三、启动方式

### Docker Compose（推荐）

```bash
docker compose up --build
# 打开 http://localhost:8000        报送/取数
#      http://localhost:8000/backtest  日报延迟回测
```

数据持久化在宿主目录 `./data`（SQLite + Parquet + 回测影响记录）。健康检查：`GET /healthz`。
回测补建线程默认开启（`NOISE_BACKTEST_WORKER=1`，轮询间隔 `NOISE_BACKTEST_INTERVAL` 秒），
容器重启后自动从水位续建。

### 本地直接运行（无 Docker 时）

```bash
python3 -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt
NOISE_DATA_DIR=./data python -m app.wsgi     # 开发服务器
# 或 gunicorn --bind 0.0.0.0:8000 --workers 1 --threads 8 app.wsgi:app
```

## 四、HTTP / JSON API

| 方法与路径 | 说明 |
| --- | --- |
| `POST /api/submit` | 成批报送，body 为记录数组 |
| `POST /api/submit/withdraw` | 成批撤回，body 仅含 `alarm_no`/`revision` |
| `POST /api/query` | 表单参数 `street`、`utc_date`，返回该街道当日明细 |
| `POST /api/backtest` | 回测：`start_date`、`end_date`、`delays`、可选 `ref_batch_id`；补建中返回 202 |
| `GET  /api/backtest/progress` | 回测影响记录补建进度（水位/最新受理批/是否补齐） |
| `POST /api/backtest/backfill` | 手动推进一轮增量补建，返回处理批次数与进度 |
| `GET  /api/state` | 批次/留档/现行归属/Parquet 指针/补建进度全量视图 |
| `GET  /healthz` | 健康检查 |

同路径去掉 `/api` 前缀（`/submit`、`/submit/withdraw`、`/query`、`/backtest`）即网页表单入口。
回测网页在收到 202 时自动每秒轮询，补齐后展示完整结果。

报送示例：

```json
[
  {"alarm_no": "A-1001", "revision": 1, "street": "朝阳门街道",
   "event_time": "2026-12-05T01:12:30Z", "sound_level": 78.4}
]
```

改派（换街道+换日，修订号加 1）：

```json
[
  {"alarm_no": "A-1001", "revision": 2, "street": "建国门街道",
   "event_time": "2026-12-06T02:20:00Z", "sound_level": 79.9}
]
```

撤回：

```json
[{"alarm_no": "A-1001", "revision": 3}]
```

## 五、自测

```bash
python -I scripts/selftest.py            # 11 个报送/取数端到端用例
python -I scripts/selftest_backtest.py   # 14 个回测/补建端到端用例
python -I scripts/inspect_parquet.py <parquet目录> <文件名>   # 直读 Parquet 巡检
```

报送套件覆盖：分头取数、乱序幂等、同键冲突/批内冲突整批退回、改街道换日只在新归属出数、
迟到旧版留档不出数、撤回与撤回幂等、字段校验、故障注入回滚无孤儿文件、
查询只打开目标街道文件（mock `read_table` 断言）、网页路由渲染、并发 10 批次串行一致性。

回测套件覆盖：影响记录语义（改派换日计新旧归属、撤回计旧归属、内容变化、新增/恢复、
同批同街道日去重）、迟到旧版/原样重传/退回批不计、各延迟档补发次数与受影响街道日数手算对照、
截数边界（恰好截数登记不计）、参考批早于截数/退回批/不存在批拒绝、固定参考批可复算、
UTC 日段过滤、增量补建不重扫、模拟重启续建、补建期间并行报送不漏不重、未补齐返回 202、
后台 worker 自动补建、旧库免重报补建、回测页与 API 路由渲染。

> 本机若没有系统级 pip，可 `pip install --target=.pydeps -r requirements.txt`，
> 两个自测脚本会自动从仓库内 `.pydeps` 引导依赖（容器内无此目录，行为不变）。

## 六、未完成项 / 已知边界

- 当前环境没有 Docker 守护进程，**镜像未在本机实际构建运行**；已校验 compose/Dockerfile
  语法，并在等价的本地 gunicorn（单 worker 多线程，与容器同一启动命令）完成全部功能与
  HTTP 端到端自测，首次 `docker compose up --build` 需联网拉取 `python:3.12-slim` 与依赖包。
- 回测统计依赖 `batches.created_at` 作为批次登记时刻（报送事务内写入的 UTC 时间）；
  若手工改库时间需自行保证单调可信。
- 未做身份认证/鉴权与多租户隔离（需求未提及）。
- 单节点单工作进程 + SQLite 写锁，适合本场景的成批串行报送；未做分库分表/水平扩展。
- Parquet 为每街道全量重写的现行快照（不可变版本化 + 指针切换），街道数据量极大时
  可演进为分区增量文件，接口语义不变。
- 回测结果不做持久化缓存（影响记录已持久化，回测仅做轻量聚合）；超大日段下可再加结果表，
  语义不变。
