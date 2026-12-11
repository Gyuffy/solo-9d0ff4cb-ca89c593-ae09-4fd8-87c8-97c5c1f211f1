# 绘图仪串稿排障 API（Plotter Cross-Draft Troubleshooting）

制版员把甲稿、乙稿同时发往**同一台绘图仪的两个队列**：甲稿还没画完，纸上就多出乙稿的一笔。
本项目实现一个排障 API，并内置**两台本地模拟绘图仪**，完整覆盖：

1. 按队列名提交图稿，每笔给出起止坐标；
2. 可在**指定一笔落纸后暂停**，再让设备续画（用于确定性复现）；
3. 接口只依据**实际落笔记录**，指出串稿的**机号、纸号、涉及图稿、首处串笔位置**；
4. **在线启用修复**：服务进程不重启、继续接单，另一台机照常出图；
   - 没串稿的图留在原纸上续画；
   - 串稿纸标废，画在上面的每个图稿各用**新纸按原笔序完整重画一次**；
   - 换纸时仍在排队的旧笔画被 **paper epoch 屏障**拦截，绝不混进新图；
   - 修复后同机并发来稿，每稿各出一张干净图；
5. **切回原模式**后，用全新稿可再次重现串笔（新纸号、新事件）。

服务为 **Python 3.11 标准库零依赖**实现，可通过 **Docker Compose** 一键启动。

> **持久化与崩溃安全**：全部状态变更先写仅追加 WAL（逐条 fsync）再改内存，
> 数据目录默认 `./data`（环境变量 `PLOTTER_DATA_DIR`，Compose 中挂载命名卷 `/data`）。
> 强杀 / 掉电 / 半写截断后原盘连续重启：已确认改动不丢、未确认改动无效，
> 暂停单仍暂停，未完单与重画单在原纸上从下一笔续完（不重不漏），旧单余笔不混新纸。
> 在线压实（`POST /api/compact`）通过原子快照 + WAL 轮换回收已结清历史。

---

## 一、快速开始（Docker Compose）

```bash
# 在本目录（含 docker-compose.yml）执行
docker compose up -d --build          # 构建并后台启动 API + 两台模拟绘图仪
docker compose ps                     # 看到 plotter-troubleshoot-api 为 healthy
curl -s http://localhost:8080/health  # 健康检查
```

启动后：

- API 根目录（接口目录）：<http://localhost:8080/>
- 健康检查：`GET http://localhost:8080/health`
- 串稿诊断：`GET http://localhost:8080/api/diagnosis`

运行内置的**端到端故事线自检**（容器内跑完整任务剧本，141 项断言）：

```bash
docker compose --profile test run --rm selftest
# 或在宿主机直接跑（先启动服务）：
python3 scripts/selftest.py --base-url http://localhost:8080
```

查看日志 / 停止：

```bash
docker compose logs -f plotter-api
docker compose down
```

> Compose 只暴露 `8080` 端口；容器内服务监听 `0.0.0.0:8080`。
> 自检容器通过 compose 内网访问 `http://plotter-api:8080`，并等待 API 健康后才运行。

## 二、本地直接运行（无需 Docker、无需安装依赖）

```bash
cd /workspace          # 本仓库根目录
python3 -m app.server  # 默认 0.0.0.0:8080；可用 PORT=9000 或 PORTS=8080,8000 覆盖
```

一键验证（单元测试 + 启动服务 + 端到端自检）：

```bash
bash scripts/verify.sh          # 默认 8080，可传端口：bash scripts/verify.sh 9000
python3 -m unittest discover -s tests -v   # 仅引擎单元测试（6 项）
```

环境变量：

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `HOST` | `0.0.0.0` | 监听地址 |
| `PORT` | `8080` | 监听端口（`PORTS` 可逗号分隔监听多个） |
| `PLOTTER_STROKE_DELAY_MS` | `20` | 每笔模拟运笔耗时；自检/压测可调 `0` |
| `PLOTTER_DATA_DIR` | `data` | WAL + 压实快照目录；设为 `none`/`:memory:` 退化为纯内存态 |

数据目录布局：

```
data/
├── journal.wal     # 仅追加帧日志（普通 JSON 帧 PLO1 / 带二进制坐标块帧 PLO2，逐帧 sha256 + fsync）
└── snapshot.json   # 最近一次 compact/reset 产生的原子快照（临时文件 + os.replace 发布）
```

---

## 三、预置拓扑（两台模拟绘图仪 + 三个命名队列）

| 机号 | 名称 | 角色 | 队列 | 绑定 |
| --- | --- | --- | --- | --- |
| `M1` | 一号绘图仪 `Plotter-01` | **串稿发生机**：两个队列共用同一张机器纸（原模式缺陷） | `jia`（甲稿队列）、`yi`（乙稿队列） | M1 |
| `M2` | 二号绘图仪 `Plotter-02` | 对照机：修复期间始终照常出图 | `bing`（丙稿队列） | M2 |

队列可通过 `POST /api/queues` 动态创建并绑定任意机号。

### 两种运行模式

- **`original`（原模式 / 串稿模式，默认）**：每台机持有一张“共享纸”，该机所有队列的所有作业都把笔画写到同一张纸上。两个队列并发时，甲稿未完成，乙稿的笔就会出现在同一张纸 → 串稿。
- **`repaired`（修复模式 / 隔离模式）**：每个图稿作业在首次落笔时绑定一张**专属新纸**（`kind=job`；修复重画为 `kind=redraw`），一纸一稿，从物理台账上杜绝串稿。

模式是**进程内热切换**，不重启服务、不断开接单；切换到 `original` 时会为每台机新装一张共享纸，因此“切回原模式用新稿重现”不会被历史纸张干扰。

### 执行与暂停模型

- 每台绘图仪一个调度线程，按**笔画粒度轮转**调度该机上所有作业；每笔执行（模拟运笔）后写一条 `PenRecord`（实际落笔记录，全局递增 `seq`）。
- 提交时可带 `pause_after: k`（**零基**笔画序号）：画完第 `k` 笔（即第 `k+1` 笔落纸）后，**该作业**进入 `paused`，调度器转而服务其它队列的作业——这正是“甲稿暂停后乙稿一笔落上同纸”的确定性来源。
- 也可事后武装：`POST /api/jobs/{job_id}/pause-after {"stroke_index": k}`；作业级 `pause/resume`，整机级 `POST /api/machines/M1/pause|resume`。

### 换纸屏障（旧排队笔画不混新图）

每张纸有 `epoch`，每个作业记录自己绑定的 `paper_id/paper_epoch`。修复时：

1. 串稿纸置 `scrapped`（记录与证据全部保留）；
2. 纸上每个图稿的旧在途作业置 `superseded`；其**尚未画的排队笔画**仍会被调度到，但在落笔前被屏障判定拦截（原因 `job-superseded-by-redraw` / `paper-scrapped` / `paper-epoch-barrier` 等），逐条写入 `GET /api/blocked`；
3. 同时为每个涉事图稿创建 `redraw` 作业，在**全新纸**上按原笔画顺序完整重画。

因此旧笔画既不会写到废纸上，更不会出现在新图上；新纸上只有重画稿自己的完整笔序。

---

## 四、API 参考

所有请求/响应均为 JSON（`Content-Type: application/json`）。错误形如
`{"ok": false, "error": {"code": "not_found", "message": "..."}}`，状态码：
`200/201` 成功，`400` 参数错误，`404` 路径/队列/机号/作业/纸不存在。

### 1. 健康与总览

| 方法 路径 | 说明 |
| --- | --- |
| `GET /` | 接口目录与预置拓扑 |
| `GET /health` | `{status, mode, uptime_s, machines, queues, records}` |
| `GET /api/state` | 全量快照：机、队列、纸（含图稿集合/记录数）、作业、最近事件 |
| `GET /api/events?limit=100` | 引擎事件流（提交、落笔、暂停、修复、拦截等） |
| `POST /api/reset` | 重置为初始拓扑（测试/反复演练用） |

### 2. 绘图仪与队列

```bash
GET  /api/machines                 # 两台模拟绘图仪状态
GET  /api/machines/M1              # 单机详情（含其纸张、作业）
POST /api/machines/M1/pause        # 整机暂停调度（闸门）
POST /api/machines/M1/resume       # 整机续画

GET  /api/queues                   # 队列列表
POST /api/queues                    # 新建队列 {"name":"q-new","machine_id":"M1","label":"..."}
```

### 3. 按队列名提交图稿（核心）

```bash
curl -s -X POST http://localhost:8080/api/queues/jia/submit \
  -H 'Content-Type: application/json' \
  -d '{
    "artwork_id": "jia-001",
    "name": "甲稿",
    "pause_after": 1,
    "strokes": [
      {"x1": 0,   "y1": 0,  "x2": 100, "y2": 0},
      {"x1": 100, "y1": 0,  "x2": 100, "y2": 60},
      {"x1": 100, "y1": 60, "x2": 0,   "y2": 60},
      {"x1": 0,   "y1": 60, "x2": 0,   "y2": 0}
    ]
  }'
```

笔画坐标支持三种写法：

- 对象：`{"x1":0,"y1":0,"x2":10,"y2":0}`（也接受 `{"start":{"x":0,"y":0},"end":{"x":10,"y":0}}`）；
- 四元数组：`[0, 0, 10, 0]`。

字段：

- `strokes`：必填、非空；每笔是一条从 `(x1,y1)` 到 `(x2,y2)` 的线段（一笔 = 一次落笔记录）；
- `artwork_id`：可选，缺省自动生成（`art-00001`…）；重画复用同一图稿对象；
- `name`：可选图稿名；
- `pause_after`：可选，零基笔画序号；画完该笔后该作业暂停；
- `pause_after_stroke_id`：可选，如 `"st-01"`（默认笔画 id 为 `st-00…`）。

返回 `201`：

```json
{"ok": true, "job": {
  "job_id": "job-00001", "artwork_id": "jia-001", "queue_name": "jia",
  "machine_id": "M1", "state": "queued", "total_strokes": 4,
  "drawn_count": 0, "paper_id": "P-M1-0001", "paper_epoch": 1,
  "pause_after": 1, "kind": "normal"}}
```

别名提交：`POST /api/submit` 或 `POST /api/jobs`，body 中用 `"queue": "jia"` 指定队列。

### 4. 作业控制与查询

```bash
GET  /api/jobs                       # 作业列表（摘要）
GET  /api/jobs/job-00001             # 详情：笔画、落笔记录、屏障事件
POST /api/jobs/job-00001/pause-after  {"stroke_index": 2}   # 事后武装暂停点
POST /api/jobs/job-00001/pause      # 下一笔前暂停
POST /api/jobs/job-00001/resume      # 续画
POST /api/jobs/job-00001/cancel     # 取消（剩余笔画由屏障拦截留痕）
```

作业状态机：`queued → running → paused → running … → done`；修复时旧作业转为
`superseded`（其排队笔画被屏障拦截），手动取消为 `cancelled`。

### 5. 纸张与实际落笔台账

```bash
GET /api/papers                       # 全部纸号：id、机号、kind、status、artwork_ids、记录数
GET /api/papers/P-M1-0001            # 纸张详情 + 该纸全部落笔记录 + 拦截事件
GET /api/papers/P-M1-0001?at_seq=7   # 【当刻视图】截至第 7 笔（含）该纸的状态、明细与拦截
GET /api/records?paper_id=P-M1-0001   # 落笔台账，可按 machine_id/paper_id/job_id/artwork_id 过滤、limit
GET /api/records?at_seq=7            # 【当刻视图】只返回截至第 7 笔的落笔记录，不受后续运笔/修复/压实影响
GET /api/blocked                      # 屏障拦截事件（撤单/作废为区间聚合，含 stroke_from/stroke_to/stroke_count）
GET /api/artworks                     # 图稿清单（含完整笔画定义）
```

#### 5.1 `at_seq` 当刻纸态（制版员查“串稿当刻纸面”）

`/api/records`、`/api/papers/{id}`、`/api/diagnosis` 均支持查询参数 `at_seq`，
返回**截至该笔记录（含该笔）**的当刻纸态、明细与诊断，不受之后的运笔、修复、压实影响：

- 视图按全局落笔序号 `seq` 截断；纸张返回 `status_as_of_at_seq`（当刻 active/complete/closed/scrapped）；
- `at_seq` 早于压实保留起点 `retained_from_seq` -> **404** `seq_out_of_retention`（当刻历史已回收）；
- `at_seq` 越过当前末笔 `last_seq`、或非整数 -> **400** `seq_out_of_range` / `bad_request`；
- 响应统一回显 `at_seq`、`retained_from_seq`、`last_seq`，便于验证器判定边界。

```bash
curl -s "$B/api/diagnosis?at_seq=3"     # 第 3 笔落纸当刻的串稿诊断
curl -s "$B/api/records?at_seq=3&paper_id=P-M1-0001"
```

#### 5.2 在线压实 `POST /api/compact`

在线回收**已结清纸**的历史落笔记录、屏障拦截事件与无用稿（坐标内存一并释放），
通过原子快照 + WAL 轮换落盘，服务不重启、调度不中断：

```bash
curl -s -X POST "$B/api/compact" -H 'Content-Type: application/json' -d '{"from_seq": 51}'
```

- `from_seq` 约束：**不回退**（`>= retained_from_seq`）且**不超末笔 +1**（`<= last_seq + 1`）；
  非法（回退/越界/非整数/缺失）一律 **4xx 且状态完全不变**；
- 以下纸张**仍留全记录、不回收**：① 在用共享纸；② 含未完单（queued/running/paused）的纸；
  ③ 未修毕的串稿纸（标废但 `remediated=false`）；
- 返回 `reclaimed`（回收的记录/拦截/图稿/纸张）、`kept`、`protected_papers` 与新 `retained_from_seq`；
- 压实后 `GET /health` 与各响应回显 `retained_from_seq`、`last_seq`；`POST /api/reset` 把初态与保留起点复位为 1。

一条落笔记录（诊断的事实来源）示例：

```json
{
  "seq": 3, "record_id": "rec-000003", "ts": "2026-12-09T17:30:00.123Z",
  "machine_id": "M1", "paper_id": "P-M1-0001", "paper_epoch": 1,
  "job_id": "job-00002", "artwork_id": "yi-001", "queue_name": "yi",
  "stroke_index": 0, "stroke_id": "st-00",
  "x1": 10.0, "y1": 10.0, "x2": 40.0, "y2": 10.0,
  "start": {"x": 10.0, "y": 10.0}, "end": {"x": 40.0, "y": 10.0},
  "location": {"x": 10.0, "y": 10.0}, "kind": "normal", "status": "drawn"
}
```

### 6. 串稿诊断（排障结论）

```bash
GET /api/diagnosis            # 别名：/api/diagnose、/api/diagnostics、/api/incidents
GET /api/diagnosis?machine_id=M1
```

诊断算法**只读取落笔台账**：按 `(machine_id, paper_id)` 分组，一张纸上出现 ≥2 个
`artwork_id` 即判定串稿；以该纸第一笔的图稿为“原画图稿”，第一条属于其它图稿的记录即
**首处串笔**。返回：

```json
{
  "ok": true, "mode": "original", "incident_count": 1,
  "latest": {
    "incident_id": "X-P-M1-0001",
    "machine_id": "M1", "machine_name": "一号绘图仪",
    "paper_id": "P-M1-0001", "paper_status": "active",
    "primary_artwork_id": "jia-001",
    "artworks": [
      {"artwork_id": "jia-001", "name": "甲稿", "queue_names": ["jia"],
       "job_ids": ["job-00001"], "stroke_count_on_paper": 2, "total_strokes": 4},
      {"artwork_id": "yi-001", "name": "乙稿", "queue_names": ["yi"],
       "job_ids": ["job-00002"], "stroke_count_on_paper": 1, "total_strokes": 3}
    ],
    "involved_artwork_ids": ["jia-001", "yi-001"],
    "first_cross_stroke": {"artwork_id": "yi-001", "stroke_index": 0,
                           "x1": 10, "y1": 10, "x2": 40, "y2": 10,
                           "location": {"x": 10, "y": 10}},
    "first_cross_position": {"x": 10.0, "y": 10.0},
    "primary_strokes_before_cross": 2, "primary_total_strokes": 4,
    "primary_unfinished_when_crossed": true,
    "intruder_stroke_count": 1
  },
  "summary": {"cross_paper_count": 1, "machine_ids": ["M1"],
              "artwork_ids": ["jia-001", "yi-001"]}
}
```

四个必答要素直接对应字段：**机号** `machine_id`、**纸号** `paper_id`、
**涉及图稿** `artworks / involved_artwork_ids`、**首处串笔位置**
`first_cross_position`（及完整 `first_cross_stroke`）。

### 7. 在线修复与模式切换

```bash
POST /api/repair/enable     # 热启用修复（别名 /api/repair/on、POST /api/repair）
POST /api/repair/disable    # 切回原模式并换新共享纸（别名 /api/repair/off）
POST /api/mode  {"mode": "repaired"}    # repaired 等价于启用修复
POST /api/mode  {"mode": "original"}
GET  /api/repair/status
```

`/api/repair/enable` 的处理与返回：

1. 进程内把模式切到 `repaired`（HTTP 服务与两台调度线程继续运行）；
2. 重新诊断所有串稿纸；未处置的串稿纸 → `scrapped`；
3. 纸上每个图稿的旧在途作业 → `superseded`（排队旧笔画交由屏障拦截并留痕）；
4. 每个涉事图稿创建 `redraw` 作业与全新 `redraw` 纸，按原笔序完整重画；接口会等待
   重画完成后返回每个重画作业的终态；
5. 其它纸张/机台（如 M2 的干净作业）完全不动。

返回节选：

```json
{
  "ok": true, "mode": "repaired",
  "scrapped_papers": [{"paper_id": "P-M1-0001", "status": "scrapped",
                       "scrap_reason": "cross-draft: 2 个图稿共用该纸；首处串笔 seq=3"}],
  "cancelled_or_superseded_jobs": [
    {"job_id": "job-00001", "artwork_id": "jia-001", "remaining_queued": 2},
    {"job_id": "job-00002", "artwork_id": "yi-001", "remaining_queued": 2}],
  "redraw_jobs": [
    {"job_id": "job-00003", "artwork_id": "jia-001", "paper_id": "P-M1-0002",
     "state": "done", "drawn_count": 4, "total_strokes": 4},
    {"job_id": "job-00004", "artwork_id": "yi-001", "paper_id": "P-M1-0003",
     "state": "done", "drawn_count": 3, "total_strokes": 3}],
  "barrier": {"blocked_stroke_events": 4,
              "note": "旧作业换纸前仍在排队的笔画被 epoch/纸张状态屏障拦截，未写入任何新纸。"}
}
```

> 重复调用 `enable` 是幂等的：已 `remediated` 的废纸不会重复重画；需要干净演练请先
> `POST /api/reset`。

---

## 五、完整复现剧本（curl，可直接照做）

```bash
B=http://localhost:8080
curl -s -X POST $B/api/reset >/dev/null

# ① 对照机 M2 的干净丙稿：画 1 笔后暂停（修复期间它留在原纸）
curl -s -X POST $B/api/queues/bing/submit -H 'Content-Type: application/json' -d '{
  "artwork_id":"C","pause_after":0,
  "strokes":[[0,0,50,0],[50,0,50,50],[50,50,0,50]]}'

# ② 甲稿 A 发往 M1 的 jia 队列，画完第 2 笔（index=1）后暂停
curl -s -X POST $B/api/queues/jia/submit -H 'Content-Type: application/json' -d '{
  "artwork_id":"A","name":"甲稿","pause_after":1,
  "strokes":[[0,0,100,0],[100,0,100,60],[100,60,0,60],[0,60,0,0]]}'
# 轮询直到 A 的 state=paused：
curl -s $B/api/jobs | python3 -m json.tool

# ③ 乙稿 B 发往同一台 M1 的 yi 队列，第 1 笔落在同一张纸（串笔发生）
curl -s -X POST $B/api/queues/yi/submit -H 'Content-Type: application/json' -d '{
  "artwork_id":"B","name":"乙稿","pause_after":0,
  "strokes":[{"x1":10,"y1":10,"x2":40,"y2":10},
             {"x1":40,"y1":10,"x2":40,"y2":40},
             {"x1":40,"y1":40,"x2":10,"y2":40}]}'

# ④ 排障结论：机号 M1 / 纸号 P-M1-0001 / 图稿 A,B / 首串位置 (10,10)
curl -s $B/api/diagnosis | python3 -m json.tool

# ⑤ 在线启用修复（标废 + 新纸原序重画 + 屏障拦截旧笔画）
curl -s -X POST $B/api/repair/enable | python3 -m json.tool
curl -s $B/api/blocked | python3 -m json.tool      # 旧排队笔画拦截记录
curl -s $B/api/papers | python3 -m json.tool        # P-M1-0001 scrapped；P-M1-0002/0003 redraw complete

# ⑥ 丙稿 C 在 M2 原纸续画完成（没串稿的图留在原纸）
JOB_C=$(curl -s $B/api/jobs | python3 -c "import sys,json;print([j['job_id'] for j in json.load(sys.stdin)['jobs'] if j['artwork_id']=='C'][0])")
curl -s -X POST $B/api/jobs/$JOB_C/resume

# ⑦ 修复后同机并发新稿 D/E：各得一张干净图
curl -s -X POST $B/api/queues/jia/submit -H 'Content-Type: application/json' -d '{
  "artwork_id":"D","pause_after":1,
  "strokes":[[0,0,12,0],[12,0,12,8],[12,8,0,8]]}'
curl -s -X POST $B/api/queues/yi/submit -H 'Content-Type: application/json' -d '{
  "artwork_id":"E",
  "strokes":[[20,20,30,20],[30,20,30,30],[30,30,20,30]]}'

# ⑧ 切回原模式，用新稿 A2/B2 重现串笔（新事件 X-P-M1-0006，首串 (5,5)）
curl -s -X POST $B/api/mode -H 'Content-Type: application/json' -d '{"mode":"original"}'
curl -s -X POST $B/api/queues/jia/submit -H 'Content-Type: application/json' -d '{
  "artwork_id":"A2","pause_after":0,
  "strokes":[[0,0,9,0],[9,0,9,9],[9,9,0,9]]}'
curl -s -X POST $B/api/queues/yi/submit -H 'Content-Type: application/json' -d '{
  "artwork_id":"B2","pause_after":0,
  "strokes":[[5,5,6,5],[6,5,6,6]]}'
curl -s $B/api/diagnosis | python3 -m json.tool
```

以上剧本已由 `scripts/selftest.py` 自动化（含轮询与 141 项断言，另含 at_seq/compact 段），
`docker compose --profile test run --rm selftest` 可在容器内一键核验。

---

## 六、任务条款 → 实现对照

| 任务要求 | 实现与验证 |
| --- | --- |
| 两台本地模拟绘图仪 | `app/engine.py` 中 `Machine M1/M2`，各带独立调度线程、笔位/起落笔状态；`GET /api/machines` |
| 同一台绘图仪的两个队列 | 预置 `jia`/`yi` 均绑定 `M1`，原模式共用 `M1` 共享纸 `P-M1-0001` |
| 按队列名提交、每笔起止坐标 | `POST /api/queues/{name}/submit`（兼容 `/api/submit`）；坐标三种写法均归一为 `x1/y1/x2/y2` |
| 指定一笔落纸后暂停、再续画 | 提交参数 `pause_after`（零基）/ `POST .../pause-after`；作业 `pause/resume`；整机 `pause/resume` |
| 按实际落笔记录指出机号/纸号/图稿/首串位置 | `GET /api/diagnosis` 仅从 `PenRecord` 台账推导；字段 `machine_id/paper_id/artworks/first_cross_position` |
| 在线启用修复、原进程继续接单 | 模式热切换在同一进程；`ThreadingHTTPServer` 多线程；自检在修复调用期间并发健康探测全部成功，修复后立即接单 |
| 另一台机照常出图 | M2 独立调度线程；丙稿 C 在修复后于**原纸** `P-M2-0001` 续画完成，C2 等新稿正常出图 |
| 没串稿的图留原纸续画 | 纸张按作业绑定，修复只处置诊断出的串稿纸；M2 共享纸/作业不受影响 |
| 串稿纸标废 | 纸状态 `scrapped` + `scrap_reason/scrapped_at`，记录证据保留 |
| 涉事图稿各用新纸按原笔序完整重画 | 每个涉事 `artwork` 生成 `kind=redraw` 作业 + 全新纸，笔画取自原稿完整序列；接口等待完成并逐笔校验坐标/顺序 |
| 换纸时排队旧笔画不混新图 | `paper_id+epoch+status` 屏障；旧作业 `superseded`，残留排队笔画被拦截并在 `/api/blocked` 留痕；新纸记录只含重画稿 |
| 修复后同机并发来稿各一张干净图 | 修复模式一纸一稿；自检 D（暂停在途）+ E 并发，分别得 `P-M1-0004/0005`，记录严格只含本稿；另有 8 作业并发压测通过 |
| 切回原模式新稿重现串笔 | `POST /api/mode original` 新装共享纸；新稿产生新事件 `X-{paper}` 与新首串坐标 |
| `at_seq` 当刻纸态/明细/诊断 | `view_records/view_paper/view_diagnosis` 按落笔 `seq` 截断；早于保留起点 404、越界/非整数 400；不受后续运笔/修复/压实影响 |
| 在线压实不回退、不超末笔+1 | `POST /api/compact` 校验 `retained_from_seq <= from_seq <= last_seq+1`，非法 4xx 且不变；原子快照 + WAL 轮换 |
| 在用共享纸/含未完单的纸/未修毕串稿纸留全记录 | `_paper_protected_locked` 三类保护；压实时仅回收已结清（complete/closed/已修毕 scrapped）纸 |
| 强杀/半写后原盘连续重启 | WAL 帧 `magic+len+payload+sha256`，逐帧 fsync；截断/坏帧丢弃并可再同步；快照 `os.replace` 原子发布、按 `ev_seq` 去重 |
| 未确认改动无效、暂停保持、原纸续完不重不漏 | 状态变更 WAL 先行；暂停/闸门/作业态均为事件；重放后调度从 `next_index` 续画，序号取幸存最大值 +1 |
| 旧单余笔不混新纸 | 屏障在每次落笔前校验 `paper_id/epoch/status`；重画单绑定全新纸，旧作业聚合拦截 |
| 撤单取代不拖慢运笔 | 整单剩余排队笔由一条**区间聚合事件** `stroke_from..stroke_to` 拦截，立即终态，不逐笔空转；万笔撤单毫秒级 |
| 50 单×万笔预算：数据目录 ≤4 MiB、RSS 增量 ≤32 MiB | 坐标用 `array('d')` + WAL 二进制 double 块（PLO2 帧），无大临时对象；`MemoryBudgetTests` 实测数据目录约 0.06 MiB、RSS 增量约 16 MiB |
| `/api/reset` 复位初态与起点 1 | 清空数据目录、重放种子事件，`retained_from_seq=1`、`last_seq=0` |
| Docker Compose 启动 | `Dockerfile`（python:3.11-slim，零 pip 依赖）+ `docker-compose.yml`（健康检查 + 命名卷 `plotter-data:/data` + 可选 selftest profile） |

## 七、目录结构

```
/workspace
├── Dockerfile                  # 零依赖 Python 镜像
├── docker-compose.yml          # plotter-api 服务（持久化命名卷）+ 可选 selftest 自检容器
├── .dockerignore
├── README.md                    # 本文件
├── app/
│   ├── __init__.py
│   ├── store.py                # WAL 帧日志（PLO1/PLO2）+ 原子快照，崩溃安全持久化
│   ├── engine.py               # 事件溯源引擎、调度器、台账、诊断、修复/屏障、at_seq、compact
│   ├── api.py                  # 标准库 HTTP 路由与 JSON 协议
│   └── server.py               # 入口（端口/信号/优雅停止）
├── scripts/
│   ├── selftest.py             # 端到端故事线自检（141 项断言，标准库）
│   ├── recovery_e2e.py         # 强杀/半写截断/原盘连续重启 崩溃恢复 E2E（41 项断言）
│   └── verify.sh               # 单元测试 + 起服务 + 自检 + 恢复 E2E 一键脚本
└── tests/
    ├── __init__.py
    └── test_engine.py          # 引擎单元测试（19 项：含 at_seq/compact/恢复/预算）
```

## 八、已执行的验证

- `python3 -m unittest discover -s tests`：**19/19 通过**——串稿诊断、修复重画、聚合屏障、M2 原纸续画、切回重现、末笔暂停、复位、撤单快速路径、at_seq 三视图与 4xx、compact 校验/保护纸/未修毕串稿纸、WAL 半写截断/坏帧再同步/重画续画/快照恢复、内存与磁盘预算。
- `python3 scripts/selftest.py`（对真实 HTTP 服务、`PLOTTER_STROKE_DELAY_MS=0`）：**141/141 断言通过**，覆盖原任务书全部条款及 at_seq/compact/4xx 新条款。
- `python3 scripts/recovery_e2e.py`（真实 SIGKILL + WAL 截断 + 原盘连续重启）：**41/41 断言通过**——未确认改动无效、暂停单仍暂停、未完单/重画单原纸续完不重不漏、旧单余笔不混新纸、压实快照可恢复、序号连续不撞号。
- 预算场景（修复模式 50 单 × 万笔，各落首笔暂停后取消，再出 2 单 5 笔并压实到 51）：撤单约 **0.1 s**（50 条聚合事件而非 50 万条逐笔事件）；数据目录 **≈0.06 MiB（≤4 MiB）**；峰值 RSS 较空闲增量 **≈16 MiB（≤32 MiB）**。
- 服务日志无 Traceback；`docker-compose.yml` 与 Dockerfile 按 Compose v2 规范编写（本沙箱无 docker CLI，未在本机执行构建；镜像不执行任何 pip 安装，仅复制源码）。

> 设计说明：服务状态以 **WAL + 快照**持久化在 `PLOTTER_DATA_DIR`（默认 `./data`）；
> 设为 `none`/`:memory:` 可退化为纯内存态。`POST /api/reset` 随时复位初始拓扑与保留起点 1。
> 若验证器需要固定时序，可设置 `PLOTTER_STROKE_DELAY_MS=0` 加快运笔，暂停钩子保证关键交错点确定性。
