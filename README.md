# 胶片处理管协同排程系统（Python + SQLite + HTTP）

摄影学校多个暗房共用**可密封转运的胶片处理管**。每卷胶片的工序依次规定
**槽型**与**浸泡秒数上下界**；同一管内所有卷在每一步进入同一个槽；
槽按卷数计容量，且一批的**清洗完成前该槽不能办理下一批**。

本仓库用 Python 标准库（`http.server` + `sqlite3` + `urllib`）实现三个
**可独立启动、各持自己 SQLite 库**的 HTTP 后端：

| 角色 | 模块 | 默认端口 | 数据库 |
| --- | --- | --- | --- |
| 排程台 | `filmflow.scheduler_app` | 8100 | `runtime/demo/scheduler.db` |
| 文华暗房现场台（D1） | `filmflow.field_app` | 8101 | `runtime/demo/field_d1.db` |
| 晨光暗房现场台（D2） | `filmflow.field_app` | 8102 | `runtime/demo/field_d2.db` |

全部时间以整数 Unix 秒在内部运算，JSON 中同时给出 ISO-8601；演示使用固定
模拟时钟 `2026-12-08 09:00 (+08:00)`，事件时刻由脚本显式给定，**不真实等待、
不接任何暗房设备**。

## 一键端到端示例

```bash
cd /workspace
python3 examples/run_demo.py            # 约数秒，自动拉起/重启/关闭三个进程
python3 examples/run_demo.py --keep     # 跑完保留三个服务，便于手工 curl 查看
```

脚本会做 65 项断言，完整展示题目要求的四条故事线：

1. **可合管**：6 卷同槽型序列、浸泡区间交集非空，被合并为
   `T01={R01,R02,R03,R04}`（4 卷）与 `T02={R05,R06}`（2 卷）；
   并给出移交路线（T01 因 D1 定影/清洗槽容量只有 2 卷而走
   `D1 → RT-D1-D2(600s) → D2`；T02 走 `D2 → RT-D2-D1 → D1`）与逐工序时段。
2. **回执丢失**：D2 注入一次性故障，`POST /api/handoffs/inbound` 业务已提交、
   响应被丢弃（客户端看到 `RemoteDisconnected`）；D1 置 `receipt_unknown`，
   再次申请授权被幂等复用（不重复授权、不新增封管）；重启 D2 后回执仍在；
   用同一 `handoff_id` 重送，D2 返回**同一条原回执**（`replayed=true`）。
3. **部分卷超窗**：T01 在 D2 定影时逐卷登记实际取出时刻——R03 浸泡 445s
   超过其上界 440s（晚取 `late`），R04 浸泡 270s 低于其下界 280s（早取
   `early`），R01/R02 合格；取出迟报 5s，上报前槽位查询仍为 `occupied`，
   清洗完成后才释放。
4. **从实绩续排**：排程台从两台现场台 `/api/export/state` 拉取 21 条实绩，
   剔除 R03/R04，仅为 R01/R02 重排唯一剩余的清洗工序
   （`+23:20 → +34:10`，公共浸泡取交集下界 650s），新版本计划推回 D2
   处理单；原计划 P1 与全部实绩不被改写；随后按续排时段完成清洗。

此外还演示：排程台停止期间两台现场台仍凭已领处理单离线记录；D1、D2
**分别被 kill 后用同一 db/端口/参数重启**，单据、实绩、封管凭据、回执全部保留；
以及两个不可行评估案例（时限 900s 的 R01 → 报告 `step3 清洗 deadline_exceeded`；
禁用全部清洗槽 → 两个管的清洗工序报告 `no_slot_capacity`）。

日志与数据库留在 `runtime/demo/`（`logs/*.log`、`*.db`、`pids/*.pid`）。

## 手工启动三个终端（验证“独立启动、各自持库、分别可重启”）

```bash
# 终端 1：排程台（--seed-demo 写入演示主数据；种子里的现场台地址默认 8101/8102）
python3 -m filmflow.scheduler_app --db runtime/manual/scheduler.db \
    --host 127.0.0.1 --port 8100 --seed-demo

# 终端 2：D1 现场台
python3 -m filmflow.field_app --db runtime/manual/field_d1.db \
    --site-id D1 --site-name 文华暗房 --host 127.0.0.1 --port 8101 \
    --peer D2=http://127.0.0.1:8102

# 终端 3：D2 现场台
python3 -m filmflow.field_app --db runtime/manual/field_d2.db \
    --site-id D2 --site-name 晨光暗房 --host 127.0.0.1 --port 8102 \
    --peer D1=http://127.0.0.1:8101
```

然后：

```bash
curl -s localhost:8100/api/catalog | python3 -m json.tool | head
curl -s -X POST localhost:8100/api/plans -H 'Content-Type: application/json' \
    -d '{"now":1796691600}' | python3 -m json.tool | less
curl -s -X POST localhost:8100/api/orders/dispatch -H 'Content-Type: application/json' -d '{}'
curl -s localhost:8101/api/orders | python3 -m json.tool
```

重启任意现场台：`Ctrl-C` 后用**完全相同**的 `--db/--port/--peer` 再启动即可，
所有状态来自其 SQLite 库。跨台封管/移交可按下面的协议用 curl 逐步操作。

> 封管凭据与回执使用 HMAC-SHA256 签名，共享密钥由环境变量
> `FILMFLOW_SEAL_SECRET` 配置（演示默认 `filmflow-demo-seal-secret`，
> 三个进程需一致；`run_demo.py` 已自动注入）。

## 架构与数据流

```
                         排程台 (8100, scheduler.db)
        主数据(场地/槽/路线/卷配方)  排程求解  计划版本  处理单下发/续排
            │  POST /api/orders/ingest（按 管×场地到访 生成处理单）
            ▼                                  ▲  GET /api/export/state（续排拉取实绩）
   文华现场台 D1 (8101, field_d1.db) ◄────HTTP────► 晨光现场台 D2 (8102, field_d2.db)
   处理单/实绩/槽状态/封管/移出移交                  处理单/实绩/槽状态/封管/移入回执
            │  封管凭据 SF1.<payload>.<hmac>        ▲
            └── POST {D2}/api/handoffs/inbound ────┘  （带 handoff_id 幂等 + 故障注入）
```

* 排程台不直接写现场台的实绩；下发的是**计划与处理单**（含每卷各自的浸泡界）。
* 现场台把操作员登记的实际事件（入槽/取出/清洗/封管/移交）存进自己的库；
  计划修订只更新 `order_steps` 的计划列与 `plan_revisions` 审计表，
  永不触碰 `events` / `roll_actuals` / `seals`。
* 现场台之间用 `--peer SITE=URL` 注册对端地址，移交由原台服务器直接调用目标台。

## 排程模型与算法（`filmflow/planner.py`）

1. **兼容性分组（合管）**：按卷的「槽型序列」分组；组内按
   `(deadline, roll_id)` 排序贪心装箱，满足管容量 `tube_capacity`（默认 4），
   且每一步所有成员 `[min_i, max_i]` 的交集非空
   （公共浸泡 `d = max(min_i)`，是交集内最短安全时长）。
2. **槽约束**：候选槽须类型匹配且 `capacity_rolls ≥ 管内卷数`；
   一个槽一次只办一批，占用区间 `[enter, remove + slot.clean_seconds]`，
   下一批 `enter ≥ 上批 clean_end`（即“清洗完成前不能办理下一批”）。
3. **移交路线**：相邻工序若在不同场地，必须存在有向 `routes` 边并加
   `travel_seconds`；同时段给出 `depart/arrive` 与实际 `enter`（槽忙时可等待）。
4. **时限**：整管最后一道工序的实际取出时刻 `remove_at ≤ min(成员 deadline)`。
5. **搜索**：DFS  over 管→工序→候选槽；每个节点计算各候选最早时段并按
   最早取出排序，下游失败时回溯尝试备选槽/备选管；带节点预算。
6. **不可行诊断**：搜索失败时做放宽投影 + 争用感知贪心，输出
   `unsettled[]`：`tube_id/roll_ids/step_index/slot_type/reason/detail`，
   reason 包括 `deadline_exceeded`、`slot_contention_deadline`、
   `no_slot_capacity`、`no_route`、`slot_contention`、`search_exhausted`。

续排（`filmflow/replan.py`）只读取实绩：

* 逐卷对每次取出计算 `soak = 该卷取出时刻 − 管入槽时刻`，对照**该卷自己的**
  上下界判 `within/early/late`；
* `early/late` 的卷进入 `excluded_rolls`，不再出现在新计划；
* 以实绩事件重建槽日历（已清洗→占用到清洗时刻；已取出未清洗→按复位秒数
  保守占用；入槽未取出→该槽列入 `blocked_slots` 禁用，落实“迟报前仍占用”）；
* 存活卷沿用原管号与成员（物理管不重新合并），只把**最后已取出工序之后的
  后缀配方**交给同一个求解器，起点为续排时刻与最后实绩所在场地。

## 跨台移交协议与幂等语义（`filmflow/field_app.py` + `filmflow/security.py`）

状态机（原台 `handoffs.direction='out'`）：
`created → receipt_unknown → received`（或 `failed`）。
目标台 `direction='in'` 以 `handoff_id` 为主键幂等。

1. `POST /api/tubes/{tube}/seal`：在**一个 SQLite 事务内**写 `seals` 并提交，
   生成 HMAC 封管凭据（含管号/序号/封管时刻）；之后才允许授权。
2. `POST /api/handoffs`：要求已有封管；若同管同目的地已有未决/既有移交，
   直接返回原记录（`reused=true`）——**回执未明期间不得重复授权**。
3. `POST /api/handoffs/{id}/send`：原台携带凭据调用目标
   `POST /api/handoffs/inbound`。目标验签、核对本台确有该管到达的
   `inbound` 处理单后落库，并返回确定性回执 `RCPT-<handoff_id>` + HMAC token。
4. 传输异常/响应丢失 → 原台记 `receipt_unknown` 与错误，不新建任何授权；
   `POST /api/handoffs/{id}/resend` 用同一报文重送；目标命中已有 inbound
   即返回**原回执**（`replayed=true`）。
5. 操作闸门：跨场地到达的处理单（`inbound.requires_receipt=true`）在本台
   存在 `received + credential_verified` 的 inbound 之前，
   `POST /api/events/enter` 返回 `409 handoff_required`。

故障注入（仅内存规则，进程重启即清除）：

```bash
curl -s -X POST localhost:8102/api/sim/faults -H 'Content-Type: application/json' -d '{
  "id":"drop1", "method":"POST", "path":"/api/handoffs/inbound",
  "mode":"drop_response", "once":true}'
```

## HTTP API 摘要

排程台（8100）：

| 方法路径 | 说明 |
| --- | --- |
| `GET /api/health` | 健康检查（含库路径） |
| `POST /api/demo/seed` | 写入演示场景（幂等重建主数据并清空计划/单据） |
| `GET /api/catalog` | 场地/槽/路线/现场台地址/卷配方 |
| `POST /api/plans` | 对全部卷求解；body 可选 `now`、`roll_ids`、`deadline_offset_seconds`、`deadline_at`、`disable_slot_types`；持久化为新版本 |
| `POST /api/plans/evaluate` | 同上但只评估不落库，返回 `feasible/unsettled/plan` |
| `GET /api/plans` / `GET /api/plans/{id}` | 计划版本列表/详情 |
| `POST /api/orders/dispatch` | 为最新（或指定）计划生成 管×场地 处理单并推送到各现场台 |
| `POST /api/plans/replan` | 从现场台拉取实绩（或 body 直接带 `events`）续排；`as_of`、`based_on_plan_id`、`push=true` 可把修订推回现场台 |
| `POST/GET /api/sim/faults` | 故障规则 |

现场台（8101/8102）：

| 方法路径 | 说明 |
| --- | --- |
| `GET /api/health` / `GET /api/meta` | 本台身份与对端地址 |
| `POST /api/orders/ingest` | 接收排程台处理单（按 `order_id` 幂等，不覆盖实绩） |
| `POST /api/orders/plan-revision` | 接收续排后的计划时段修订（只改计划列） |
| `GET /api/orders` / `GET /api/orders/{id}` | 处理单及工序计划 |
| `POST /api/events/enter` | 记录实际入槽（含回执闸门、重复登记 409） |
| `POST /api/events/remove` | 记录取出；body `rolls:[{roll_id,at}]` 可逐卷给时刻，缺省按管级时刻 fan-out 全单；返回每卷 `within/early/late` |
| `POST /api/events/clean` | 记录槽体清洗完成（末工序清洗后处理单自动 `completed`） |
| `GET /api/events?order_id=&tube_id=` | 实绩事件（含逐卷判定与槽位） |
| `GET /api/export/state` | 供排程台续排拉取的全量状态 |
| `GET /api/slots` / `GET /api/slots/{slot_id}/status` | 槽目录与实时占用（含各工序生命周期、迟报秒数） |
| `POST /api/tubes/{tube}/seal` / `GET .../seal` / `.../seals` | 持久封管与凭据查询 |
| `POST /api/handoffs` | 创建/复用移出移交授权 |
| `GET /api/handoffs?direction=&tube_id=` / `GET /api/handoffs/{id}` | 移交与日志 |
| `POST /api/handoffs/inbound` / `GET /api/handoffs/inbound/{id}` | 目标台接收（幂等）/查回执 |
| `POST /api/handoffs/{id}/send` / `.../resend` | 原台送达 / 幂等重送 |
| `POST/GET/DELETE /api/sim/faults[...]` | 故障注入 |

## 测试

```bash
python3 -m unittest discover -s tests -v
```

* `tests/test_planner.py`：合管分组、容量强制跨场地路线、清洗占用互斥、
  紧时限/缺槽的不可行报告、续排剔除与重排窗口（7 项）。
* `tests/test_http_api.py`：线程内真实 HTTP 服务验证处理单闸门、封管验签、
  丢回执→`receipt_unknown`→重启式新 Store 读取→幂等重送原回执、伪凭据 401、
  排程台 seed/plan/evaluate 全链路（3 项）。
* `examples/run_demo.py`：三个**子进程**（含两次现场台 kill/重启）的端到端
  65 项断言，是题目要求的示例本身。

## 目录

```
filmflow/
  domain.py          领域数据结构与时间解析/显示
  planner.py         合管分组 + DFS 调度 + 不可行诊断 + 计划序列化
  replan.py          实绩分析、超窗剔除、槽日历播种、后缀续排
  security.py        封管凭据/回执 HMAC 与确定性回执号
  storage.py         排程台/现场台两套 SQLite schema 与仓库
  httpkit.py         标准库 JSON HTTP 框架、故障板、HTTP 客户端
  seed.py            演示场景（两暗房/8 槽/2 路线/6 卷）
  scheduler_app.py   排程台进程入口与路由
  field_app.py       现场台进程入口与路由（含移交协议）
examples/run_demo.py 端到端演示（自启/重启三进程）
tests/               单元 + HTTP 集成测试
runtime/demo/        演示运行后生成的库、日志、pid（可删除）
```

## 边界说明

* 仅使用 Python 3.11 标准库，无需 `pip install`；SQLite 以 WAL +
  `synchronous=FULL` + 显式 `BEGIN IMMEDIATE` 保证封管/回执等关键落库。
* 系统是**数据模拟后端**：时间戳由调用方给定（演示用模拟时钟），故障通过
  内存规则注入；未与任何真实暗房设备/传感器连接。
* 槽容量解释为“单批（单管）可容纳卷数”，结合“清洗完成前不得办理下一批”
  实现为同槽批次串行 + 清洗复位占用；若后续需要“同槽多管混装且总卷数≤容量”
  的并行批模式，可在 `planner.py` 的槽日历模型上扩展区间装箱。
