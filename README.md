# 胶片处理管协同排程系统（Python + SQLite + HTTP）

摄影学校多个暗房共用**可密封转运的胶片处理管**。每卷胶片的工序依次规定
**槽型**与**浸泡秒数上下界**；同一管内所有卷在每一步进入同一个槽；
槽按卷数计容量，且一批的**清洗完成前该槽不能办理下一批**。

本仓库用 Python 标准库（`http.server` + `sqlite3` + `urllib`）实现四个
**可独立启动、各持自己 SQLite 库**的 HTTP 后端：

| 角色 | 模块 | 默认端口 | 数据库 |
| --- | --- | --- | --- |
| 排程台 | `filmflow.scheduler_app` | 8100 | `runtime/demo/scheduler.db` |
| 文华暗房现场台（D1） | `filmflow.field_app` | 8101 | `runtime/demo/field_d1.db` |
| 晨光暗房现场台（D2） | `filmflow.field_app` | 8102 | `runtime/demo/field_d2.db` |
| 底片档案借阅台 | `filmflow.archive_app` | 8103 | `runtime/demo/archive.db` |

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

## 底片档案借阅台（底片借阅/换夹）

第四个**独立进程、独立 SQLite 库**的后端（模块 `filmflow.archive_app`，默认端口
8103，库 `runtime/demo/archive.db`）。它把冲洗完成的底片以**档案夹**为出借单位
管理：学生按「卷号+帧号」预约，管理员可沿帧间裁片/跨卷重装换夹，换夹后已接受
的预约仍须能履行。收档时通过现场台核实证据；**借阅期间无需任何现场台在线**。

```bash
python3 -m filmflow.archive_app --db runtime/manual/archive.db --port 8103 \
    --station D1=http://127.0.0.1:8101 --station D2=http://127.0.0.1:8102 \
    --scheduler http://127.0.0.1:8100      # --scheduler 可选，用于取权威配方
```

### 业务规则（由 SQLite 事务 + 唯一索引强制）

* **收档** `POST /api/rolls/intake`：登记卷号、正整数总帧数、初始档案夹；
  先从配置的现场台（及可选排程台）核实该卷**配方每一步都有合格的实际取出记录**
  （`events/remove` 中该卷 `roll_actuals.verdict=within`）。仅有计划、记录缺失、
  早取/晚取、或所有现场台都拿不到证据，一律 409 拒绝；配方与证据快照随卷落库。
  同一卷只收一次（`roll_already_archived`），帧号从 1 起，初始夹编号不可与任何
  现存/退役夹重复。
* **重装换夹** `POST /api/remounts`：整批重装指定的**在库**夹，给出新夹及其中
  各片条的原卷与连续帧范围。原夹中的每帧必须**恰好进入一个新夹**（不多不少，
  否则 `partition_mismatch`）；源夹已出借（`folder_lent`）/已退役、新夹编号与
  现存或退役编号重复（`folder_id_reused`，退役编号不可复用）均拒绝。重装在同一
  事务内把每张**待领取单**的锁迁移到新夹，并在落库前重检全部预约条件：新夹内
  任何帧不在该单许可内（`remount_permit_violation`）、或同一新夹被两张单需要
  （`remount_lock_conflict`）都会让**整批失败、不留中间态**。
* **预约** `POST /api/loans`：含申请帧 `requested` 与本单获准接触帧 `permitted`，
  两者均可跨卷（支持 `frames:[..]` 或 `start_frame/end_frame`）。一次锁定覆盖全部
  申请帧的现存夹；夹内其他帧也必须在许可内（否则 `folder_escape`）；同一夹不能
  同时供两张有效借阅单占用（应用层检查 `folder_busy` + 库内唯一索引兜底）。
  申请帧必须全部在许可内（`request_not_permitted`）。
* **领取** `POST /api/loans/{id}/pickup`：按**当时**交付的夹号与各夹实际帧范围
  整单出库，交付清单快照不可变；可选 `delivered` 申报清单，与当前应交付不一致
  则 `manifest_mismatch`。
* **取消** `POST /api/loans/{id}/cancel`：仅待领取单可取消；已出库单不能靠取消
  改掉历史交付（`invalid_loan_state`）。
* **归还** `POST /api/loans/{id}/return`：出库后按**原交付清单**整单归还，期间
  其他夹的重装不影响历史交付；可选 `returned` 清单核对，不一致拒绝。
* **可串行化**：全部写操作在单个 `BEGIN IMMEDIATE` 事务内完成，SQLite 库级写锁
  使重装/预约/领取/取消/归还的竞争必有一个完整的先后顺序；极端唯一索引冲突返回
  确定性 409 `serialization_conflict`。
* **幂等**：每个写请求必须带 `op_id`；同号同内容重送返回原结果（`replayed=true`，
  收档重放不再访问现场台），同号改内容 409 `idempotency_conflict`；幂等记录随库
  持久，重启后继续有效。

### 底片借阅台 API 摘要

| 方法路径 | 说明 |
| --- | --- |
| `GET /api/health` | 健康检查（含库路径、现场台配置） |
| `POST /api/rolls/intake` | 收档：核实现场合格取出证据后登记卷/总帧数/初始夹（op_id 幂等） |
| `GET /api/rolls` | 已收档卷（含配方与证据快照、核实拉取日志） |
| `GET /api/folders` / `GET /api/folders/lent` / `GET /api/folders/{id}` | 全部/已借出/单个档案夹（含片条范围与换夹历史） |
| `POST /api/remounts` / `GET /api/remounts` | 整批换夹（失败整批回滚）/换夹审计（含锁迁移） |
| `POST /api/loans` / `GET /api/loans` / `GET /api/loans/{id}` | 预约/列表/详情（含当前锁定夹与实际帧范围） |
| `GET /api/loans/{id}/delivery-plan` | 预约当前该交哪些夹；历史单返回历次交付快照 |
| `POST /api/loans/{id}/pickup` / `.../cancel` / `.../return` | 领取整单出库 / 待领取取消 / 按原清单整单归还 |
| `GET /api/deliveries?loan_id=` | 历次实际交付（领取/归还时刻与不可变清单） |
| `POST/GET/DELETE /api/sim/faults[...]` | 故障注入规则 |

可复跑示例（自启两个现场台 + 档案台，32 项断言，含重启与失败回滚）：

```bash
python3 examples/run_archive_demo.py            # 跑完自动关闭
python3 examples/run_archive_demo.py --keep     # 保留服务（8111/8112/8113）便于 curl
```

## 药液批次追溯与停借判定（暗房原液问题 → 档案台拦截交付）

在底片档案借阅台之上扩展的追溯能力（模块 `filmflow/solutions.py`，数据仍在
`archive.db`）：暗房发现一批原液有问题时，学校能查出**哪些底片实际接触过
达到停借浓度的药液**，并在档案台拦住下一次交付。可复跑示例（自启现场台
8121 + 档案台 8123，50+ 项断言）：

```bash
python3 examples/run_solution_demo.py            # 跑完自动关闭
python3 examples/run_solution_demo.py --keep     # 保留服务便于 curl
```

### 业务规则

* **药液台账**（档案台，管理员）：
  * `POST /api/solutions/adds` 登记加入：原液批号 + 容器 + **正整数毫升**；
    `POST /api/solutions/transfers` 把容器中一部分移入另一容器；
    `POST /api/solutions/discards` 弃置一部分。
  * 容器内液体均匀混合，移出与留下的各批比例相同；成分用**精确分数**
    （`fractions.Fraction`）表示，停借下限「等于也命中」不含浮点误差。
  * 一次转移在**同一事务**内同时扣减来源、增加目标；余额不足整笔拒绝
    （409 `insufficient_volume`）。容器排空后不发编号，可重新加注复用。
  * 每份变动后的**非空**药液获得确定性编号 `SOL-<容器>-<序号>`，供现场台
    在实际入槽记录中引用；已倒空/已用过的历史版本永久保留可查。
  * `POST /api/solutions/adds/{add_id}/correct` 更正某笔加入登记的**认定
    批号**：实际体积与操作顺序保持原样，系统按操作日志整体重放，以新认定
    的来源重算这笔加入影响的**每一份**药液——包括早已用过或倒空的。
* **用液实绩**（现场台 → 档案台）：
  * 现场台 `POST /api/events/enter` 接受可选 `solution_id` 并随入槽实绩
    持久保存——断开档案台也能记下已取得的编号；只凭计划不能登记用液
    （编号只能挂在实际入槽事件上）。
  * 档案台 `POST /api/imports/field-usage` 按已配置的现场台导入入槽及
    对应取出实绩，**只把药液关联到实际取出记录所列的卷**；允许迟报与
    重复导入（按 现场台+事件号 去重）；已导入的记录日后判定无需现场台
    在线。带编号的实绩在收档时也纳入同一判定（收档响应附接触状态）；
    **编号未知 → 报告缺证，不能按未受影响办理**；不带编号的实绩仍按
    旧流程收档。
* **停借通知**（档案台，质检）：
  * `POST /api/notices` 指定问题批号与最低体积分数（大于 0、至多 100%，
    等于下限也命中）；只要一卷有一次实绩达到任一**生效**通知的下限，
    该卷即受影响。`POST /api/notices/{id}/lift` 解除通知。
  * `GET /api/notices/{id}/impact` 按每份通知列出命中的卷、取出记录与
    对应比例，并列出**实际交付过这些卷且还未归还**的清单（召回单）。
  * **领取闸门**：`POST /api/loans/{id}/pickup` 检查本次实交的**整个
    档案夹**——哪怕只申请了同夹的其他底片，只要夹内有受影响或缺证的卷
    就暂停整单交付（409 `delivery_suspended`）；暂停时**保留预约**，
    归还、取消和换夹照常办理。
  * 批号更正、实绩导入或解除通知生效后，后续领取**立即按当前证据判定**；
    另一份仍生效的通知可继续阻止领取。更正和通知变更**不能改写**实际
    冲洗与已发生的交付。全部写操作仍在单个 `BEGIN IMMEDIATE` 事务内
    完成——更正/通知/导入/领取的竞争必有完整的业务先后顺序；`op_id`
    写入重送规则继续适用（409 不落幂等记录，证据变化后重试即重新判定）。

### 新增 API 摘要（档案台）

| 方法路径 | 说明 |
| --- | --- |
| `POST /api/solutions/adds` | 登记加入（批号+容器+正整数毫升），发药液编号 |
| `POST /api/solutions/transfers` | 容器间转移（同事务扣减/增加，余额不足整笔拒绝） |
| `POST /api/solutions/discards` | 弃置一部分（按比例扣减各批） |
| `POST /api/solutions/adds/{add_id}/correct` | 更正加入登记的认定批号，重算全部受影响药液 |
| `GET /api/solutions[?container_id=&current=]` / `GET /api/solutions/{id}` | 药液版本与精确成分/百分比 |
| `GET /api/containers` / `GET /api/containers/{id}` | 容器现状（含排空/复用） |
| `GET /api/solution-ops` | 台账操作日志与批号更正审计 |
| `POST /api/imports/field-usage` | 按配置现场台导入入槽+取出实绩（迟报/重复均可，op_id 幂等） |
| `GET /api/usage/events` / `GET /api/usage/exposures?roll_id=` | 已导入实绩 / 卷↔药液关联 |
| `GET /api/rolls/{roll_id}/exposure` | 单卷当前判定：clear/affected/evidence_missing 及命中明细 |
| `POST /api/notices` / `POST /api/notices/{id}/lift` | 登记/解除停借通知 |
| `GET /api/notices` / `GET /api/notices/{id}/impact` | 通知列表 / 命中卷+取出记录+比例+未归还交付清单 |

现场台：`POST /api/events/enter` 新增可选字段 `solution_id`（随入槽实绩
保存并导出）。

## 课程相纸额度与放大作业结算（离线用纸 + 管理台释放再发放）

在同一套 Python 标准库 + SQLite + `httpkit` 框架上新增的第二条业务线：
摄影学校的放大作业按**课程相纸额度**用纸。管理台登记课程总张数与每个学生
的个人上限，把额度按「课程 × 学生 × 暗房现场台」发放；额度一旦发放即由
指定现场台**独占**。两个暗房放大台各自持库、可长时间断网作业并可随时重启；
管理台分批接收作业实绩与额度停用记录，按原作业、各笔额度实际扣用结算，
只有「额度已停用 + 全部最终实绩到齐」才把未用张数释放回课程与学生重新发放。

| 角色 | 模块 | 默认端口 | 数据库 |
| --- | --- | --- | --- |
| 相纸额度管理台（学校控制台） | `filmflow.paper_admin_app` | 8130 | `runtime/paper_demo/paper_admin.db` |
| 文华暗房相纸现场台 D1 | `filmflow.paper_field_app` | 8131 | `runtime/paper_demo/field_d1.db` |
| 晨光暗房相纸现场台 D2 | `filmflow.paper_field_app` | 8132 | `runtime/paper_demo/field_d2.db` |

与原有胶片业务完全解耦：新增 4 个模块、1 个示例、1 个测试文件，不改动
胶片排程/档案/药液任何代码；全部为模拟数据。

### 一键可复跑 HTTP 示例（两个分别持库、可重启的现场台）

```bash
cd /workspace
python3 examples/run_paper_demo.py            # 约十几秒，自启/停止 3 个子进程
python3 examples/run_paper_demo.py --keep     # 跑完保留 8130/8131/8132 便于 curl
```

脚本做 105 项断言，完整演示题目要求的故事线（固定模拟时钟
`2026-12-08 09:00 +08:00`，事件时刻显式给定，不真实等待）：

1. **登记与双控发放**：课程 `C2026` 总 100 张；S01 个人上限 60、S02 上限 40；
   发放 Q1=30/Q2=10（S01→D1）、Q3=20（S01→D2，同一学生跨暗房）、
   Q4=20（S02→D2）、Q5=15（S02→D1），共 95 张；S01 上限恰好占满，
   再发 1 张被 `student_cap_exceeded` 拒；课程仅剩 5，申请 10 被
   `course_quota_exceeded` 拒；发放同号重放不产生第二笔、同号改内容 409。
2. **领取持久化与重复不增量**：D1/D2 经现场台服务端从管理台拉取额度并
   upsert 到各自 SQLite；D1 连拉 3 次仍是同样 3 笔、张数不叠加；两台现场台
   kill 后用同一 db/端口/参数重启，额度账完整。
3. **断网用纸与多作业竞争**：**停掉管理台进程**后，D1/D2 仅凭本地库办理：
   J-D1-01 在 Q1 预留 12（随后 D1 中途重启，作业与预留仍在）；J-D1-03
   一笔作业跨 Q1:8+Q2:7 两笔额度；超额预留被拒且作业不落库；**6 路并发
   各抢 Q2 仅剩的 1 张，SQLite 写锁串行裁决恰好 3 笔成功**，赢家取消后
   预留释放；J-D1-04 预留后取消（未用纸，2 张全额恢复）；J1 办结实 10
   （含 1 废片，退 2）、J3 跨额度办结实 14（Q1 退 1、Q2 满用，含 2 废片）、
   J5 实 14；D2 上 Q3 两单实扣 8+11、Q4 取消一单并办结实 18。
4. **停用闸门与先后顺序**：管理台同库重启后对 Q1 下停用令；D1 拉取时因
   J-D1-02 仍预留 Q1:10 而**停用不生效**（返回 `open_reservations`）；
   办结末笔 J-D1-02（实 9）后再次拉取，Q1 才在现场停用，生成确定性记录
   `DEACT-Q1`（含全部 3 笔作业号），此后在 Q1 新建预留被 `quota_deactivated` 拒。
5. **停用先到、末笔实绩迟到、回执丢失**：批次 B1 只含停用记录 + J1/J3 实绩
   （独缺 J2），并注入一次 `drop_response`——业务已提交而响应丢失，客户端
   看到 `TransportError`；同批同号重送返回原结果 `replayed=true`。管理台
   此时 Q1 为 `deactivation_recorded`、闸门 `missing_jobs=[J-D1-02]`、
   `released_sheets=0`，课程可发仍为 5、S01 仍为 0，**不提前释放**。
6. **到齐结算与重复传输账目**：B2 送达迟到的 J2（Q1 实 9）→ 闸门打开，
   Q1 按 10+7+9=**26 张**结算、释放 30−26=**4 张**；B2 整批重放、新批次
   重复发 J2、重复发停用记录均按自然键去重（`duplicate_jobs/
   duplicate_deactivations`），Q1 始终 3 行结算合计 26、只有一笔 REL 释放
   4；批次同号改内容 409 `idempotency_conflict`；同作业号改报不同实际数
   409 `job_report_conflict`，账目不变。
7. **释放后再发放与闭环**：释放的 4 张以 Q6 再发给 S01/D1（个人盘重新占满、
   课程可发回到 5）；另发 Q7=5 给 S02/D2 后课程 100 张与 S02 上限 40 同时
   恰好占满，再发被拒；D1 拉到 Q6 并开办 J-D1-06 用满 4 张（含废片）、
   上报、停用 Q6（实绩已先到 → 立即关闭、释放 0）。
8. **重启延续与守恒查询**：最后重启 D1 与管理台，9 单 D1 作业（5 完成 +
   4 取消）与 Q1/Q6 停用记录全部延续；总览满足课程守恒
   `100 = 现场持有 70 + 已结算消耗 30 + 可发放 0`，S01/S02 个人上限同样
   守恒；`/api/paper/settlements` 可按额度 Q1 或作业 J-D1-03 查逐笔拆分。

日志与数据库留在 `runtime/paper_demo/`（`logs/*.log`、`*.db`、`pids/*.pid`），
复跑脚本会先清理上一轮进程与目录。

### 手工启动三个终端

```bash
# 终端 1：管理台（课程/学生/发放/结算/释放的权威端）
python3 -m filmflow.paper_admin_app --db runtime/manual/paper_admin.db \
    --host 127.0.0.1 --port 8130

# 终端 2：D1 现场台（--admin 指向管理台，拉取由本进程服务端发起）
python3 -m filmflow.paper_field_app --db runtime/manual/paper_d1.db \
    --site-id D1 --site-name 文华暗房 --host 127.0.0.1 --port 8131 \
    --admin http://127.0.0.1:8130

# 终端 3：D2 现场台
python3 -m filmflow.paper_field_app --db runtime/manual/paper_d2.db \
    --site-id D2 --site-name 晨光暗房 --host 127.0.0.1 --port 8132 \
    --admin http://127.0.0.1:8130
```

### 账目模型与不变量（`filmflow/paper_store.py` + `filmflow/paper_field.py`）

* **发放即占用**：管理台在一个 `BEGIN IMMEDIATE` 事务内按保守口径校验——
  课程可发 `= total_sheets − Σ未关闭额度.sheets − Σ已关闭额度.used_total`；
  学生可发 `= cap_sheets − Σ该生未关闭额度.sheets − Σ该生已关闭额度.used_total`。
  未关闭额度按**整笔张数**在途冻结（哪怕还没用），关闭时才把实际用量转入
  消耗、把未用部分放回可发盘。因此课程总量与个人上限在任何并发/重放下都
  不可能超发。
* **现场额度账全部由分配行派生**：
  `available = sheets − Σreserved(状态 reserved 的作业) − Σactual(状态 completed)`。
  作业创建可显式给 `allocations:[{quota_id, sheets}]`（一笔作业跨多笔额度，
  各额度须同课程/同学生/本站且未停用、可用足额）；省略时按额度号贪心自动
  分配。预留行在作业办结后转为实际扣用（未用自动回可用），在取消后随状态
  离开 reserved 而释放。
* **结算与释放闸门**：批次上报按 `job_id` 落 `paper_sync_jobs` 与
  `paper_job_allocations`（作业×额度的预留/实际），按 `quota_id` 落
  `paper_deactivations`。额度关闭（`closed`）当且仅当：停用记录已到，且
  停用记录 `job_ids` 所列每笔作业都已有终态（completed/cancelled）报告；
  关闭在同一事务内计算 `used_total = Σ实际扣用`、`released = sheets − used`
  并写 `paper_releases`。关闭只发生一次，重放/重复批次不可能二次释放。
* **乱序/晚报/重复**：作业报告支持 `reserved → completed/cancelled` 生命周期
  推进；同 `job_id` 同内容哈希去重，同号不同内容（或终态冲突）409
  `job_report_conflict`；批次与每个写请求另带 `op_id`，同号同内容返回原
  响应（`replayed=true`），同号改内容 409 `idempotency_conflict`，幂等
  记录随库持久、重启有效。
* **停用竞争的完整先后顺序**：停用令经 `GET /api/paper/field/quotas` 的
  `deactivate_requested` 标志下发；现场 `pull` 在同一事务内 upsert 快照后
  逐笔执行闸门——仍有 reserved 分配则写 `deactivation_blocked`（不生成停用
  记录），预留清零才写确定性记录 `DEACT-<quota_id>` 并置 `deactivated_at`。
  现场所有写操作都是单事务 `BEGIN IMMEDIATE`，并发的开办/办结/取消/拉取
  停用由 SQLite 库级写锁串行化，必有一个完整顺序：停用先提交则后续预留
  409 `quota_deactivated`；预留先提交则本次停用被挡、等作业办结后下一次
  拉取才生效。管理台的发放/批次结算/释放同样全部走单事务与聚合重算。
* **故障注入**：两个 app 都挂载与既有系统相同的 `/api/paper/sim/faults`
  内存故障板（进程重启清除），示例用一次性 `drop_response` 演示回执丢失后
  的同号重送。

### 相纸管理台 API（8130）

| 方法路径 | 说明 |
| --- | --- |
| `GET /api/paper/health` | 健康检查（含库路径） |
| `POST/GET/DELETE /api/paper/sim/faults[...]` | 故障规则注入/查看/清除 |
| `POST /api/paper/courses` | 登记课程 `{op_id,course_id,name,total_sheets,at?}`（同号幂等） |
| `GET /api/paper/courses` / `GET /api/paper/courses/{id}` | 课程列表/详情（含余额、学生、额度） |
| `POST /api/paper/students` | 登记学生个人上限 `{op_id,course_id,student_id,name,cap_sheets}` |
| `GET /api/paper/students?course_id=` | 学生及个人余额/额度 |
| `POST /api/paper/quotas` | 发放额度 `{op_id,quota_id?,course_id,student_id,site_id,sheets,note?}`；课程/个人双控，超额 409 |
| `GET /api/paper/quotas[?course_id=&student_id=&site_id=&status=]` | 额度列表（含 category、gate、已结算/预留） |
| `GET /api/paper/quotas/{quota_id}` | 额度详情 + 作业×额度结算明细 + 停用记录 + 释放审计 |
| `POST /api/paper/admin/quotas/{quota_id}/deactivate` | 管理员下发停用令（`op_id` 幂等；已关闭 409） |
| `GET /api/paper/field/quotas?site_id=D1` | 现场台拉取用：本站额度快照 + `deactivate_requested` 标志 |
| `POST /api/paper/sync/batches` | 分批接收 `{op_id,site_id,at?,jobs:[...],deactivations:[...]}`；幂等批次 + 记录级去重/冲突 + 闸门关闭释放 |
| `GET /api/paper/sync/batches` | 批次审计（每批入账/去重/关闭/待结算计数） |
| `GET /api/paper/settlements[?quota_id=&job_id=&course_id=&student_id=]` | 按额度和作业查询结算明细 |
| `GET /api/paper/admin/overview[?course_id=&student_id=]` | 按课程/学生汇总：已结算用量、现场持有、待结算、已释放、可发放 |

作业记录协议（批次 `jobs[]`，与现场导出包同形）：

```json
{"job_id":"J-D1-02","site_id":"D1","course_id":"C2026","student_id":"S01",
 "status":"completed","estimated_sheets":10,"actual_total":9,"waste_sheets":0,
 "created_at":1796691600,"completed_at":1796691920,
 "allocations":[{"quota_id":"Q1","reserved_sheets":10,"actual_sheets":9}]}
```

停用记录协议（`deactivations[]`）：

```json
{"record_id":"DEACT-Q1","quota_id":"Q1","site_id":"D1",
 "deactivated_at":1796691921,"job_ids":["J-D1-01","J-D1-02","J-D1-03"]}
```

### 相纸现场台 API（8131/8132）

| 方法路径 | 说明 |
| --- | --- |
| `GET /api/paper/health` / `GET /api/paper/meta` 风格健康字段 | 本台 `site_id`、库路径、管理台地址 |
| `POST /api/paper/quotas/pull` | 服务端调用管理台拉取本站额度，本地 upsert 持久化并执行停用闸门；返回各笔额度账与停用执行结果（重复拉取不增量） |
| `GET /api/paper/quotas` / `GET /api/paper/quotas/{id}` | 各笔额度 `sheets/reserved_sheets/used_sheets/available_sheets/deactivation_state` 及关联作业 |
| `GET /api/paper/deactivations` | 本台已落的停用记录 |
| `POST /api/paper/jobs` | 开办作业并预留 `{op_id,job_id,course_id,student_id,estimated_sheets?,allocations?:[{quota_id,sheets}]}`；跨多额度/自动分配/竞争拒绝 |
| `GET /api/paper/jobs[?status=]` / `GET /api/paper/jobs/{id}` | 作业及每笔额度的预留/实际/退回与额度账 |
| `POST /api/paper/jobs/{id}/complete` | 办结 `{op_id,at?,actual_total?,waste_sheets?,actual_allocations:[{quota_id,actual}]}`；每笔实际≤预留，缺省按预留全用 |
| `POST /api/paper/jobs/{id}/cancel` | 取消预留中作业（`{op_id,at?,reason?}`），预留全额恢复 |
| `GET /api/paper/export/bundle` | 全量导出（额度账 + 全部作业 + 停用记录），供管理台分批接收 |
| `POST/GET/DELETE /api/paper/sim/faults[...]` | 故障注入（与其他后端一致） |

## 测试

```bash
python3 -m unittest discover -s tests -v
```

* `tests/test_planner.py`：合管分组、容量强制跨场地路线、清洗占用互斥、
  紧时限/缺槽的不可行报告、续排剔除与重排窗口（7 项）。
* `tests/test_http_api.py`：线程内真实 HTTP 服务验证处理单闸门、封管验签、
  丢回执→`receipt_unknown`→重启式新 Store 读取→幂等重送原回执、伪凭据 401、
  排程台 seed/plan/evaluate 全链路（3 项）。
* `tests/test_archive.py`：底片借阅台收档证据门槛（无证据/晚取/同卷重复/幂等）、
  预约夹逃逸与占用互斥、换夹分区不变量/退役号不复用/待领取单条件重检整批回滚、
  换夹后按新夹领取快照、按原清单归还、同号改内容拒绝、8 路并发只一个赢家、
  重装与预约并发可串行化、同库重启状态延续（9 项）。
* `tests/test_solution.py`：药液台账比例/余额/排空复用、批号更正重算（含已倒空
  药液）、现场入槽记编号、用液导入（迟报/重复/未知编号缺证/不可达台）、通知
  阈值（含等于）与命中/未归还清单、领取整夹暂停与解除恢复、另一份通知继续阻止、
  更正即时改变领取结果、领取与通知并发可串行化、同库重启延续（11 项）。
* `tests/test_paper.py`：相纸课程/个人双控发放与同号幂等、末笔实绩迟到的停用
  释放闸门与释放后再发放（Store 级）；线程内真实 HTTP 的拉取幂等与现场台重启
  延续、跨额度作业生命周期、8 路并发抢额度恰好 3 赢家、10 路并发发放不超发、
  停用闸门+回执丢失重放+批次/作业同号异内容拒绝+重复传输不重复释放，以及
  12 轮「取消 vs 停用」并发竞争的完整先后顺序收敛（8 项）。
* `examples/run_demo.py`：三个**子进程**（含两次现场台 kill/重启）的端到端
  65 项断言，是题目要求的示例本身。
* `examples/run_archive_demo.py`：两个现场台 + 底片档案借阅台**子进程**的
  换夹后领取端到端示例（32 项断言，含档案台重启）。
* `examples/run_solution_demo.py`：现场台 + 档案台**子进程**的药液追溯端到端
  示例（50+ 项断言）：旧液经转移和补配后，迟报与来源更正怎样改变可交付结果。
* `examples/run_paper_demo.py`：相纸管理台 + D1/D2 两个持库现场台**子进程**的
  相纸领用/离线作业/竞争/停用先到末笔迟到/释放再发放/重复账目端到端示例
  （105 项断言，含管理台停止期间离线作业、D1/D2/管理台多次 kill 重启、
  6 路并发竞争与一次性回执丢失注入）。

## 目录

```
filmflow/
  domain.py          领域数据结构与时间解析/显示
  planner.py         合管分组 + DFS 调度 + 不可行诊断 + 计划序列化
  replan.py          实绩分析、超窗剔除、槽日历播种、后缀续排
  security.py        封管凭据/回执 HMAC 与确定性回执号、规范化 JSON
  storage.py         排程台/现场台两套 SQLite schema 与仓库
  archive_store.py   底片档案库 schema 与收档/换夹/预约/领取/归还领域逻辑
  solutions.py       药液台账/用液实绩/停借通知/追溯判定（精确分数成分）
  httpkit.py         标准库 JSON HTTP 框架、故障板、HTTP 客户端
  seed.py            演示场景（两暗房/8 槽/2 路线/6 卷）
  scheduler_app.py   排程台进程入口与路由
  field_app.py       现场台进程入口与路由（含移交协议、入槽记药液编号）
  archive_app.py     底片档案借阅台进程入口与路由（含现场证据核实/用液导入/停借闸门）
  paper_store.py     相纸管理台 schema 与课程/学生/发放/批次结算/停用释放领域逻辑
  paper_field.py     相纸现场台 schema 与本地额度账/作业预留办结取消/停用闸门/导出
  paper_admin_app.py 相纸管理台进程入口与路由（8130，发放/同步批次/总览明细）
  paper_field_app.py 相纸现场台进程入口与路由（8131/8132，拉取/离线作业/导出）
examples/run_demo.py          处理管端到端演示（自启/重启三进程）
examples/run_archive_demo.py  底片收档→预约→换夹→换夹后领取→归还演示
examples/run_solution_demo.py 药液台账→用液导入→停借通知→更正/迟报改变交付演示
examples/run_paper_demo.py    课程相纸发放→离线作业竞争→停用/迟到结算→释放再发放演示
tests/               单元 + HTTP 集成测试（test_paper.py 覆盖相纸子系统）
runtime/demo/        胶片演示运行后生成的库、日志、pid（可删除）
runtime/archive_demo/、runtime/solution_demo/、runtime/paper_demo/  各示例独立运行目录
```

## 边界说明

* 仅使用 Python 3.11 标准库，无需 `pip install`；SQLite 以 WAL +
  `synchronous=FULL` + 显式 `BEGIN IMMEDIATE` 保证封管/回执等关键落库。
* 系统是**数据模拟后端**：时间戳由调用方给定（演示用模拟时钟），故障通过
  内存规则注入；未与任何真实暗房设备/传感器连接。
* 槽容量解释为“单批（单管）可容纳卷数”，结合“清洗完成前不得办理下一批”
  实现为同槽批次串行 + 清洗复位占用；若后续需要“同槽多管混装且总卷数≤容量”
  的并行批模式，可在 `planner.py` 的槽日历模型上扩展区间装箱。
