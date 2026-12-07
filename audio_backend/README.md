# 多展区音频插播接线后端（Python + SQLite，零第三方依赖）

开放日场景：多个展区的讲解员各用自己的扩声源，主控可发布临时插播。后端用有向带延时
通路、共享中继、多语音源准入与串音互斥组来建模，并以**设备回执驱动的状态机**保证
“切换不能凭最终配置判定、主控超时不变空、复位不恢复影子状态”。只模拟设备回执，
不接实体功放。

> 结算部分（合同 / 现场观测修订 / 逐秒分配 / 结算单与回执）见文末
> **「服务结算（开放日按实测计费）」**一章；可复跑示例为 `python3 -I billing_demo.py`。

## 运行

```bash
# 一键综合演示（自动起临时服务，跑完即销毁；输出全部断言结果）
python3 -I demo.py

# 场次预约 / 中继检修 / 接线单发布 / 主控交接综合示例（含中途重启）
python3 -I scheduling_demo.py

# 服务结算综合示例（观测更正转移应计、更正前结算行处理、回执/追回、重启续查、并发）
python3 -I billing_demo.py

# 离线分控托管双服务示例（主控授权 → 断网分控接线 → 带放音绑定交还，含双端重启）
python3 -I custody_demo.py

# 单独启动 HTTP 服务（--role master 主控；--role sub 分控，各自独立 SQLite 库）
python3 -I app.py --host 127.0.0.1 --port 8080 --db pa.db --role master
python3 -I app.py --host 127.0.0.1 --port 8090 --db sub.db --role sub
# 对已运行的服务跑演示（会先清空库）
python3 -I demo.py --url http://127.0.0.1:8080
python3 -I scheduling_demo.py --url http://127.0.0.1:8080
python3 -I billing_demo.py --url http://127.0.0.1:8080
```

仅使用标准库（`http.server`、`sqlite3`、`threading`）。Python 3.10+。

## 领域模型与表（见 db.py）

| 表 | 含义 |
| --- | --- |
| `zones` | 展区，带 `delay_limit_ms` 端到端延时上限 |
| `relays` | 共享中继 |
| `paths` | **有方向**的音频通路 `src_node -> zone:<id>`，带 `delay_ms` 与沿途 `relays_csv` |
| `xtalk_groups` / `xtalk_members` | 串音互斥组，成员可为 relay/path/zone；组内不允许不同源同时放音 |
| `sources` / `guides` | 讲解源与讲解员（含当前归属展区、语种、是否在岗） |
| `zone_sources` | 每区能接受哪些源（多语音源准入） |
| `bindings` | 一次接线（源→区）的状态机 |
| `commands` | 设备命令（source_select/mute/release），带依赖链与回执状态 |
| `interruptions` / `interruption_zones` | 插播及其逐区结果（switched/blocked） |
| `events` | 全量审计流水 |

### 绑定/命令状态机

```
PENDING ──全部 source_select ACK──▶ ACTIVE ──mute 命令──▶ MUTING ──mute ACK──▶ RELEASED
   │                                  ▲                      │
   │任一命令主控超时                    │迟到ACK补齐确认链       │mute 超时/未确认
   ▼                                  │                      ▼
CONFIRM_UNKNOWN ──迟到ACK──▶ PENDING/ACTIVE              （路仍不空，等迟到确认）
   │
   └──迟到NACK / 任一NACK──▶ FAILED（对已确认切源补发 release 回滚）
```

关键语义：

- **确认前不放音**：新建绑定只发命令链（先静音旧路 → 沿途中继逐跳 source_select →
  功放 source_select），全部 CONFIRMED 才 ACTIVE。
- **主控超时不变空**：超时只把命令置 `TIMED_OUT`、绑定置 `CONFIRM_UNKNOWN`，
  资源继续占用；迟到 ACK/NACK 仍可改变结论。迟到 ACK 证明通信恢复后，同绑定其余
  TIMED_OUT 命令会重新纳入轮询。
- **静音未完成路不空**：`MUTING` 期间该路仍计占用，静音迟到确认后才 `RELEASED`。
- **同源共享合法**：同一源可经同一中继扇出到多区；不同源撞串音组/中继/通路则冲突。
  但 `CONFIRM_UNKNOWN` 即便同源也按未知阻断（不能假设设备实际选源）。
- **多插播部分重叠**：互斥判定下沉到目标区功放的“当前占用绑定”，逐区处理、不连带
  其他区。另一进行中插播已实际占用某区功放时，该区按占用（或占用方确认未知时按
  `confirm_unknown`）阻断；被阻断的插播不产生绑定、不构成覆盖；插播失败/结束释放后
  锁自然解除。
- **复位有序让位**：结束插播时 release/静音命令先于 restore 下发；复位重规划把这些
  “释放中绑定”列入白名单（功放/中继/通路/串音组检查均放行），因为它们确定性先让位，
  设备侧按命令顺序执行，不会串音。
- **复位无影子**：插播结束先拆插播绑定，再按讲解员**当前**归属（在岗/展区/语种）
  重新规划；讲解已退出或迁走则保持静音，改语种则按新语种类校验，绝不恢复旧绑定。
  restore 建立的绑定会解除与已结束插播的外键（`kind='restore'` 保留溯源），避免被
  后续规划误判为进行中插播的区间锁。

### 阻碍分类（规划器对每个目标区给出）

| top_blocker | 含义 |
| --- | --- |
| `delay` | 所有候选通路的延时都超过该区延时上限（最高优先级） |
| `confirm_unknown` | 所需中继/通路上有主控超时、确认未知的占用，按不空处理 |
| `occupied` | 功放/中继/通路被别的源占用、串音组冲突、语种不准入、无有向通路 |

无冲突的独立区不会被受阻区连带，照常切换。

## HTTP 接口（均为 JSON）

### 登记
- `POST /zones` `{id,name,delay_limit_ms}`
- `POST /relays` `{id,name}`
- `POST /xtalk-groups` `{id,name,members:[{member_type:relay|path|zone,member_id}]}`
- `POST /sources` `{id,language,kind:guide|master}`
- `POST /guides` `{id,name,source_id,language,zone_id}`
- `POST /zones/{zone_id}/allow-source` `{source_id}`
- `POST /paths` `{id,src_node,dst_node:"zone:<id>",delay_ms,relays:[...]}`
- `POST /admin/reset` 清空全部表

### 讲解归属变化（只改归属，不动现有接线）
- `POST /guides/{id}/move` `{to_zone}`（`null` = 退出）
- `POST /guides/{id}/language` `{language}`

### 接线/规划
- `POST /zones/{id}/connect` `{source_id}` 普通接线（不抢占，占用即 409）
- `POST /zones/{id}/probe` `{source_id}` 只规划不下发，返回候选与阻碍明细
- `POST /bindings/{id}/release` 手动拆线（发 mute/release，确认前不空）

### 插播
- `POST /interruptions` `{id,source_id,zone_ids:[...],note}`
  返回逐区 `switched`（含可落地有序 `steps`）与 `blocked`（含分类阻碍）
- `POST /interruptions/{id}/end` 结束并按当前讲解归属复位，返回 `reset_steps`/`silence`

### 设备回执与模拟（只模拟，不接实体功放）
- `POST /commands/{id}/receipt` `{ack:true|false,note}` 按命令身份反馈，迟到同样受理
- `POST /commands/sweep-timeouts` 主控超时扫描（资源不释放）
- `POST /mock/config` `{auto_ack,delay_ms}` 开关后台模拟设备自动回执
- `POST /mock/lost/{command_id}` 标记该路确认永久丢失
- `POST /mock/nack/{command_id}` 标记该路下次自动回执给 NACK

### 查询
- `GET /state` 全量快照（含所有表与事件流水）
- `GET /health`

## 一次插播的落地步骤（接口返回的 steps 即此结构）

1. 对目标区功放上的旧绑定下发 `mute`（旧绑定进入 MUTING，路不空）；
2. 沿选中通路的中继逐跳 `source_select`（`depends_on` 保证顺序确认）；
3. 末级功放 `source_select`；全部 ACK 后新绑定 ACTIVE 放音；
4. 旧绑定的 mute ACK 到达后 RELEASED 释放；未参与区域的命令一条都不发。

结束复位：对插播绑定发 mute/release → 查讲解员当前归属 → 重新规划 →
可接则建 restore 绑定，退出/迁走/改语种后受阻则保持 SILENCE 并说明原因。

---

# 场次预约、中继检修与接线交接（开放日多展区联订）

开放日的讲解/演出常要提前把多个展区一起订下。`scheduling.py` 在同一进程、
同一 SQLite 库内新增**排程域**，复用既有 zones/relays/paths/sources/
zone_sources/xtalk 拓扑与 `planner` 占用判定；**预约与发布阶段绝不产生设备
命令**，只有主控在开场时段内交接成功时才经既有绑定状态机下发命令，放音仍由
模拟回执决定。可复跑示例为 `python3 -I scheduling_demo.py`。

## 时间约定与虚拟时钟

- 业务时间一律为 **UTC 整数秒、半开区间 `[start_sec, end_sec)`**；
  真实 wall-clock 仅用于审计事件与设备命令超时。
- 为让本地示例无需真实等待，提供可持久化的虚拟时钟（偏移落在 `schedule_meta`，
  重启后仍生效）：`POST /admin/clock {"now_sec":1250}` 或 `{"offset_sec":1150}`，
  `GET /admin/clock` 查回。生产接入时把偏移保持为 0 即等于真实 UTC。

## 领域与表（见 scheduling.py）

| 表 | 含义 |
| --- | --- |
| `sessions` | 场次：编号、UTC 起止秒、状态 `TENTATIVE/PUBLISHED/CANCELLED/EXPIRED` |
| `session_zones` | 每场每区一条需求（要听到的已登记音源）+ 当前拟用/冻结通路 `planned_path_id` |
| `session_sheets` | 发布瞬间冻结的接线单（逐区通路 JSON、发布业务秒、延时之和），原样可查 |
| `relay_maintenance` | 中继检修申报：`SCHEDULED/REVOKED`，UTC 半开时段 |
| `handovers` | 已受理的交接请求（成功才落库；失败不留痕），冻结首次响应（绑定/命令编号） |
| `schedule_meta` | 排程域元数据（当前仅存虚拟时钟偏移） |

## 约束（同场、不同场一视同仁，按时间重叠判定）

- 每场每区整个时段固定用**同一条现有可达通路**，满足音源准入与延时上限；
- 时段重叠时同一展区不能重复预约；不同源不能同时使用同一中继或同一串音互斥组；
  **同源可共享**中继与互斥组（扇出合法）；
- 检修期间该中继谁都不能用；
- 受理新预约/检修前，所有**有效预约**（TENTATIVE+PUBLISHED 且未到期）必须仍能
  完整安排，否则整笔 409 拒绝，返回逐需求、逐候选的阻碍明细，原有数据不变；
- 未发布场次的通路可随时重排——包括**未直接用到检修中继**、因连带约束需要换路
  的场次；多方案时目标函数为“所有有效场次各区通路延时之和最小”，同分任选；
- 发布即冻结该场各区通路至该场结束，后续任何重排/检修都不得改动冻结通路；
- 未发布场次开场前可取消；过了开场时刻仍未发布的由 `/sessions/sweep-expired`
  （列表/拟用方案查询也会顺带扫描）自动置 `EXPIRED`。

排程求解器（`solve_schedule`）是当前预约/检修的纯函数：MRV 回溯 + 固定需求
（已发布场次只能用冻结通路）优先落子 + 延时和剪枝，保证返回全局最小延时方案；
不可行时 `_diagnose` 给出 `delay / source_not_allowed / relay_under_maintenance /
zone_double_booked / relay_conflict / xtalk_conflict / no_path / frozen_path_gone`
等结构化原因。

## 主控交接（接线单 → 现场）

- 只能对 `PUBLISHED` 场次、在其 `[start,end)` 窗口内、带 `request_id` 发起；
- 必须使用**单上冻结通路**，按当前真实占用与设备确认状态（复用 `planner`：
  ACTIVE/PENDING/MUTING/CONFIRM_UNKNOWN 均算不空，确认未知按不空处理）逐区判定，
  **不抢占**已有接线；即使存在别的可行通路，冻结通路被占也整场受阻；
- 受阻返回 409 `handover_blocked`（逐区阻碍明细），库中不留本次绑定/命令/台账，
  场务排除障碍后可用**同一请求编号**重试；
- 一旦受理，整场 `kind='session'` 绑定与全部设备命令在**同一事务**内一次可见；
- 请求编号幂等：成功重送（含场次结束后）取回最初的绑定与命令编号；同号改参
  409 `idempotency_param_mismatch`；已交接场次换号再办
  409 `session_already_handed_over`；
- 场次结束后的收线沿用既有 `POST /bindings/{id}/release`，回执仍走
  `/commands/{id}/receipt` 与模拟设备开关。

## HTTP 接口（JSON）

```bash
# 虚拟时钟（演示用，偏移持久化）
POST /admin/clock   {"now_sec":1250}        # 或 {"offset_sec":1150}
GET  /admin/clock

# 场次预约（id 即场次编号；同号同内容幂等、同号异参 409）
POST /sessions      {"id":"SESS-B","start_sec":1200,"end_sec":1300,
                     "zones":[{"zone_id":"Z3","source_id":"S3"}],"note":""}
GET  /sessions                       # 列表（可 ?status=TENTATIVE）
GET  /sessions/SESS-B                # 场次详情（含发布后接线单）
GET  /schedule/plan                  # 当前拟用通路：逐区分配/固定标记/延时和/阻碍
POST /sessions/SESS-B/publish        # 发布并冻结接线单（重复发布幂等返回原单）
GET  /sessions/SESS-B/sheet          # 冻结接线单原样查回
POST /sessions/SESS-B/cancel         # 未发布且未开场可取消
POST /sessions/sweep-expired         # 过开场未发布自动失效

# 中继检修（id 即检修单号；同号同内容幂等）
POST /relay-maintenance   {"id":"MNT-R1","relay_id":"R1",
                           "start_sec":1230,"end_sec":1270,"note":""}
GET  /relay-maintenance               # 可 ?status=SCHEDULED
POST /relay-maintenance/MNT-R1/revoke # 仅尚未开始的检修可撤销

# 主控交接（request_id 也接受 idempotency_key / biz_id）
POST /handovers   {"request_id":"REQ-H-1","session_id":"SESS-H"}
GET  /handovers/REQ-H-1              # 查回已受理交接（最初绑定/命令编号）
```

错误码与既有后端一致：400 缺字段/时间非法、404 不存在、409 业务冲突
（`no_feasible_schedule` / `session_exists` / `maintenance_exists` /
`session_published` / `session_already_started` / `session_not_published` /
`outside_session_window` / `handover_blocked` /
`idempotency_param_mismatch` / `session_already_handed_over`）。
所有写操作与接线、结算共用同一把 `RLock`，配合 SQLite 事务串行化；
`POST /admin/reset` 在同一把锁内连调度表一并清空。

## 可复跑示例 `scheduling_demo.py`（71 项断言）

```bash
python3 -I scheduling_demo.py                 # 自动起临时服务，中途杀进程同库重启
python3 -I scheduling_demo.py --url http://127.0.0.1:8080
```

覆盖：半开 UTC 秒与虚拟时钟、同区重复预约/异源中继与串音互斥/同源共享/
延时超限的受理与拒绝明细、**R1 检修先被无法绕行的场次挡住、取消后引发 B/C
两场连带调线（含未直接用 R1 的 C 换路）并取全局最小延时和**、发布冻结与
冻结通路抗检修、取消与开场自动失效、**现场仍有占用导致整场交接推迟（不留痕、
同号重试成功）、原子受理、成功重放取回最初编号、同号改参与换号再办拒绝、
原接口收线**、8/6 线程并发去重与互斥、**重启后预约/检修/接线单/交接全一致**、
与既有插播和结算入口共存。

---

# 服务结算（开放日按各展区实际听到的内容计费）

开放日结束后，主办方按各展区**现场观测到的音源**与服务商结算。结算域在同一进程、
同一 SQLite 库内新增（`billing.py`，零第三方依赖），复用既有 `zones` / `sources`
登记与 HTTP 框架；**结算只认现场观测报告，不读取接线绑定/命令状态**——命令已确认或
已发出都不能替代现场观测。所有财务记录与接线记录同库持久化，现场清场（接线复位）
后仍可查账，进程重启后可继续核对与回执。

## 领域与表（见 billing.py）

| 表 | 含义 |
| --- | --- |
| `contracts` | 合同：编号 `id`、服务商 `provider`、已登记音源 `source_id`（FK sources）、目标展区 `zone_ids_json`（FK zones）、服务起止秒 `start_sec/end_sec`（整数秒、半开 `[start,end)`）、同时听到该源的最少展区数 `min_zones`、`priority`（越大越高）、`price_cents`（每个达标秒单价，正整数分）。**登记后条款固定**，无修改/删除接口 |
| `observation_reports` | 现场观测报告（按 `report_id`）：某展区某秒区间实际听到某音源；`revision` 当前修订号，`status=active/revoked` |
| `observation_revisions` | 报告每次 submit/correct/revoke 的不可变内容快照与操作业务编号；结算行冻结的“采用的观测修订”指向这里 |
| `settlement_statements` | 结算单（出单业务编号即单号 `id`）：服务商、截止秒 `as_of_sec`、`summary_json`（行数/暂缓/无差额/合计） |
| `settlement_lines` | 结算行：单内每合同至多一行；带符号 `amount_cents`（正应付、负追回）、`status=PENDING/SUCCESS/FAILED`，并冻结 `interval_json`（计费区间+达标秒）、`observations_json`（采用的报告修订）、`basis_json`（逐秒分配依据），以及出单时应计/已结算快照；回执业务编号与结果也落此行 |
| `idem_ops` | 调用者业务编号幂等台账：全局业务编号命名空间（`scope='billing'` + `biz_key`）→ 请求哈希 + 首次响应；哈希覆盖操作类型、路径参数与完整请求体 |

`POST /admin/reset` 会在同一把服务锁内先清空结算六张表再清空接线表（外键顺序安全）。

## 逐秒分配规则（`compute_allocation`，最新应计的唯一来源）

对每一个被有效观测覆盖的整数秒 `t`：

1. **展区观测裁决**：把该秒每个展区的报告按音源归并。
   - 同区同秒同源的多份报告只算**一个展区**（证据保留全部 `report_id@revision`）；
   - 同区同秒的观测指向**不同源** → 该展区该秒标记 `conflict`，**不给任何合同计费**。
2. **合同排序**：取所有满足 `start_sec <= t < end_sec`（当时生效）的合同，按
   `(-priority, 合同编号字典序)` 排序。注意：结算截止时刻尚未结束的合同也在其中，
   仍按规则占用展区。
3. **逐合同取用**：在其目标展区中，找出“该秒唯一听到本合同音源、且尚未被更高优先
   合同占用”的展区，按**展区编号字典序**排列；
   - 可用数 `>= min_zones` → 该合同本秒计 **1 个达标秒**（金额 += `price_cents`），
     并**只占用前 `min_zones` 个展区**；多出来的可用区不占用，留给低优先合同；
   - 未达门槛 → 不达标、**不占展区**。
4. 同一展区同一秒至多归给一份合同。

观测更正/撤销后，下一次查询或出单都会用当前全部修订**整表重算**，因此高优先合同
因更正失去门槛而释放展区时，低优先合同会自动补达标（级联），无需额外触发。

## 结算与回执状态机

```
出单（仅 end_sec<=as_of 的已结束合同）
  ├─ 合同已有 PENDING 行 ──▶ 该合同暂缓出新行（写入 summary.deferred）
  ├─ delta = 最新应计 - 已成功(SUCCESS行金额合计) == 0 ──▶ summary.no_change，不出行
  └─ delta != 0 ──▶ 冻结行（金额=delta，可负=追回；冻结区间/修订/逐秒依据）
                    行状态 PENDING
                      ├─ 回执 success ──▶ SUCCESS，按原金额（含负额）入已成功净额
                      └─ 回执 failure ──▶ FAILED，该行释放（不计净额、不再阻塞），
                                         下次出单按最新应计重新核算
```

- 出单按**服务商**维度、带截止时刻 `as_of`；一张单可含该服务商多份合同的行，
  行顺序按合同编号。
- 每行可独立反馈成功/失败；**终态回执不能改写**（换业务编号再回执 → 409
  `line_terminal`）。
- 更正发生在出单之后：已发行的冻结金额与依据永不改变，可原样查回；之后通过
  “成功入账旧行 + 按新应计出差额调整单（可能是负的追回行）”或
  “失败释放旧行 + 按最新应计重新出单”完成衔接（`billing_demo.py` 两种路径都演示）。

## 幂等与并发

观测操作（提交/更正/撤销）、出单、行回执都在请求体带调用者提供的 `biz_id`
（也兼容 `idempotency_key` / `request_id`，出单还兼容 `statement_id`、回执兼容
`receipt_id` 作为编号字段）：

- 同一业务编号 + 同参数（ canonical JSON 哈希，含操作类型与路径参数）→ 直接返回
  **首次结果**（HTTP 200，响应体与首次一致，包括首次生成的行 id）；业务编号在
  观测/出单/回执三类操作间共用同一命名空间；
- 同业务编号但参数不同（或用于不同操作）→ 409 `idempotency_param_mismatch`，拒绝复用；
- 所有结算写操作与既有接线服务共用同一把 `RLock`，配合 SQLite 事务，
  更正/出单/回执并发时结果对应完整的办理顺序；幂等台账与业务写入同一事务提交；
- 全部状态在 SQLite 文件中，重启进程后单据、冻结依据、回执状态均可继续核对。

## HTTP 接口（JSON）

### 合同登记与核对

```bash
# 登记合同（条款固定；source_id/zone_ids 必须已通过 /sources、/zones 登记）
curl -s -X POST http://127.0.0.1:8080/contracts \
  -H 'Content-Type: application/json' -d '{
    "id": "C-A1", "provider": "声达服务商", "source_id": "S1",
    "zone_ids": ["Z1","Z2","Z3"],
    "start_sec": 0, "end_sec": 3600,
    "min_zones": 2, "priority": 10, "price_cents": 100}'
# → {"contract": {...}, "registered": true}

curl -s 'http://127.0.0.1:8080/contracts?provider=声达服务商'
# 逐合同最新应计：达标秒数、金额、每达标秒取用了哪些展区、证据是哪份报告的哪个修订
curl -s http://127.0.0.1:8080/contracts/C-A1/accrual
```

`GET /contracts/{id}/accrual` 返回关键字段：

```json
{
  "contract": {"id": "C-A1", "price_cents": 100, "...": "..."},
  "qualifying_second_count": 300,
  "accrued_cents": 30000,
  "qualifying_seconds": [0, 1, 2],
  "basis": [{"sec": 0, "qualifies": true,
             "assigned_zones": ["Z1", "Z2"],
             "assigned_evidence": [{"zone_id": "Z1",
               "evidence": [{"report_id": "R-001", "revision": 1}]}]}],
  "second_decisions": ["该合同在每个有观测秒的完整裁决（含 taken_zones/free_unused）"]
}
```

### 现场观测报告（报告编号 + 修订）

```bash
# 提交（biz_id 是本次操作的幂等业务编号，与 report_id 不同）
curl -s -X POST http://127.0.0.1:8080/observations \
  -H 'Content-Type: application/json' -d '{
    "biz_id": "OP-OBS-0001", "report_id": "R-001",
    "zone_id": "Z1", "source_id": "S1",
    "start_sec": 100, "end_sec": 400}'

# 更正：必须带报告当前修订号；只传需要改的字段
curl -s -X POST http://127.0.0.1:8080/observations/R-001/correct \
  -H 'Content-Type: application/json' -d '{
    "biz_id": "OP-OBS-0002", "expected_revision": 1,
    "end_sec": 500, "note": "复核延长"}'
# 旧修订号 → 409 revision_conflict（响应带 current_revision）

# 撤销（同样带当前修订）
curl -s -X POST http://127.0.0.1:8080/observations/R-002/revoke \
  -H 'Content-Type: application/json' -d '{
    "biz_id": "OP-OBS-0003", "expected_revision": 1}'

curl -s 'http://127.0.0.1:8080/observations?report_id=R-001'  # 报告 + 全部修订链
curl -s http://127.0.0.1:8080/billing/allocation             # 全量逐秒裁决快照
```

### 财务对账、出单与回执

```bash
# 逐合同核对：最新应计 / 已成功结算净额 / 待回执金额 / 差额 / 全部行
curl -s 'http://127.0.0.1:8080/providers/声达服务商/reconciliation?as_of=3600'

# 出单（biz_id 即结算单编号；as_of=截止秒，只收 end_sec<=as_of 的合同）
curl -s -X POST http://127.0.0.1:8080/settlements \
  -H 'Content-Type: application/json' -d '{
    "biz_id": "ST-2026-001", "provider": "声达服务商", "as_of": 3600}'
# → statement.lines[]，每行含 id / amount_cents(带符号) / status=PENDING /
#   interval（冻结计费区间）/ observations（采用的报告修订快照）/ basis（逐秒依据）/
#   summary.deferred（待回执暂缓）/ summary.no_change（零差额）

curl -s http://127.0.0.1:8080/settlements/ST-2026-001   # 原样查回整张单
curl -s 'http://127.0.0.1:8080/settlements?provider=声达服务商'
curl -s http://127.0.0.1:8080/settlement-lines/<line_id>

# 每行单独回执（biz_id 为回执业务编号）
curl -s -X POST http://127.0.0.1:8080/settlement-lines/<line_id>/feedback \
  -H 'Content-Type: application/json' \
  -d '{"biz_id": "RC-2026-001-L1", "result": "success", "note": "已到账"}'
# result=failure 则该行 FAILED 并释放；终态后再回执 → 409 line_terminal
```

错误响应统一为 JSON：400 缺字段/参数非法、404 不存在、409 业务冲突
（`contract_exists` / `report_exists` / `revision_conflict` /
`idempotency_param_mismatch` / `line_terminal`），HTTP 状态码与既有后端一致。

## 可复跑示例 `billing_demo.py`

```bash
python3 -I billing_demo.py                 # 自动起临时服务、跑完销毁；中途重启同一库
python3 -I billing_demo.py --url http://127.0.0.1:8080
```

71 项断言覆盖：合同/观测登记校验与幂等（同号同内容重放、同号异参 409、
业务编号跨操作复用拒绝、`biz_id/idempotency_key` 等字段别名）、
更正乐观锁、**R3 补长导致 CA 应计 300→600、CB 150→0 的合同间转移**、
更正前已发行的冻结快照（R3@1 vs 更正后 R3@2）原样查回、旧行 success 入账后
出 `+300` 调整行与 `-150` 追回行、失败释放后按最新应计重出、待回执行暂缓、
高优先合同撤销观测释放展区引发低优先补达标、未结束合同在截止时刻仍占位、
异源冲突区不计费、8+4 线程并发提交去重、走既有接线/拆线完成现场清场后财务金额
不变、**杀进程并用同一 SQLite 文件重启后
续查并完成回执**，最终各服务商 `最新应计 == 已成功结算净额`、再出单零新行。

---

# 离线分控托管（开放日易断网展区的分控自治与归还）

开放日部分展区容易断网。网络可用时，主控把一组**已登记接线通路**临时授权给
某个分控；断网后分控用自己的服务与 SQLite 库继续给这些展区接线、拆线、处理
模拟设备回执；网络恢复后主控零命令接管现场。所有跨服务传递都是自洽的 JSON
文件（授权文档 / 交还记录，带 canonical SHA-256 摘要），**服务之间无需在线
互访**，按可信场务 + 可信分控建模。可复跑示例为 `python3 -I custody_demo.py`
（自动起主控、分控两个进程、两个独立库，中途各杀进程重启一次）。

## 角色与启动

| 角色 | 启动 | 库 | 能做什么 |
| --- | --- | --- | --- |
| 主控 `--role master`（默认） | `app.py --role master` | master.db | 登记/接线/插播/排程/结算 + 托管授权与接收交还 |
| 分控 `--role sub` | `app.py --role sub` | sub.db（独立） | 导入授权、托管期接线/拆线/回执、封存交还 |

分控库只通过授权文档获得拓扑，不含任何主控专属接口（`/sessions`、`/contracts`、
`/zones` 登记、`/interruptions` 等在分控上一律 404）；主控也没有 `/sub/*` 路由。

## 托管范围与授权前提

办理托管提供 **分控编号 `sub_id`、办理编号 `custody_id`、一组已登记通路
`paths`**。范围自动展开（见 `custody.compute_scope`）：

- 这些通路本身、通路终点**展区功放**、沿途全部**中继**；
- 与通路、展区或中继关联的**串音互斥组整组**（含组内范围外成员）。

只有同时满足下列条件主控才授权（任一不满足整笔 409，原数据不变）：

1. 范围内设备已**空闲**：无 ACTIVE/PENDING/MUTING/CONFIRM_UNKNOWN 绑定
   （`custody_resources_busy`，确认未知按不空处理）；
2. 范围内**没有未决设备命令**：无 PENDING/TIMED_OUT 命令，超时视为确认未知
   （`custody_commands_pending`）；
3. 与其他**未归还**托管互不重叠（`custody_overlap`，明细到资源）；
4. 同一分控同一时刻只接一份（`sub_controller_busy`）。

**授权即预留**：授权落库后这些资源就留给该分控，即使授权文档还没送到、分控
一直离线。主控侧的普通接线、插播及复位、场次现场交接只能用托管范围之外的
资源——规划器新增 `custody` 阻碍（与延时/确认未知/占用并列），**有可行替代
通路时仍可办理**（自动绕行）；排程求解器对未发布场次剔除一切命中托管资源的
候选，已发布冻结单不改路、到交接窗口才被 `custody` 挡住。主控只能变更不影响
托管范围的拓扑与准入（`custody_resource_locked`）。**场次预约与结算仍在主控
办理。**

## 分控托管期（断网自治）

分控导入授权后（`IMPORTED`），只能对**本单通路**办理普通接线、拆线与按命令
身份的回执，沿用既有的音源准入、延时、占用、串音与设备确认规则（复用同一套
`planner` 与绑定/命令状态机）；越界即 `custody_out_of_scope`。回执按命令身份
处理，超时视为确认未知。每份托管有独立身份，一分控同时刻只接一份。

## 封存与交还（静音失败不能当成已静音）

分控申请交还前先**封存**（`SEALED`），前提：

- 所有相关设备命令都有**确定结果**（仅 CONFIRMED/NACKED；PENDING/TIMED_OUT
  会被 `handback_not_ready` 挡下并逐项说明 `command_undecided`）；
- 现场只留下**确认在放音**（ACTIVE）或**确认空闲**（RELEASED / 干净 FAILED）
  的资源；PENDING/MUTING/CONFIRM_UNKNOWN 一律 `binding_not_settled`；
- 拆线/静音曾被 NACK 的 FAILED 绑定报 `teardown_not_confirmed`——**静音失败
  不能当成已静音**，分控必须重新下发拆线并取得确认后才能封存。

封存后分控即停止对这份托管发出任何设备动作。主控接收时验证记录完整且匹配
当前托管（身份、`auth_hash`、范围、命令终态、编号无碰撞），通过后在**同一
事务、零条设备命令**内一次接管全部绑定（含已拆线）、命令及结果与审计事件；
正在放音的绑定此后按现有占用处理，**原绑定编号可直接
`/bindings/{id}/release` 收线**。校验失败（`handback_invalid` /
`custody_content_conflict`）则不接管，**主控仍保留托管占用**。

## 幂等、重启与重送

四类操作各有按托管单隔离的幂等台账：`authorize / import / seal / handback`。
相同办理重放取**原结果**；同一身份内容冲突即拒绝（`custody_param_mismatch` /
`custody_content_conflict` / `custody_topology_conflict`）。旧授权或旧交还
重送只能查回原结果，不能改变后续托管和接线。全部状态在 SQLite 中，双端
杀进程重启后授权、封存、现场绑定/命令状态均可继续核对。

## HTTP 接口（JSON；主控 `/custodies/*`，分控 `/sub/*`）

```bash
# ---- 主控：授权（custody_id 也接受 id / biz_id / idempotency_key）----
curl -s -X POST http://127.0.0.1:8080/custodies/authorize -H 'Content-Type: application/json' -d '{
  "custody_id": "CUST-1", "sub_id": "SUB-1",
  "paths": ["PA_Z1", "PA_Z2", "PB_Z2", "PC_Z3"]}'
# -> status=AUTHORIZED，返回 scope（zones/relays/paths/xtalk_groups）、
#    auth_hash 与自洽 authorization 授权文档（含分控所需拓扑/准入/讲解归属）
curl -s http://127.0.0.1:8080/custodies                # 托管单列表
curl -s http://127.0.0.1:8080/custodies/CUST-1         # 单详情（含授权/交还原文）

# ---- 场务把 authorization 转交给分控（离线可用文件中转）----
curl -s -X POST http://127.0.0.1:8090/sub/custodies/import -H 'Content-Type: application/json' \
  -d '{"authorization": { ...授权文档... }}'
curl -s http://127.0.0.1:8090/sub/custody/active       # 当前生效托管

# ---- 分控：托管期接线 / 拆线 / 模拟设备回执（仅本单范围）----
curl -s -X POST http://127.0.0.1:8090/sub/zones/Z1/connect -H 'Content-Type: application/json' -d '{"source_id":"SA"}'
curl -s -X POST http://127.0.0.1:8090/sub/bindings/<bind_id>/release
curl -s -X POST http://127.0.0.1:8090/sub/commands/<cmd_id>/receipt -H 'Content-Type: application/json' -d '{"ack":true}'

# ---- 分控：封存并取回交还记录 ----
curl -s -X POST http://127.0.0.1:8090/sub/custodies/seal-handback -H 'Content-Type: application/json' -d '{"custody_id":"CUST-1"}'
curl -s http://127.0.0.1:8090/sub/custodies/CUST-1/handback   # 查回 handback（含 handback_hash）

# ---- 场务把 handback 转交主控，主控零命令接管 ----
curl -s -X POST http://127.0.0.1:8080/custodies/receive-handback -H 'Content-Type: application/json' \
  -d '{"handback": { ...交还记录... }}'
# -> status=RETURNED，imported.device_commands_issued=0，active_bindings 可按原编号收线
```

模拟设备开关两端一致：`POST /mock/config {auto_ack,delay_ms}`、
`/mock/lost/{cmd}`（确认永久丢失）、`/mock/nack/{cmd}`（下次回执 NACK）、
`POST /commands/sweep-timeouts`（超时扫描，资源不释放）。

错误码：400 缺字段/参数非法、404 不存在或路由不属本角色、409 业务冲突
（`custody_resources_busy` / `custody_commands_pending` / `custody_overlap` /
`sub_controller_busy` / `custody_param_mismatch` / `custody_content_conflict` /
`custody_topology_conflict` / `custody_resource_locked` / `custody_out_of_scope` /
`no_active_custody` / `handback_not_ready` / `handback_invalid`，规划器阻碍
新增 `custody`）。

## 可复跑示例 `custody_demo.py`（72 项断言）

```bash
python3 -I custody_demo.py
```

覆盖：授权四前提（含确认未知不空、FAILED 回滚命令未决）与同号重放/改参拒绝、
**授权即预留且分控离线也生效**、主控接线/插播/复位/交接的 custody 护栏与
替代通路绕行、拓扑准入受限而预约/结算照常、分控拓扑冲突拒绝与导入幂等、
断网同源扇出/异源串音/拆线确认链、超时确认未知与**静音 NACK 后重拆收敛**、
封存受阻原因与封存后停手、双端重启持久化、**摘要不符/内容不完整拒绝且占用
保留**、零命令接管后放音绑定按原编号收线且全部历史保留、旧单据重送不改现状、
归还后同一分控以全新身份再接一单。
