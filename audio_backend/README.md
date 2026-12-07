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

# 服务结算综合示例（观测更正转移应计、更正前结算行处理、回执/追回、重启续查、并发）
python3 -I billing_demo.py

# 单独启动 HTTP 服务
python3 -I app.py --host 127.0.0.1 --port 8080 --db pa.db
# 对已运行的服务跑演示（会先清空库）
python3 -I demo.py --url http://127.0.0.1:8080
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
