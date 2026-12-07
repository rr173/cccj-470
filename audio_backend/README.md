# 多展区音频插播接线后端（Python + SQLite，零第三方依赖）

开放日场景：多个展区的讲解员各用自己的扩声源，主控可发布临时插播。后端用有向带延时
通路、共享中继、多语音源准入与串音互斥组来建模，并以**设备回执驱动的状态机**保证
“切换不能凭最终配置判定、主控超时不变空、复位不恢复影子状态”。只模拟设备回执，
不接实体功放。

## 运行

```bash
# 一键综合演示（自动起临时服务，跑完即销毁；输出全部断言结果）
python3 -I demo.py

# 单独启动 HTTP 服务
python3 -I app.py --host 127.0.0.1 --port 8080 --db pa.db
# 对已运行的服务跑演示（会先清空库）
python3 -I demo.py --url http://127.0.0.1:8080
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
