# -*- coding: utf-8 -*-
"""场次预约 / 中继检修 / 接线单发布 / 主控交接域（零第三方依赖，同一 SQLite 库）。

业务语义（对应需求）：

* 场务按场次预约：场次编号 + UTC 整数秒半开区间 [start_sec, end_sec) +
  每个参演展区要听到的“已登记音源”。同一场每区一条需求。
* 每场每区在整个时段内固定使用**同一条现有可达通路**，且必须满足音源准入
  （zone_sources）与端到端延时上限（zones.delay_limit_ms）。
* 时段冲突规则（同场、不同场一视同仁）：
    - 场次时段重叠时，同一展区不能被重复预约（同区同时刻至多一条需求）；
    - 不同源不能在重叠时段同时使用同一中继或同一串音互斥组；
    - 同源可以共享中继与互斥组（扇出合法）。
* 设备员可对已登记中继申报未来检修时段；检修期间该中继谁都不能用；
  尚未开始的检修可以撤销。
* 受理新预约/检修前，必须保证所有“有效预约”（未发布 TENTATIVE + 已发布
  PUBLISHED，且尚未到期）仍能完整安排。找不到完整方案则整笔拒绝，
  原有预约、检修、已发布接线单一律不变，并返回挡住安排的约束明细。
* 未发布场次的通路可以随时重排（含未直接用到检修中继的场次，允许连带调线）；
  多方案时取“所有有效场次各区通路延时之和最小”，同分任选。
* 开场前发布某场接线单：发布瞬间重算并冻结该场各区通路，固定至该场结束，
  可原样查回；此后任何重排都不得改动固定通路。
* 未发布场次可在开场前取消；过了开场时刻仍未发布的场次由超时扫描自动失效。
* 主控只能持“已发布接线单”在该场时段内发起一次交接（带请求编号）：
    - 必须使用单上通路，按当前真实占用与设备确认状态判断能否整场交付，
      不抢占已有接线；预约与发布阶段绝不产生任何设备命令；
    - 交接失败返回受阻原因，库中不留本次绑定/命令，排除障碍后可重试；
    - 受理成功时整场绑定与设备命令在同一事务内一次可见；放音仍由原有
      设备回执流程（commands 状态机）决定；
    - 请求编号幂等：成功重送取回最初的绑定与命令编号（场次结束后亦然）；
      同号改参拒绝；已交接场次不能换另一个请求编号再办。
* 场次结束后的收线沿用既有 /bindings/{id}/release 与插播复位接口。

时间：业务时间一律为 UTC 整数秒。为让本地示例可复跑，提供可设定的虚拟时钟
（/admin/clock，偏移量持久化在 schedule_meta，服务重启后仍生效）；
真实 wall-clock 仅用于审计事件与设备命令超时。
"""
from __future__ import annotations

import json
import threading
import time
from typing import Any, Optional

from db import all_rows, one
from planner import PlanContext, plan_zone
from service import BadRequest, Conflict, NotFound

# ---------------------------------------------------------------------------
# 表结构
# ---------------------------------------------------------------------------

SCHEDULING_SCHEMA = """
-- 场次预约
CREATE TABLE IF NOT EXISTS sessions (
    id TEXT PRIMARY KEY,                     -- 场次编号
    start_sec INTEGER NOT NULL,              -- UTC 起秒（含）
    end_sec INTEGER NOT NULL,                -- UTC 止秒（不含，半开）
    status TEXT NOT NULL,                    -- TENTATIVE/PUBLISHED/CANCELLED/EXPIRED
    note TEXT NOT NULL DEFAULT '',
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL
);

-- 场次的逐区需求（每场每区一行；source_id=该展区整场要听到的已登记音源）
CREATE TABLE IF NOT EXISTS session_zones (
    session_id TEXT NOT NULL REFERENCES sessions(id),
    zone_id TEXT NOT NULL,
    source_id TEXT NOT NULL,
    planned_path_id TEXT,                    -- 当前拟用通路（未发布可重排；发布后冻结）
    PRIMARY KEY(session_id, zone_id)
);

-- 已发布接线单：发布时冻结的逐区通路，原样可查回
CREATE TABLE IF NOT EXISTS session_sheets (
    session_id TEXT NOT NULL PRIMARY KEY REFERENCES sessions(id),
    published_at_sec INTEGER NOT NULL,       -- 发布时的业务秒（虚拟时钟）
    total_delay_ms INTEGER NOT NULL,         -- 冻结方案该场延时之和
    lines_json TEXT NOT NULL,                -- 冻结的逐区通路明细
    created_at REAL NOT NULL
);

-- 中继检修申报
CREATE TABLE IF NOT EXISTS relay_maintenance (
    id TEXT PRIMARY KEY,                     -- 检修单号
    relay_id TEXT NOT NULL,                  -- 已登记中继
    start_sec INTEGER NOT NULL,
    end_sec INTEGER NOT NULL,                -- 半开
    status TEXT NOT NULL,                    -- SCHEDULED / REVOKED
    note TEXT NOT NULL DEFAULT '',
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL
);

-- 主控交接请求（成功才落库；失败不留痕，允许同请求编号排除障碍后重试）
CREATE TABLE IF NOT EXISTS handovers (
    request_id TEXT PRIMARY KEY,             -- 调用者提供的请求编号
    session_id TEXT NOT NULL REFERENCES sessions(id),
    signature_json TEXT NOT NULL,            -- 首次请求参数哈希前的 canonical 签名
    status TEXT NOT NULL DEFAULT 'ACCEPTED', -- 当前只落 ACCEPTED
    response_json TEXT NOT NULL,             -- 首次受理响应（绑定/命令编号），重放取回
    created_at_sec INTEGER NOT NULL,
    created_at REAL NOT NULL
);

-- 调度域元数据（当前仅存虚拟时钟偏移，持久化以便重启一致）
CREATE TABLE IF NOT EXISTS schedule_meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
"""

SESSION_TENTATIVE = "TENTATIVE"
SESSION_PUBLISHED = "PUBLISHED"
SESSION_CANCELLED = "CANCELLED"
SESSION_EXPIRED = "EXPIRED"
ACTIVE_SESSION_STATUSES = (SESSION_TENTATIVE, SESSION_PUBLISHED)

MAINT_SCHEDULED = "SCHEDULED"
MAINT_REVOKED = "REVOKED"

HANDOVER_ACCEPTED = "ACCEPTED"


def init_scheduling_db(conn) -> None:
    conn.executescript(SCHEDULING_SCHEMA)
    conn.commit()


def _overlap(a_start: int, a_end: int, b_start: int, b_end: int) -> bool:
    """半开区间重叠判定：[a_start,a_end) 与 [b_start,b_end)。"""
    return a_start < b_end and b_start < a_end


# ---------------------------------------------------------------------------
# 时间展开的全局排程求解器（纯读 + 内存计算，不写业务表）
# ---------------------------------------------------------------------------

def _path_relays(relays_csv: str) -> list[str]:
    return [r.strip() for r in relays_csv.split(",") if r.strip()]


def solve_schedule(conn, now_sec: int,
                   custody_guard: Optional[dict[str, Any]] = None) -> dict[str, Any]:
    """对当前全部有效预约 + 有效检修求完整可行方案。

    固定需求（已发布场次）只能用冻结通路；可变需求（未发布场次）可在其
    候选通路内重排。目标：所有有效场次各区通路延时之和最小。

    custody_guard：离线分控托管期间主控拟排须绕行的资源范围
    （zones/relays/paths/xtalk_groups）。已发布冻结的托管通路不从候选剔除——
    它在发布时合法，仍须按原接线单办理（真到交接窗口由交接接口按托管占用
    挡住并返回 custody 阻碍）。

    返回:
      {"feasible": bool,
       "assignments": [{session_id, zone_id, source_id, path_id, delay_ms,
                        relays, fixed}],
       "total_delay_ms": int,
       "blockers": [...]}      # 不可行时的逐需求约束明细
    """
    custody_guard = custody_guard or {}
    guard_zones = set(custody_guard.get("zones", ()))
    guard_relays = set(custody_guard.get("relays", ()))
    guard_paths = set(custody_guard.get("paths", ()))
    guard_groups = set(custody_guard.get("xtalk_groups", ()))

    def touches_custody(cand: dict, zone_id: str) -> bool:
        if zone_id in guard_zones or cand["path_id"] in guard_paths:
            return True
        if set(cand["relays"]) & guard_relays:
            return True
        if set(cand["xtalk_groups"]) & guard_groups:
            return True
        return False
    sessions = [dict(r) for r in all_rows(
        conn, "SELECT * FROM sessions WHERE status IN (?,?) ORDER BY id",
        ACTIVE_SESSION_STATUSES)]
    maint = [dict(r) for r in all_rows(
        conn, "SELECT * FROM relay_maintenance WHERE status=? ORDER BY id",
        (MAINT_SCHEDULED,))]
    # 已过去的检修窗不再约束未来排程
    maint = [m for m in maint if m["end_sec"] > now_sec]

    # 串音组成员索引： "relay:R1" / "path:P1" / "zone:Z1" -> [group_id,...]
    xtalk_index: dict[str, list[str]] = {}
    for r in all_rows(conn, "SELECT group_id,member_type,member_id "
                            "FROM xtalk_members"):
        xtalk_index.setdefault(f"{r['member_type']}:{r['member_id']}", []).append(
            r["group_id"])

    reqs: list[dict[str, Any]] = []
    for s in sessions:
        for zrow in all_rows(
                conn,
                "SELECT * FROM session_zones WHERE session_id=? ORDER BY rowid",
                (s["id"],)):
            z = dict(zrow)
            zone = one(conn, "SELECT * FROM zones WHERE id=?", (z["zone_id"],))
            admitted = one(
                conn,
                "SELECT 1 FROM zone_sources WHERE zone_id=? AND source_id=?",
                (z["zone_id"], z["source_id"]))
            paths = [dict(p) for p in all_rows(
                conn,
                "SELECT * FROM paths WHERE src_node=? AND dst_node=? "
                "ORDER BY delay_ms ASC, id ASC",
                (z["source_id"], f"zone:{z['zone_id']}"))]
            candidates: list[dict[str, Any]] = []
            for p in paths:
                relays = _path_relays(p["relays_csv"])
                static_ok = True
                static_reason = ""
                if zone is not None and p["delay_ms"] > zone["delay_limit_ms"]:
                    static_ok = False
                    static_reason = ("delay",
                                     {"delay_ms": p["delay_ms"],
                                      "limit_ms": zone["delay_limit_ms"]})
                elif not admitted:
                    static_ok = False
                    static_reason = ("source_not_allowed",
                                     {"detail": f"展区 {z['zone_id']} 未准入音源 "
                                                f"{z['source_id']}"})
                groups: set[str] = set()
                for key in ([f"relay:{r}" for r in relays]
                            + [f"path:{p['id']}", f"zone:{z['zone_id']}"]):
                    groups.update(xtalk_index.get(key, ()))
                candidates.append({
                    "path_id": p["id"], "delay_ms": p["delay_ms"],
                    "relays": relays, "xtalk_groups": groups,
                    "static_ok": static_ok, "static_reason": static_reason,
                })
            fixed = s["status"] == SESSION_PUBLISHED
            reqs.append({
                "session_id": s["id"], "zone_id": z["zone_id"],
                "source_id": z["source_id"],
                "start_sec": s["start_sec"], "end_sec": s["end_sec"],
                "fixed": fixed, "frozen_path_id": z["planned_path_id"],
                "candidates": candidates,
            })

    def candidate_conflicts(req: dict, cand: dict,
                            other: dict, other_cand: dict) -> Optional[str]:
        """两个需求各自选定通路后在时间维度上的冲突类型；None 表示兼容。"""
        if not _overlap(req["start_sec"], req["end_sec"],
                        other["start_sec"], other["end_sec"]):
            return None
        if req["zone_id"] == other["zone_id"]:
            return "zone_double_booked"
        if req["source_id"] == other["source_id"]:
            return None  # 同源可共享中继 / 串音组
        if set(cand["relays"]) & set(other_cand["relays"]):
            return "relay_conflict"
        if cand["xtalk_groups"] & other_cand["xtalk_groups"]:
            return "xtalk_conflict"
        return None

    def maintenance_blocks(req: dict, cand: dict) -> list[dict]:
        out = []
        for m in maint:
            if m["relay_id"] in cand["relays"] and _overlap(
                    req["start_sec"], req["end_sec"],
                    m["start_sec"], m["end_sec"]):
                out.append({"maintenance_id": m["id"], "relay_id": m["relay_id"],
                            "start_sec": m["start_sec"], "end_sec": m["end_sec"]})
        return out

    # 固定需求的候选被限制为冻结通路；冻结通路若已不在候选表（拓扑被删），
    # 则该需求无候选，求解失败并给出明细。未发布需求先剔除托管候选——
    # 托管期间主控只能使用托管范围之外的资源（展区/中继/通路/串音组任一命中
    # 即绕行），有替代通路时仍可办理
    domains: list[list[dict[str, Any]]] = []
    for req in reqs:
        if req["fixed"]:
            frozen = [c for c in req["candidates"]
                      if c["path_id"] == req["frozen_path_id"]]
            domains.append(frozen)
        else:
            domains.append([c for c in req["candidates"]
                            if not touches_custody(c, req["zone_id"])])

    # MRV 顺序：固定需求优先（最先落子），其余按候选数升序
    order = sorted(range(len(reqs)),
                   key=lambda i: (0 if reqs[i]["fixed"] else 1,
                                  len(domains[i]), reqs[i]["session_id"],
                                  reqs[i]["zone_id"]))

    best: Optional[list[int]] = None
    best_delay = 0
    chosen: list[Optional[int]] = [None] * len(reqs)

    def feasible_pair(i: int, ci: int, j: int, cj: int) -> Optional[str]:
        return candidate_conflicts(reqs[i], domains[i][ci],
                                   reqs[j], domains[j][cj])

    def dfs(pos: int, acc_delay: int) -> None:
        nonlocal best, best_delay
        if best is not None and acc_delay >= best_delay:
            return  # 已有更优（或同分）方案，剪枝
        if pos == len(order):
            best = chosen[:]
            best_delay = acc_delay
            return
        i = order[pos]
        # 候选已按延时升序，先试低延时方案
        for ci, cand in enumerate(domains[i]):
            if not cand["static_ok"] or maintenance_blocks(reqs[i], cand):
                continue
            ok = True
            for earlier_pos in range(pos):
                j = order[earlier_pos]
                cj = chosen[j]
                if cj is None:
                    continue
                if feasible_pair(i, ci, j, cj) is not None:
                    ok = False
                    break
            if not ok:
                continue
            chosen[i] = ci
            dfs(pos + 1, acc_delay + cand["delay_ms"])
            chosen[i] = None

    dfs(0, 0)

    if best is not None:
        assignments = []
        for i, req in enumerate(reqs):
            cand = domains[i][best[i]]
            assignments.append({
                "session_id": req["session_id"], "zone_id": req["zone_id"],
                "source_id": req["source_id"], "path_id": cand["path_id"],
                "delay_ms": cand["delay_ms"], "relays": cand["relays"],
                "fixed": req["fixed"],
            })
        return {"feasible": True, "assignments": assignments,
                "total_delay_ms": best_delay, "blockers": []}

    return {"feasible": False, "assignments": [], "total_delay_ms": None,
            "blockers": _diagnose(reqs, domains, maint, maintenance_blocks,
                                  candidate_conflicts)}


def _diagnose(reqs, domains, maint, maintenance_blocks,
              candidate_conflicts) -> list[dict[str, Any]]:
    """不可行时逐需求、逐候选给出挡住安排的约束明细。"""
    blockers: list[dict[str, Any]] = []
    for i, req in enumerate(reqs):
        req_block: list[dict[str, Any]] = []
        if not domains[i]:
            req_block.append({
                "reason": "no_path" if not req["candidates"] else "frozen_path_gone",
                "detail": ("不存在源到展区的有向通路" if not req["candidates"]
                           else f"已发布冻结通路 {req['frozen_path_id']} 已不存在"),
            })
        for cand in domains[i] if domains[i] else req["candidates"]:
            if not cand["static_ok"]:
                reason, detail = cand["static_reason"]
                req_block.append({"path_id": cand["path_id"], "reason": reason,
                                  **detail})
                continue
            mb = maintenance_blocks(req, cand)
            if mb:
                req_block.append({"path_id": cand["path_id"],
                                  "reason": "relay_under_maintenance",
                                  "conflicts": mb})
                continue
            hits = []
            for j, other in enumerate(reqs):
                if j == i:
                    continue
                for oc in other["candidates"]:
                    if not oc["static_ok"]:
                        continue
                    reason = candidate_conflicts(req, cand, other, oc)
                    if reason:
                        hits.append({"reason": reason,
                                     "other_session_id": other["session_id"],
                                     "other_zone_id": other["zone_id"],
                                     "other_source_id": other["source_id"],
                                     "other_path_id": oc["path_id"]})
                        # 同区重复预约是最直接的约束，命中即足以说明该候选不可行；
                        # 其余类型继续枚举，保证排障明细完整
                        if reason == "zone_double_booked":
                            break
            if hits:
                req_block.append({"path_id": cand["path_id"],
                                  "reason": "schedule_conflict", "conflicts": hits})
        blockers.append({
            "session_id": req["session_id"], "zone_id": req["zone_id"],
            "source_id": req["source_id"], "fixed": req["fixed"],
            "candidate_blockers": req_block,
        })
    return blockers


# ---------------------------------------------------------------------------
# 服务
# ---------------------------------------------------------------------------

class SchedulingService:
    def __init__(self, conn, audio, lock: Optional[threading.RLock] = None) -> None:
        self.conn = conn
        self.audio = audio          # AudioService：交接时复用规划器与绑定状态机
        # 与接线 / 结算共用同一把 RLock：所有写操作全局线性化
        self.lock = lock or threading.RLock()

    # ------------------------------------------------------------- 虚拟时钟
    def _meta_get(self, key: str, default: Optional[str] = None) -> Optional[str]:
        row = one(self.conn, "SELECT value FROM schedule_meta WHERE key=?", (key,))
        return row["value"] if row else default

    def _meta_set(self, key: str, value: str) -> None:
        self.conn.execute(
            "INSERT INTO schedule_meta(key,value) VALUES(?,?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value", (key, value))

    def now_sec(self) -> int:
        """业务时钟：UTC 整数秒 = 真实秒 + 持久化偏移（演示用，重启一致）。"""
        offset = int(self._meta_get("clock_offset_sec", "0") or "0")
        return int(time.time()) + offset

    def set_clock(self, body: dict) -> dict:
        with self.lock:
            offset = body.get("offset_sec")
            now_value = body.get("now_sec")
            if offset is None and now_value is None:
                raise BadRequest("需提供 offset_sec 或 now_sec")
            if offset is not None:
                if isinstance(offset, bool) or not isinstance(offset, int):
                    raise BadRequest("offset_sec 必须是整数秒")
            else:
                if isinstance(now_value, bool) or not isinstance(now_value, int):
                    raise BadRequest("now_sec 必须是整数秒（UTC）")
                offset = int(now_value) - int(time.time())
            self._meta_set("clock_offset_sec", str(offset))
            self.conn.commit()
            return {"now_sec": self.now_sec(), "offset_sec": offset,
                    "real_sec": int(time.time())}

    def get_clock(self) -> dict:
        with self.lock:
            return {"now_sec": self.now_sec(),
                    "offset_sec": int(self._meta_get("clock_offset_sec", "0") or "0"),
                    "real_sec": int(time.time())}

    # ------------------------------------------------------------- 工具
    @staticmethod
    def _as_int_sec(value: Any, field: str) -> int:
        if isinstance(value, bool) or not isinstance(value, int):
            raise BadRequest(f"{field} 必须是 UTC 整数秒")
        return value

    def _event(self, ev_type: str, ref: str, message: str) -> None:
        self.conn.execute(
            "INSERT INTO events(ts,type,ref,message) VALUES(?,?,?,?)",
            (time.time(), ev_type, ref, message))

    def _replan_and_store(self, now_sec: int) -> dict[str, Any]:
        """重算全部有效预约，并把方案写回未发布场次的拟用通路。"""
        solution = solve_schedule(self.conn, now_sec, self._custody_guard())
        if not solution["feasible"]:
            return solution
        for a in solution["assignments"]:
            if a["fixed"]:
                continue  # 已发布通路冻结，绝不改写
            self.conn.execute(
                "UPDATE session_zones SET planned_path_id=? "
                "WHERE session_id=? AND zone_id=?",
                (a["path_id"], a["session_id"], a["zone_id"]))
        return solution

    def _custody_guard(self) -> dict[str, Any]:
        """当前有效托管的资源范围（主控排程须绕行；冻结单除外）。"""
        provider = getattr(self.audio, "custody_guard_provider", None)
        if provider is None:
            return {}
        guard = provider()
        return guard or {}

    def _custody_guard_ctx_kwargs(self) -> dict[str, Any]:
        guard = self._custody_guard()
        if not guard:
            return {}
        return {"custody_id": guard["custody_id"],
                "custody_zone_ids": set(guard["zones"]),
                "custody_relays": set(guard["relays"]),
                "custody_paths": set(guard["paths"]),
                "custody_xtalk_groups": set(guard["xtalk_groups"])}

    # ------------------------------------------------------------- 场次预约
    def create_session(self, body: dict) -> dict:
        with self.lock:
            try:
                return self._create_session(body)
            except Exception:
                self.conn.rollback()
                raise

    def _create_session(self, body: dict) -> dict:
        sid = body.get("id")
        if not isinstance(sid, str) or not sid:
            raise BadRequest("场次编号 id 不能为空")
        start = self._as_int_sec(body.get("start_sec"), "start_sec")
        end = self._as_int_sec(body.get("end_sec"), "end_sec")
        if start >= end:
            raise BadRequest("场次时段必须满足 start_sec < end_sec（半开区间）")
        zones = body.get("zones")
        if not isinstance(zones, list) or not zones:
            raise BadRequest("zones 必须是非空数组，每项含 zone_id 与 source_id")
        norm_zones: list[dict[str, str]] = []
        seen: set[str] = set()
        for item in zones:
            if not isinstance(item, dict) or not item.get("zone_id") \
                    or not item.get("source_id"):
                raise BadRequest("zones 每项必须含 zone_id 与 source_id")
            zid, src = str(item["zone_id"]), str(item["source_id"])
            if zid in seen:
                raise BadRequest(f"场次内展区 {zid} 重复")
            seen.add(zid)
            if one(self.conn, "SELECT 1 FROM zones WHERE id=?", (zid,)) is None:
                raise BadRequest(f"展区 {zid} 未登记")
            if one(self.conn, "SELECT 1 FROM sources WHERE id=?", (src,)) is None:
                raise BadRequest(f"音源 {src} 未登记")
            norm_zones.append({"zone_id": zid, "source_id": src})

        existing = one(self.conn, "SELECT * FROM sessions WHERE id=?", (sid,))
        if existing:
            # 幂等：同号同内容返回当前场次；同号异参拒绝
            sig = {"start_sec": start, "end_sec": end, "zones": norm_zones}
            old_sig = {"start_sec": existing["start_sec"],
                       "end_sec": existing["end_sec"],
                       "zones": [{"zone_id": r["zone_id"], "source_id": r["source_id"]}
                                 for r in all_rows(
                                     self.conn,
                                     "SELECT zone_id,source_id FROM session_zones "
                                     "WHERE session_id=? ORDER BY rowid", (sid,))]}
            if sig != old_sig:
                raise Conflict({"error": "session_exists", "session_id": sid,
                                "status": existing["status"],
                                "detail": "场次编号已存在且参数不同，拒绝复用编号"})
            return self.get_session(sid)

        now_sec = self.now_sec()
        if start <= now_sec:
            raise BadRequest("预约时段必须完全在未来（start_sec 须晚于当前业务时间）")

        ts = time.time()
        self.conn.execute(
            "INSERT INTO sessions(id,start_sec,end_sec,status,note,created_at,"
            "updated_at) VALUES(?,?,?,?,?,?,?)",
            (sid, start, end, SESSION_TENTATIVE, str(body.get("note", "")), ts, ts))
        self.conn.executemany(
            "INSERT INTO session_zones(session_id,zone_id,source_id,planned_path_id)"
            " VALUES(?,?,?,NULL)",
            [(sid, z["zone_id"], z["source_id"]) for z in norm_zones])

        solution = self._replan_and_store(now_sec)
        if not solution["feasible"]:
            raise Conflict({"error": "no_feasible_schedule", "session_id": sid,
                            "detail": "受理后无法保证所有有效预约完整安排，已拒绝本预约，"
                                      "原有预约/检修/接线单均未改变",
                            "blockers": solution["blockers"]})
        self._event("session.create", sid,
                    f"受理场次 {sid}：[{start},{end})，展区 {[z['zone_id'] for z in norm_zones]}"
                    f"；当前全局方案延时之和 {solution['total_delay_ms']}ms")
        self.conn.commit()
        return self.get_session(sid)

    def cancel_session(self, session_id: str, body: Optional[dict] = None) -> dict:
        with self.lock:
            try:
                s = one(self.conn, "SELECT * FROM sessions WHERE id=?", (session_id,))
                if not s:
                    raise NotFound(f"场次 {session_id} 不存在")
                now_sec = self.now_sec()
                if s["status"] == SESSION_CANCELLED:
                    return {"session_id": session_id, "status": SESSION_CANCELLED,
                            "idempotent": True}
                if s["status"] == SESSION_PUBLISHED:
                    raise Conflict({"error": "session_published", "session_id": session_id,
                                    "detail": "已发布接线单的场次不能取消"})
                if s["status"] == SESSION_EXPIRED or s["start_sec"] <= now_sec:
                    raise Conflict({"error": "session_already_started",
                                    "session_id": session_id,
                                    "detail": "过了开场时刻的未发布场次已自动失效，"
                                              "不能取消"})
                self.conn.execute(
                    "UPDATE sessions SET status=?,updated_at=? WHERE id=?",
                    (SESSION_CANCELLED, time.time(), session_id))
                # 释放资源后给其余未发布场次重新择优（连带调线的一部分）
                solution = self._replan_and_store(now_sec)
                self._event("session.cancel", session_id,
                            f"场务取消未发布场次 {session_id}；其余场次已重新择优，"
                            f"全局延时之和 {solution['total_delay_ms'] if solution['feasible'] else 'N/A'}")
                self.conn.commit()
                return {"session_id": session_id, "status": SESSION_CANCELLED,
                        "cancelled": True}
            except Exception:
                self.conn.rollback()
                raise

    def publish_session(self, session_id: str) -> dict:
        with self.lock:
            try:
                s = one(self.conn, "SELECT * FROM sessions WHERE id=?", (session_id,))
                if not s:
                    raise NotFound(f"场次 {session_id} 不存在")
                now_sec = self.now_sec()
                if s["status"] == SESSION_PUBLISHED:
                    # 幂等：原样查回已冻结接线单
                    return self._sheet_payload(session_id)
                if s["status"] in (SESSION_CANCELLED, SESSION_EXPIRED):
                    raise Conflict({"error": f"session_{s['status'].lower()}",
                                    "session_id": session_id,
                                    "detail": "该场次已取消或已失效，不能发布"})
                if s["start_sec"] <= now_sec:
                    raise Conflict({"error": "session_already_started",
                                    "session_id": session_id,
                                    "detail": "已过开场时刻，不能再发布接线单"})
                solution = self._replan_and_store(now_sec)
                if not solution["feasible"]:
                    raise Conflict({"error": "no_feasible_schedule",
                                    "session_id": session_id,
                                    "detail": "发布瞬间无法得到完整方案，拒绝发布，"
                                              "原有预约/检修/接线单均未改变",
                                    "blockers": solution["blockers"]})
                lines = [a for a in solution["assignments"]
                         if a["session_id"] == session_id]
                lines.sort(key=lambda a: a["zone_id"])
                total = sum(a["delay_ms"] for a in lines)
                frozen = [{"zone_id": a["zone_id"], "source_id": a["source_id"],
                           "path_id": a["path_id"], "delay_ms": a["delay_ms"],
                           "relays": a["relays"]} for a in lines]
                self.conn.execute(
                    "UPDATE sessions SET status=?,updated_at=? WHERE id=?",
                    (SESSION_PUBLISHED, time.time(), session_id))
                for a in lines:
                    self.conn.execute(
                        "UPDATE session_zones SET planned_path_id=? "
                        "WHERE session_id=? AND zone_id=?",
                        (a["path_id"], session_id, a["zone_id"]))
                self.conn.execute(
                    "INSERT INTO session_sheets(session_id,published_at_sec,"
                    "total_delay_ms,lines_json,created_at) VALUES(?,?,?,?,?)",
                    (session_id, now_sec, total,
                     json.dumps(frozen, ensure_ascii=False), time.time()))
                self._event("session.publish", session_id,
                            f"发布场次 {session_id} 接线单：{len(frozen)} 区通路冻结"
                            f"至该场结束，延时之和 {total}ms")
                self.conn.commit()
                return self._sheet_payload(session_id)
            except Exception:
                self.conn.rollback()
                raise

    def sweep_expired(self) -> dict:
        """过了开场时刻仍未发布的场次自动失效。"""
        with self.lock:
            try:
                now_sec = self.now_sec()
                rows = all_rows(
                    self.conn,
                    "SELECT id FROM sessions WHERE status=? AND start_sec<=?",
                    (SESSION_TENTATIVE, now_sec))
                for r in rows:
                    self.conn.execute(
                        "UPDATE sessions SET status=?,updated_at=? WHERE id=?",
                        (SESSION_EXPIRED, time.time(), r["id"]))
                    self._event("session.expire", r["id"],
                                f"场次 {r['id']} 过了开场时刻仍未发布，自动失效")
                if rows:
                    solution = self._replan_and_store(now_sec)
                    if not solution["feasible"]:
                        # 失效只会释放资源，理论上不会破坏可行性；防御性记录
                        self._event("scheduler.warning", "",
                                    f"失效扫描后出现不可排情况："
                                    f"{json.dumps(solution['blockers'], ensure_ascii=False)}")
                self.conn.commit()
                return {"now_sec": now_sec,
                        "expired": [r["id"] for r in rows]}
            except Exception:
                self.conn.rollback()
                raise

    # ------------------------------------------------------------- 查询
    def _session_dict(self, row) -> dict[str, Any]:
        d = dict(row)
        zrows = all_rows(
            self.conn,
            "SELECT * FROM session_zones WHERE session_id=? ORDER BY rowid",
            (row["id"],))
        d["zones"] = [{"zone_id": z["zone_id"], "source_id": z["source_id"],
                       "planned_path_id": z["planned_path_id"]} for z in zrows]
        sheet = one(
            self.conn, "SELECT 1 FROM session_sheets WHERE session_id=?", (row["id"],))
        d["has_sheet"] = sheet is not None
        return d

    def list_sessions(self, status: Optional[str] = None) -> dict:
        with self.lock:
            self.sweep_expired()
            sql = "SELECT * FROM sessions"
            params: tuple = ()
            if status:
                sql += " WHERE status=?"
                params = (status,)
            sql += " ORDER BY start_sec, id"
            return {"now_sec": self.now_sec(),
                    "sessions": [self._session_dict(r)
                                 for r in all_rows(self.conn, sql, params)]}

    def get_session(self, session_id: str) -> dict:
        with self.lock:
            row = one(self.conn, "SELECT * FROM sessions WHERE id=?", (session_id,))
            if not row:
                raise NotFound(f"场次 {session_id} 不存在")
            out = {"session": self._session_dict(row)}
            sheet = one(
                self.conn, "SELECT * FROM session_sheets WHERE session_id=?",
                (session_id,))
            if sheet:
                out["sheet"] = json.loads(sheet["lines_json"])
                out["published_at_sec"] = sheet["published_at_sec"]
            return out

    def _sheet_payload(self, session_id: str) -> dict:
        row = one(
            self.conn, "SELECT * FROM session_sheets WHERE session_id=?",
            (session_id,))
        if not row:
            raise NotFound(f"场次 {session_id} 的接线单不存在")
        return {"session_id": session_id, "published_at_sec": row["published_at_sec"],
                "total_delay_ms": row["total_delay_ms"],
                "lines": json.loads(row["lines_json"]), "frozen": True}

    def get_sheet(self, session_id: str) -> dict:
        with self.lock:
            s = one(self.conn, "SELECT 1 FROM sessions WHERE id=?", (session_id,))
            if not s:
                raise NotFound(f"场次 {session_id} 不存在")
            return self._sheet_payload(session_id)

    def current_plan(self) -> dict:
        """场务查询当前拟用通路（含已发布冻结与未发布拟排）。"""
        with self.lock:
            now_sec = self.now_sec()
            self.sweep_expired()
            solution = solve_schedule(self.conn, now_sec)
            sessions = {r["id"]: dict(r) for r in all_rows(
                self.conn, "SELECT * FROM sessions ORDER BY id")}
            return {"now_sec": now_sec, "feasible": solution["feasible"],
                    "total_delay_ms": solution["total_delay_ms"],
                    "blockers": solution["blockers"],
                    "assignments": solution["assignments"],
                    "maintenance": [dict(r) for r in all_rows(
                        self.conn,
                        "SELECT * FROM relay_maintenance WHERE status=? ORDER BY start_sec,id",
                        (MAINT_SCHEDULED,))],
                    "session_statuses": {sid: s["status"]
                                         for sid, s in sessions.items()}}

    # ------------------------------------------------------------- 中继检修
    def create_maintenance(self, body: dict) -> dict:
        with self.lock:
            try:
                return self._create_maintenance(body)
            except Exception:
                self.conn.rollback()
                raise

    def _create_maintenance(self, body: dict) -> dict:
        mid = body.get("id")
        relay_id = body.get("relay_id")
        if not isinstance(mid, str) or not mid:
            raise BadRequest("检修单号 id 不能为空")
        if not isinstance(relay_id, str) or not relay_id:
            raise BadRequest("relay_id 不能为空")
        if one(self.conn, "SELECT 1 FROM relays WHERE id=?", (relay_id,)) is None:
            raise BadRequest(f"中继 {relay_id} 未登记")
        start = self._as_int_sec(body.get("start_sec"), "start_sec")
        end = self._as_int_sec(body.get("end_sec"), "end_sec")
        if start >= end:
            raise BadRequest("检修时段必须满足 start_sec < end_sec（半开区间）")
        now_sec = self.now_sec()
        if start <= now_sec:
            raise BadRequest("检修时段必须完全在未来（start_sec 须晚于当前业务时间）")

        existing = one(self.conn,
                       "SELECT * FROM relay_maintenance WHERE id=?", (mid,))
        if existing:
            sig = {"relay_id": relay_id, "start_sec": start, "end_sec": end}
            old_sig = {"relay_id": existing["relay_id"],
                       "start_sec": existing["start_sec"],
                       "end_sec": existing["end_sec"]}
            if sig != old_sig:
                raise Conflict({"error": "maintenance_exists", "maintenance_id": mid,
                                "status": existing["status"],
                                "detail": "检修单号已存在且参数不同，拒绝复用编号"})
            return {"maintenance": dict(existing), "idempotent": True}

        ts = time.time()
        self.conn.execute(
            "INSERT INTO relay_maintenance(id,relay_id,start_sec,end_sec,status,"
            "note,created_at,updated_at) VALUES(?,?,?,?,?,?,?,?)",
            (mid, relay_id, start, end, MAINT_SCHEDULED,
             str(body.get("note", "")), ts, ts))
        solution = self._replan_and_store(now_sec)
        if not solution["feasible"]:
            raise Conflict({"error": "no_feasible_schedule", "maintenance_id": mid,
                            "detail": "受理检修后无法保证所有有效预约完整安排，"
                                      "已拒绝该检修申报，原有预约/检修/接线单均未改变",
                            "blockers": solution["blockers"]})
        self._event("maintenance.create", mid,
                    f"受理中继 {relay_id} 检修 [{start},{end})；全局方案重排，"
                    f"延时之和 {solution['total_delay_ms']}ms")
        self.conn.commit()
        return {"maintenance": dict(one(
            self.conn, "SELECT * FROM relay_maintenance WHERE id=?", (mid,))),
            "scheduled": True,
            "total_delay_ms": solution["total_delay_ms"]}

    def cancel_maintenance(self, maintenance_id: str) -> dict:
        with self.lock:
            try:
                m = one(self.conn,
                        "SELECT * FROM relay_maintenance WHERE id=?",
                        (maintenance_id,))
                if not m:
                    raise NotFound(f"检修单 {maintenance_id} 不存在")
                now_sec = self.now_sec()
                if m["status"] == MAINT_REVOKED:
                    return {"maintenance_id": maintenance_id,
                            "status": MAINT_REVOKED, "idempotent": True}
                if m["start_sec"] <= now_sec:
                    raise Conflict({"error": "maintenance_already_started",
                                    "maintenance_id": maintenance_id,
                                    "detail": "检修已经开始，不能撤销"})
                self.conn.execute(
                    "UPDATE relay_maintenance SET status=?,updated_at=? WHERE id=?",
                    (MAINT_REVOKED, time.time(), maintenance_id))
                solution = self._replan_and_store(now_sec)
                self._event("maintenance.revoke", maintenance_id,
                            f"撤销尚未开始的检修 {maintenance_id}（中继 {m['relay_id']}）；"
                            f"其余场次重新择优，延时之和 "
                            f"{solution['total_delay_ms'] if solution['feasible'] else 'N/A'}")
                self.conn.commit()
                return {"maintenance_id": maintenance_id,
                        "status": MAINT_REVOKED, "revoked": True}
            except Exception:
                self.conn.rollback()
                raise

    def list_maintenance(self, status: Optional[str] = None) -> dict:
        with self.lock:
            sql = "SELECT * FROM relay_maintenance"
            params: tuple = ()
            if status:
                sql += " WHERE status=?"
                params = (status,)
            sql += " ORDER BY start_sec, id"
            return {"now_sec": self.now_sec(),
                    "maintenance": [dict(r) for r in
                                    all_rows(self.conn, sql, params)]}

    # ------------------------------------------------------------- 主控交接
    def handover(self, body: dict) -> dict:
        with self.lock:
            try:
                return self._handover(body)
            except Exception:
                self.conn.rollback()
                raise

    def _handover(self, body: dict) -> dict:
        request_id = body.get("request_id") or body.get("idempotency_key") \
            or body.get("biz_id")
        if not isinstance(request_id, str) or not request_id:
            raise BadRequest("交接请求必须携带请求编号 request_id"
                             "（也接受 idempotency_key / biz_id）")
        session_id = body.get("session_id")
        if not isinstance(session_id, str) or not session_id:
            raise BadRequest("session_id 不能为空")

        # 1) 幂等台账优先：同号重送
        prior = one(self.conn, "SELECT * FROM handovers WHERE request_id=?",
                    (request_id,))
        signature = json.dumps(
            {"session_id": session_id}, sort_keys=True, ensure_ascii=False)
        if prior:
            if prior["signature_json"] != signature:
                raise Conflict({
                    "error": "idempotency_param_mismatch", "request_id": request_id,
                    "detail": "同一请求编号携带了不同参数（或用于别的场次），拒绝复用"})
            # 成功重送：无论场次是否已结束，都取回最初的绑定与命令编号
            return json.loads(prior["response_json"])

        s = one(self.conn, "SELECT * FROM sessions WHERE id=?", (session_id,))
        if not s:
            raise NotFound(f"场次 {session_id} 不存在")
        if s["status"] != SESSION_PUBLISHED:
            raise Conflict({"error": "session_not_published", "session_id": session_id,
                            "status": s["status"],
                            "detail": "只能持已发布的接线单发起交接"})
        already = one(
            self.conn, "SELECT request_id FROM handovers WHERE session_id=?",
            (session_id,))
        if already:
            raise Conflict({"error": "session_already_handed_over",
                            "session_id": session_id,
                            "existing_request_id": already["request_id"],
                            "detail": "该场次已经交接受理，不能用另一请求编号再办"})
        now_sec = self.now_sec()
        if not (s["start_sec"] <= now_sec < s["end_sec"]):
            raise Conflict({"error": "outside_session_window",
                            "session_id": session_id, "now_sec": now_sec,
                            "start_sec": s["start_sec"], "end_sec": s["end_sec"],
                            "detail": "只能在该场时段 [start,end) 内发起交接"})

        sheet = self._sheet_payload(session_id)
        lines = sheet["lines"]

        # 2) 按当前真实占用与设备确认状态，逐区用既有规划器判定，
        #    且必须落在接线单冻结通路上；不抢占任何已有接线
        blocked: list[dict[str, Any]] = []
        for line in lines:
            zid, src, frozen_path = (line["zone_id"], line["source_id"],
                                     line["path_id"])
            # 托管护栏随交接生效：冻结通路若落入托管范围，按 custody 阻碍挡下，
            # 发布过的场次仍须按原接线单办理（不换路），托管归还后可用同号重试
            ctx = PlanContext(self.conn, src, zid, participants=set(),
                              **self._custody_guard_ctx_kwargs())
            plan = plan_zone(ctx)
            # 判定对象是“冻结通路本身”当前是否可行，而不是规划器择优出的
            # 另一条通路：冻结单即使不是当前最低延时也必须照单执行
            frozen_cand = next((c for c in plan.get("candidates", [])
                                if c["path_id"] == frozen_path), None)
            if frozen_cand is not None and frozen_cand.get("feasible"):
                continue
            if frozen_cand is None:
                # 冻结通路已从拓扑中删除
                blocked.append({"zone_id": zid, "source_id": src,
                                "frozen_path_id": frozen_path,
                                "top_blocker": plan.get("top_blocker"),
                                "blockers": plan.get("blockers", []),
                                "detail": "接线单冻结通路已不存在"})
            else:
                blocked.append({
                    "zone_id": zid, "source_id": src,
                    "frozen_path_id": frozen_path,
                    "top_blocker": frozen_cand.get("top_blocker"),
                    "blockers": frozen_cand.get("blockers", []),
                    "candidates": plan.get("candidates", []),
                    "detail": "接线单冻结通路当前被现场占用/确认未知或不再达标，"
                              "不能抢占、也不允许擅自换路",
                    "alternative_path_id": plan.get("path_id")})
        if blocked:
            # 不留任何绑定/命令/交接记录；场务排除障碍后可用同一请求编号重试
            self._event("handover.blocked", request_id,
                        f"场次 {session_id} 交接受阻 {len(blocked)} 区，未下发任何命令")
            self.conn.commit()  # 仅提交审计事件；业务表无变更
            raise Conflict({"error": "handover_blocked", "request_id": request_id,
                            "session_id": session_id, "blocked": blocked,
                            "detail": "整场交接被现场占用/确认未知挡住，未产生绑定或命令，"
                                      "排除障碍后可用同一请求编号重试"})

        # 3) 整场绑定 + 命令在同一事务内一次可见（预约/发布阶段从未发过命令）
        created: list[dict[str, Any]] = []
        all_steps: list[dict[str, Any]] = []
        for line in lines:
            zid, src, frozen_path = (line["zone_id"], line["source_id"],
                                     line["path_id"])
            holder = self.audio._amp_holder(zid)
            if holder:
                # 规划器已判可行，理论不可达；防御性保证不抢占
                raise Conflict({"error": "handover_blocked", "request_id": request_id,
                                "blocked": [{"zone_id": zid, "top_blocker": "occupied",
                                             "binding_id": holder["id"]}]})
            made = self.audio._create_binding(
                zid, src, frozen_path, kind="session", interruption_id=None,
                preempt_binding_id=None, commit=False)
            created.append({"zone_id": zid, "source_id": src,
                            "path_id": frozen_path,
                            "binding_id": made["binding_id"],
                            "steps": made["steps"]})
            for st in made["steps"]:
                st["zone_id"] = zid
                all_steps.append(st)

        response = {
            "request_id": request_id, "session_id": session_id,
            "status": HANDOVER_ACCEPTED, "accepted_at_sec": now_sec,
            "accepted": True,
            "sheet": {"session_id": session_id,
                      "published_at_sec": sheet["published_at_sec"],
                      "total_delay_ms": sheet["total_delay_ms"],
                      "lines": lines},
            "bindings": created, "steps": all_steps,
            "note": "整场绑定与设备命令已一次可见；放音仍由设备回执流程决定，"
                    "场次结束后用 /bindings/{id}/release 收线",
        }
        self.conn.execute(
            "INSERT INTO handovers(request_id,session_id,signature_json,status,"
            "response_json,created_at_sec,created_at) VALUES(?,?,?,?,?,?,?)",
            (request_id, session_id, signature, HANDOVER_ACCEPTED,
             json.dumps(response, ensure_ascii=False), now_sec, time.time()))
        self._event("handover.accept", request_id,
                    f"场次 {session_id} 交接受理：{len(created)} 条 session 绑定、"
                    f"{len(all_steps)} 条设备命令同事务可见")
        self.conn.commit()
        return response

    def get_handover(self, request_id: str) -> dict:
        with self.lock:
            row = one(self.conn, "SELECT * FROM handovers WHERE request_id=?",
                      (request_id,))
            if not row:
                raise NotFound(f"交接请求 {request_id} 不存在或尚未受理"
                               "（失败请求不留痕）")
            return json.loads(row["response_json"])
