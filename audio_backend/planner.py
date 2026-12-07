# -*- coding: utf-8 -*-
"""通路规划器。

职责（纯读 + 内存计算，不写业务表）：
1. 在有方向的 path 表中，找 source 节点 -> zone 节点的候选通路；
2. 逐候选判定阻碍：占用(含串音/语种/功放) / 确认未知 / 延时；
3. 支持“资源预留”（同一次插播内已被自己挑走的中继/通路先记账）；
4. 支持 participant 集合（插播目标区的旧绑定允许被静音抢占）。

阻碍优先级（一条候选同时有多种问题时，取最严重者上报，并附带全部细节）：
    delay（延时）> confirm_unknown（确认未知）> occupied（占用，含串音）
"""
from __future__ import annotations

import sqlite3
from dataclasses import dataclass, field

from db import (
    BINDING_ACTIVE,
    BINDING_CONFIRM_UNKNOWN,
    BINDING_MUTING,
    BINDING_PENDING,
    all_rows,
    one,
)

# 占用资源的绑定状态：这些状态下资源“不空”，超时也不释放
OCCUPYING_STATUSES = (
    BINDING_ACTIVE,
    BINDING_PENDING,
    BINDING_MUTING,
    BINDING_CONFIRM_UNKNOWN,
)

BLOCKER_OCCUPIED = "occupied"
BLOCKER_CONFIRM_UNKNOWN = "confirm_unknown"
BLOCKER_DELAY = "delay"
# 托管占用：资源已授权给某分控托管，主控侧任何接线/插播/交接都不得使用
BLOCKER_CUSTODY = "custody"
_BLOCKER_RANK = {BLOCKER_DELAY: 3, BLOCKER_CONFIRM_UNKNOWN: 2,
                 BLOCKER_CUSTODY: 2, BLOCKER_OCCUPIED: 1}


@dataclass
class PlanContext:
    conn: sqlite3.Connection
    source_id: str
    zone_id: str
    participants: set[str]                      # 本次插播目标区，允许抢占其旧绑定
    reserved_relays: set[str] = field(default_factory=set)
    reserved_paths: set[str] = field(default_factory=set)
    reservations_owner_binding: str | None = None  # 预留归属（同一插播内共享合法）
    current_interruption_id: str | None = None     # 本次请求所属插播（普通接线为 None）
    releasing_binding_ids: set[str] = field(default_factory=set)
    # 复位流程中已下发 release/静音、确认前仍占位但确定先于 restore 让位的绑定
    # 离线分控托管护栏（主控侧）：命中任一集合的资源视为已授权分控，按不空处理
    custody_zone_ids: set[str] = field(default_factory=set)
    custody_relays: set[str] = field(default_factory=set)
    custody_paths: set[str] = field(default_factory=set)
    custody_xtalk_groups: set[str] = field(default_factory=set)
    custody_id: str | None = None                  # 占用这些资源的托管单（错误明细用）


@dataclass
class Candidate:
    path_id: str
    relays: list[str]
    delay_ms: int
    blockers: list[dict]

    @property
    def feasible(self) -> bool:
        return not self.blockers

    def top_blocker(self) -> str | None:
        if not self.blockers:
            return None
        return max(self.blockers, key=lambda b: _BLOCKER_RANK[b["type"]])["type"]


def _path_relays(relays_csv: str) -> list[str]:
    return [r.strip() for r in relays_csv.split(",") if r.strip()]


def _xtalk_guards_for(conn: sqlite3.Connection, relays: list[str], path_id: str,
                      zone_id: str) -> list[tuple[str, str, str]]:
    """返回与本候选相关的串音组 (group_id, member_type, member_id) 三元组。"""
    out: list[tuple[str, str, str]] = []
    if not relays:
        return out
    qmarks = ",".join("?" * len(relays))
    rows = all_rows(
        conn,
        f"SELECT group_id, member_type, member_id FROM xtalk_members "
        f"WHERE (member_type='relay' AND member_id IN ({qmarks})) "
        f"OR (member_type='path' AND member_id=?) "
        f"OR (member_type='zone' AND member_id=?)",
        (*relays, path_id, zone_id),
    )
    for r in rows:
        out.append((r["group_id"], r["member_type"], r["member_id"]))
    return out


def _group_has_other_source(conn: sqlite3.Connection, group_id: str,
                            source_id: str, allowed_binding_ids: set[str]) -> dict | None:
    """串音组内是否存在“别的源”的占用绑定。同组同源（共享中继扇出）合法。"""
    rows = all_rows(
        conn,
        "SELECT b.id, b.source_id, b.zone_id, b.status, xm.member_type, xm.member_id "
        "FROM xtalk_members xm JOIN bindings b ON 1=1 "
        "WHERE xm.group_id=? AND b.status IN (?,?,?,?)",
        (group_id, *OCCUPYING_STATUSES),
    )
    # 上面的 JOIN 只是取笛卡尔候选，下面按成员类型精确匹配
    for r in rows:
        if r["id"] in allowed_binding_ids:
            continue
        if r["source_id"] == source_id:
            continue  # 同源共享，不构成串音
        hit = False
        if r["member_type"] == "relay":
            hit = r["member_id"] in _binding_relays(conn, r["id"])
        elif r["member_type"] == "path":
            hit = r["member_id"] == (one(conn, "SELECT path_id FROM bindings WHERE id=?",
                                         (r["id"],))["path_id"] or None)
        elif r["member_type"] == "zone":
            hit = r["member_id"] == r["zone_id"]
        if hit:
            return {"binding_id": r["id"], "source_id": r["source_id"],
                    "zone_id": r["zone_id"], "status": r["status"]}
    return None


def _binding_relays(conn: sqlite3.Connection, binding_id: str) -> list[str]:
    row = one(conn, "SELECT path_id FROM bindings WHERE id=?", (binding_id,))
    if not row or not row["path_id"]:
        return []
    p = one(conn, "SELECT relays_csv FROM paths WHERE id=?", (row["path_id"],))
    return _path_relays(p["relays_csv"]) if p else []


def _occupying_binding_on_resource(conn: sqlite3.Connection, res_type: str,
                                   res_id: str) -> sqlite3.Row | None:
    if res_type == "relay":
        rows = all_rows(
            conn,
            "SELECT b.* FROM bindings b JOIN paths p ON b.path_id=p.id "
            "WHERE b.status IN (?,?,?,?) AND (','||p.relays_csv||',') LIKE ?",
            (*OCCUPYING_STATUSES, f"%,{res_id},%"),
        )
        for r in rows:
            if res_id in _path_relays(one(conn, "SELECT relays_csv FROM paths WHERE id=?",
                                          (r["path_id"],))["relays_csv"]):
                return r
        return None
    if res_type == "path":
        return one(
            conn,
            "SELECT * FROM bindings WHERE status IN (?,?,?,?) AND path_id=?",
            (*OCCUPYING_STATUSES, res_id),
        )
    # amp：每个展区一个功放节点，用 zone 维度判定；取最新的占用绑定，
    # 与 service._amp_holder 保持一致（被抢占的旧绑定可能仍处于 MUTING）
    return one(
        conn,
        "SELECT * FROM bindings WHERE status IN (?,?,?,?) AND zone_id=? "
        "ORDER BY created_at DESC LIMIT 1",
        (*OCCUPYING_STATUSES, res_id),
    )


def evaluate_candidate(ctx: PlanContext, path_row: sqlite3.Row) -> Candidate:
    conn = ctx.conn
    path_id = path_row["id"]
    relays = _path_relays(path_row["relays_csv"])
    cand = Candidate(path_id=path_id, relays=relays,
                     delay_ms=path_row["delay_ms"], blockers=[])

    def add_blocker(btype: str, **detail) -> None:
        cand.blockers.append({"type": btype, "path_id": path_id, **detail})

    # 1) 延时上限（最硬的物理约束，优先级最高）
    zone = one(conn, "SELECT * FROM zones WHERE id=?", (ctx.zone_id,))
    if zone and path_row["delay_ms"] > zone["delay_limit_ms"]:
        add_blocker(BLOCKER_DELAY, delay_ms=path_row["delay_ms"],
                    limit_ms=zone["delay_limit_ms"])

    # 1.5) 离线分控托管护栏：授权后资源即留给分控，即使授权未送达/分控离线也不空出。
    #      主控普通接线、插播、场次交接命中托管资源一律按占用阻断（可行替代通路仍可办）
    if ctx.custody_id and (
            ctx.zone_id in ctx.custody_zone_ids
            or path_id in ctx.custody_paths
            or any(r in ctx.custody_relays for r in relays)
            or any(g[0] in ctx.custody_xtalk_groups
                   for g in _xtalk_guards_for(conn, relays, path_id, ctx.zone_id))):
        touched = []
        if ctx.zone_id in ctx.custody_zone_ids:
            touched.append({"resource": "amp", "zone_id": ctx.zone_id})
        if path_id in ctx.custody_paths:
            touched.append({"resource": "path", "path_id": path_id})
        for r in relays:
            if r in ctx.custody_relays:
                touched.append({"resource": "relay", "relay_id": r})
        for g in _xtalk_guards_for(conn, relays, path_id, ctx.zone_id):
            if g[0] in ctx.custody_xtalk_groups:
                touched.append({"resource": "xtalk", "group_id": g[0],
                                "member": f"{g[1]}:{g[2]}"})
        add_blocker(BLOCKER_CUSTODY, custody_id=ctx.custody_id, touched=touched,
                    detail=f"资源已授权分控托管 {ctx.custody_id}，托管期内主控不得使用；"
                           f"如有不经过托管范围的替代通路仍可办理")

    # 2) 多语音源准入
    allowed = one(
        conn,
        "SELECT 1 FROM zone_sources WHERE zone_id=? AND source_id=?",
        (ctx.zone_id, ctx.source_id),
    )
    if not allowed:
        src = one(conn, "SELECT * FROM sources WHERE id=?", (ctx.source_id,))
        add_blocker(BLOCKER_OCCUPIED, resource="language",
                    detail=f"展区 {ctx.zone_id} 不接受源 {ctx.source_id}"
                           f"（语种 {src['language'] if src else '?'}）")

    # 3) 区功放是否被占。按“当前占用绑定”的真实状态判定，终态绑定不会出现在这里
    amp = _occupying_binding_on_resource(conn, "amp", ctx.zone_id)
    if amp and amp["id"] != ctx.reservations_owner_binding \
            and amp["id"] not in ctx.releasing_binding_ids:
        other_interruption = (
            amp["interruption_id"] is not None
            and amp["interruption_id"] != ctx.current_interruption_id)
        if other_interruption:
            # 另一进行中的插播已实际占用该区功放：区间锁。按其当前状态给精确分类
            if amp["status"] == BINDING_CONFIRM_UNKNOWN:
                add_blocker(BLOCKER_CONFIRM_UNKNOWN, resource="amp",
                            zone_id=ctx.zone_id, binding_id=amp["id"],
                            status=amp["status"],
                            covering_interruption=amp["interruption_id"],
                            detail=f"展区功放被插播 {amp['interruption_id']} 的绑定 "
                                   f"{amp['id']} 占用且确认未知，按不空处理")
            else:
                add_blocker(BLOCKER_OCCUPIED, resource="amp", zone_id=ctx.zone_id,
                            binding_id=amp["id"], status=amp["status"],
                            covering_interruption=amp["interruption_id"],
                            detail=f"展区功放已被进行中的插播 "
                                   f"{amp['interruption_id']} 切换覆盖（区间锁）")
        elif ctx.zone_id not in ctx.participants:
            # 普通讲解占用且本次不抢占该 participant
            if amp["status"] == BINDING_CONFIRM_UNKNOWN:
                add_blocker(BLOCKER_CONFIRM_UNKNOWN, resource="amp",
                            zone_id=ctx.zone_id, binding_id=amp["id"],
                            status=amp["status"],
                            detail="展区功放占用方确认未知，按不空处理")
            else:
                add_blocker(BLOCKER_OCCUPIED, resource="amp", zone_id=ctx.zone_id,
                            binding_id=amp["id"], status=amp["status"],
                            detail=f"展区功放被绑定 {amp['id']}"
                                   f"（源 {amp['source_id']}）占用")
        # 参与者且非他插播：允许抢占，后续步骤里生成 mute 命令

    # 4) 沿途中继占用 / 确认未知
    for relay_id in relays:
        # 同一次插播内的预留：同源共享合法，异源冲突
        if relay_id in ctx.reserved_relays:
            owner = one(
                conn,
                "SELECT b.* FROM bindings b WHERE b.id=?",
                (ctx.reservations_owner_binding,),
            ) if ctx.reservations_owner_binding else None
            if owner and owner["source_id"] != ctx.source_id:
                add_blocker(BLOCKER_OCCUPIED, resource="relay", relay_id=relay_id,
                            detail="已被本次插播的另一源预留")
            continue
        holder = _occupying_binding_on_resource(conn, "relay", relay_id)
        if holder is None or holder["id"] in ctx.releasing_binding_ids:
            continue
        # 确认未知最优先：即使同源也不能假设设备实际选源，按不空且未知处理
        if holder["status"] == BINDING_CONFIRM_UNKNOWN:
            add_blocker(BLOCKER_CONFIRM_UNKNOWN, resource="relay", relay_id=relay_id,
                        binding_id=holder["id"], status=holder["status"],
                        detail=f"中继 {relay_id} 上的绑定 {holder['id']} 主控超时、"
                               f"确认未知（即便同源也不能共享），按不空处理")
            continue
        if holder["source_id"] == ctx.source_id:
            continue  # 已确认的同源共享中继，合法扇出
        add_blocker(BLOCKER_OCCUPIED, resource="relay", relay_id=relay_id,
                    binding_id=holder["id"], status=holder["status"],
                    detail=f"中继 {relay_id} 被绑定 {holder['id']}"
                           f"（源 {holder['source_id']}，状态 {holder['status']}）占用")

    # 5) 通路自身占用 / 确认未知
    if path_id in ctx.reserved_paths:
        add_blocker(BLOCKER_OCCUPIED, resource="path", path_id=path_id,
                    detail="已被本次插播预留")
    else:
        ph = _occupying_binding_on_resource(conn, "path", path_id)
        if ph and ph["id"] not in ctx.releasing_binding_ids:
            if ph["status"] == BINDING_CONFIRM_UNKNOWN:
                add_blocker(BLOCKER_CONFIRM_UNKNOWN, resource="path", path_id=path_id,
                            binding_id=ph["id"], status=ph["status"],
                            detail="通路占用方确认未知，按不空处理")
            elif ph["source_id"] != ctx.source_id:
                add_blocker(BLOCKER_OCCUPIED, resource="path", path_id=path_id,
                            binding_id=ph["id"], status=ph["status"])

    # 6) 串音互斥组（不同源同组即冲突；同组同源允许）
    allowed_bids = set(ctx.releasing_binding_ids)  # 复位中已下发拆线、确定让位的绑定
    if ctx.reservations_owner_binding:
        allowed_bids.add(ctx.reservations_owner_binding)
    for group_id, mtype, mid in _xtalk_guards_for(conn, relays, path_id, ctx.zone_id):
        clash = _group_has_other_source(conn, group_id, ctx.source_id, allowed_bids)
        if clash:
            add_blocker(BLOCKER_OCCUPIED, resource="xtalk", group_id=group_id,
                        member=f"{mtype}:{mid}", **clash,
                        detail=f"串音互斥组 {group_id} 内已有别的源 "
                               f"{clash['source_id']}（绑定 {clash['binding_id']}）")
    return cand


def plan_zone(ctx: PlanContext) -> dict:
    """给一个 (源, 区) 出规划：可行候选或带分类的阻碍说明。"""
    conn = ctx.conn
    src = one(conn, "SELECT id FROM sources WHERE id=?", (ctx.source_id,))
    zone = one(conn, "SELECT id FROM zones WHERE id=?", (ctx.zone_id,))
    if src is None:
        return {"zone_id": ctx.zone_id, "feasible": False,
                "top_blocker": BLOCKER_OCCUPIED,
                "blockers": [{"type": BLOCKER_OCCUPIED, "detail": "源不存在"}],
                "candidates": []}
    if zone is None:
        return {"zone_id": ctx.zone_id, "feasible": False,
                "top_blocker": BLOCKER_OCCUPIED,
                "blockers": [{"type": BLOCKER_OCCUPIED, "detail": "展区不存在"}],
                "candidates": []}

    paths = all_rows(
        conn,
        "SELECT * FROM paths WHERE src_node=? AND dst_node=? ORDER BY delay_ms ASC",
        (ctx.source_id, f"zone:{ctx.zone_id}"),
    )
    if not paths:
        return {"zone_id": ctx.zone_id, "feasible": False,
                "top_blocker": BLOCKER_OCCUPIED,
                "blockers": [{"type": BLOCKER_OCCUPIED, "resource": "topology",
                              "detail": f"不存在 {ctx.source_id} -> zone:{ctx.zone_id} "
                                        f"的有向通路"}],
                "candidates": []}

    candidates = [evaluate_candidate(ctx, p) for p in paths]
    feasible = [c for c in candidates if c.feasible]
    if feasible:
        best = min(feasible, key=lambda c: c.delay_ms)
        return {"zone_id": ctx.zone_id, "feasible": True,
                "path_id": best.path_id, "relays": best.relays,
                "delay_ms": best.delay_ms,
                "candidates": [_cand_dict(c) for c in candidates]}
    # 汇总所有候选的阻碍，取最高优先级作为该目标的分类
    all_blockers = [b for c in candidates for b in c.blockers]
    top = max(all_blockers, key=lambda b: _BLOCKER_RANK[b["type"]])["type"]
    return {"zone_id": ctx.zone_id, "feasible": False, "top_blocker": top,
            "blockers": all_blockers,
            "candidates": [_cand_dict(c) for c in candidates]}


def _cand_dict(c: Candidate) -> dict:
    return {"path_id": c.path_id, "relays": c.relays, "delay_ms": c.delay_ms,
            "feasible": c.feasible,
            "top_blocker": c.top_blocker(), "blockers": c.blockers}
