# -*- coding: utf-8 -*-
"""离线分控托管域（主控授权 / 分控导入与托管操作 / 封存交还 / 主控接收）。

开放日部分展区容易断网。网络可用时，主控把一组已登记接线通路**授权**给某个
分控，并立即把这些资源（展区功放、中继、通路及关联串音互斥组）留给该分控——
即使授权文件还没送到、分控一直离线，主控普通接线、插播及复位、场次现场交接
都只能使用托管范围之外的资源（有可行替代通路仍可办理），主控只能变更不影响
托管范围的拓扑与准入；场次预约与结算仍在主控办理。

断网后，分控用自己的服务与 SQLite 库，沿用既有的音源准入、延时、占用、串音
与设备确认规则，对本单通路办理普通接线、拆线与模拟设备回执。每份托管有独立
身份；一处分控同一时刻只接一份。

网络恢复后，分控封存**交还记录**（所有设备命令已有确定结果，现场只留下确认
在放音的绑定或确认空闲的资源；静音失败不能当成已静音），场务通过两端 HTTP
接口转交文件。主控验证完整且匹配当前托管后，在**同一事务、零条设备命令**内
接管现场状态与全部命令结果，保留分控期间全部绑定（含已拆线）与命令；正在
放音的绑定此后按现有占用处理，原绑定编号可直接收线。

服务之间无需在线互访：所有跨服务传递都是自洽的 JSON 文件（授权文档 / 交还
记录），带 canonical SHA-256 摘要，重复办理取原结果，同身份内容冲突即拒绝。
"""
from __future__ import annotations

import hashlib
import json
import time
from typing import Any, Optional

from db import (
    BINDING_ACTIVE,
    BINDING_CONFIRM_UNKNOWN,
    BINDING_FAILED,
    BINDING_MUTING,
    BINDING_PENDING,
    BINDING_RELEASED,
    CMD_CONFIRMED,
    CMD_NACKED,
    CMD_PENDING,
    CMD_TIMED_OUT,
    add_event,
    all_rows,
    one,
)
from planner import OCCUPYING_STATUSES
from service import BadRequest, Conflict, NotFound

# ---------------------------------------------------------------------------
# 表结构（主控库与分控库同构，用 side 区分角色；reset 时一并清空）
# ---------------------------------------------------------------------------

CUSTODY_SCHEMA = """
CREATE TABLE IF NOT EXISTS custodies (
    id TEXT PRIMARY KEY,                     -- 托管办理编号
    sub_id TEXT NOT NULL,                    -- 分控编号
    side TEXT NOT NULL,                      -- master / sub
    status TEXT NOT NULL,                    -- AUTHORIZED/IMPORTED/SEALED/RETURNED
    path_ids_json TEXT NOT NULL,             -- 办理时登记的通路编号（原样留存）
    scope_json TEXT NOT NULL,                -- 展开后的资源范围
    auth_doc_json TEXT,                      -- 授权文档（自洽 JSON）
    auth_hash TEXT,                          -- 授权文档 canonical 摘要
    handback_json TEXT,                      -- 分控封存的交还记录
    handback_hash TEXT,                      -- 交还记录 canonical 摘要
    response_json TEXT,                      -- 首次办理响应（重放取回）
    imported_at REAL,                        -- 分控导入墙钟时间（截取托管期事件用）
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS custody_resources (
    custody_id TEXT NOT NULL,
    resource_type TEXT NOT NULL,             -- zone / relay / path / xtalk_group
    resource_id TEXT NOT NULL,
    PRIMARY KEY(custody_id, resource_type, resource_id)
);
CREATE INDEX IF NOT EXISTS idx_cres_resource
    ON custody_resources(resource_type, resource_id);

-- 每单四类操作各自的幂等台账：authorize / import / seal / handback
CREATE TABLE IF NOT EXISTS custody_idem (
    custody_id TEXT NOT NULL,
    op TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    response_json TEXT NOT NULL,
    created_at REAL NOT NULL,
    PRIMARY KEY(custody_id, op)
);
"""

# 托管单状态
ST_AUTHORIZED = "AUTHORIZED"    # 主控已授权（资源已预留，可能尚未送达分控）
ST_IMPORTED = "IMPORTED"        # 分控已导入，托管生效中
ST_SEALED = "SEALED"            # 分控已封存交还记录，停止一切设备动作
ST_RETURNED = "RETURNED"        # 主控已接收交还，接管完成

# 已有确定结果的命令状态（CONFIRMED/NACKED）；PENDING/TIMED_OUT 均为未决
COMMAND_DECIDED = (CMD_CONFIRMED, CMD_NACKED)


def init_custody_db(conn) -> None:
    conn.executescript(CUSTODY_SCHEMA)
    conn.commit()


def _canonical(obj: Any) -> str:
    return json.dumps(obj, ensure_ascii=False, sort_keys=True,
                      separators=(",", ":"), default=str)


def doc_hash(obj: Any) -> str:
    return hashlib.sha256(_canonical(obj).encode("utf-8")).hexdigest()


def _path_relays(relays_csv: Optional[str]) -> list[str]:
    return [r.strip() for r in (relays_csv or "").split(",") if r.strip()]


def _dumps(obj: Any) -> str:
    return json.dumps(obj, ensure_ascii=False, default=str)


# ---------------------------------------------------------------------------
# 范围展开与现场判定（纯读 + 内存计算）
# ---------------------------------------------------------------------------

def compute_scope(conn, path_ids: list[str]) -> dict[str, list[str]]:
    """把一组登记通路展开为托管资源范围。

    范围 = 这些通路本身 + 通路终点展区（功放）+ 沿途所有中继 + 与通路、展区
    或中继关联的全部串音互斥组（整组纳入，含组内其他成员）。
    """
    zones: set[str] = set()
    relays: set[str] = set()
    paths: set[str] = set()
    for pid in path_ids:
        row = one(conn, "SELECT * FROM paths WHERE id=?", (pid,))
        if row is None:
            raise BadRequest(f"通路 {pid} 未登记，不能办理托管")
        paths.add(pid)
        relays.update(_path_relays(row["relays_csv"]))
        if row["dst_node"].startswith("zone:"):
            zones.add(row["dst_node"].split(":", 1)[1])
        else:
            raise BadRequest(f"通路 {pid} 终点不是 zone:<展区>，不能办理托管")
    xtalk_groups: set[str] = set()
    for r in all_rows(conn, "SELECT DISTINCT group_id FROM xtalk_members "
                            "WHERE (member_type='path' AND member_id IN "
                            f"({','.join('?' * len(paths))})) "
                            "OR (member_type='relay' AND member_id IN "
                            f"({','.join('?' * len(relays))})) "
                            "OR (member_type='zone' AND member_id IN "
                            f"({','.join('?' * len(zones))}))",
                      (*sorted(paths), *sorted(relays), *sorted(zones))):
        xtalk_groups.add(r["group_id"])
    return {"zones": sorted(zones), "relays": sorted(relays),
            "paths": sorted(paths), "xtalk_groups": sorted(xtalk_groups)}


def scope_overlaps(scope_a: dict, scope_b: dict) -> list[str]:
    """两个托管范围的重叠资源明细（空列表 = 互不重叠）。"""
    hits: list[str] = []
    for rtype, key in (("zone", "zones"), ("relay", "relays"),
                       ("path", "paths"), ("xtalk_group", "xtalk_groups")):
        shared = sorted(set(scope_a[key]) & set(scope_b[key]))
        hits.extend(f"{rtype}:{x}" for x in shared)
    return hits


def scope_occupying_bindings(conn, scope: dict) -> list[dict]:
    """范围内当前“不空”的绑定（ACTIVE/PENDING/MUTING/CONFIRM_UNKNOWN 都算）。"""
    found: dict[str, dict] = {}
    rows = all_rows(
        conn,
        "SELECT * FROM bindings WHERE status IN (?,?,?,?) ORDER BY created_at",
        (*OCCUPYING_STATUSES,))
    for b in rows:
        hit = b["zone_id"] in scope["zones"] or b["path_id"] in scope["paths"]
        if not hit and b["path_id"]:
            p = one(conn, "SELECT relays_csv FROM paths WHERE id=?",
                    (b["path_id"],))
            if p and set(_path_relays(p["relays_csv"])) & set(scope["relays"]):
                hit = True
        if hit:
            found[b["id"]] = dict(b)
    return list(found.values())


def scope_unresolved_commands(conn, scope: dict) -> list[dict]:
    """范围内尚无确定结果的设备命令（PENDING/TIMED_OUT 都算未决）。"""
    zone_set, relay_set, path_set = (set(scope["zones"]),
                                     set(scope["relays"]), set(scope["paths"]))
    out: list[dict] = []
    for c in all_rows(
            conn,
            "SELECT * FROM commands WHERE status IN (?,?) ORDER BY created_at",
            (CMD_PENDING, CMD_TIMED_OUT)):
        hit = (c["target_type"] == "amp" and c["target_id"] in zone_set) \
            or (c["target_type"] == "relay" and c["target_id"] in relay_set) \
            or (c["target_type"] == "path" and c["target_id"] in path_set)
        if hit:
            out.append(dict(c))
    return out


# ---------------------------------------------------------------------------
# 主控：CustodyMasterService
# ---------------------------------------------------------------------------

class CustodyMasterService:
    def __init__(self, conn, audio, lock) -> None:
        self.conn = conn
        self.audio = audio
        self.lock = lock
        # 注入托管护栏：规划器/排程据此把已授权资源按不空处理
        audio.custody_guard_provider = self.active_guard

    # ------------------------------------------------------------- 护栏
    def active_guard(self) -> Optional[dict]:
        """汇总所有 AUTHORIZED（未归还）托管的资源范围；无托管时返回 None。"""
        rows = all_rows(
            self.conn,
            "SELECT custody_id, resource_type, resource_id FROM custody_resources "
            "WHERE custody_id IN (SELECT id FROM custodies "
            "WHERE side='master' AND status=?)",
            (ST_AUTHORIZED,))
        if not rows:
            return None
        zones, relays, paths, groups, cids = set(), set(), set(), set(), set()
        for r in rows:
            cids.add(r["custody_id"])
            if r["resource_type"] == "zone":
                zones.add(r["resource_id"])
            elif r["resource_type"] == "relay":
                relays.add(r["resource_id"])
            elif r["resource_type"] == "path":
                paths.add(r["resource_id"])
            else:
                groups.add(r["resource_id"])
        return {"custody_id": ",".join(sorted(cids)),
                "zones": sorted(zones), "relays": sorted(relays),
                "paths": sorted(paths), "xtalk_groups": sorted(groups)}

    # ------------------------------------------------------------- 授权办理
    def authorize(self, body: dict) -> dict:
        with self.lock:
            try:
                return self._authorize(body)
            except Exception:
                self.conn.rollback()
                raise

    def _authorize(self, body: dict) -> dict:
        cid = body.get("custody_id") or body.get("id") or body.get("biz_id") \
            or body.get("idempotency_key")
        if not isinstance(cid, str) or not cid:
            raise BadRequest("授权办理必须携带 custody_id（也接受 id / biz_id）")
        sub_id = body.get("sub_id") or body.get("sub_controller_id")
        if not isinstance(sub_id, str) or not sub_id:
            raise BadRequest("必须携带分控编号 sub_id")
        paths = body.get("paths") or body.get("path_ids")
        if not isinstance(paths, list) or not paths \
                or not all(isinstance(p, str) and p for p in paths):
            raise BadRequest("paths 必须是非空的已登记通路编号数组")
        path_ids = sorted(set(paths))
        signature = _canonical({"op": "authorize", "sub_id": sub_id,
                                "paths": path_ids})

        prior = one(self.conn,
                    "SELECT * FROM custody_idem WHERE custody_id=? AND op='authorize'",
                    (cid,))
        if prior:
            if prior["request_hash"] != doc_hash({"sig": signature}):
                raise Conflict({"error": "custody_param_mismatch",
                                "custody_id": cid,
                                "detail": "同一托管编号的授权参数与首次办理不一致"})
            return json.loads(prior["response_json"])
        existing = one(self.conn, "SELECT * FROM custodies WHERE id=?", (cid,))
        if existing:
            # 无幂等行却有托管单：同身份内容冲突，拒绝
            raise Conflict({"error": "custody_content_conflict",
                            "custody_id": cid,
                            "detail": "托管编号已被占用且无法匹配本次授权"})

        scope = compute_scope(self.conn, path_ids)

        # 前提 1：范围内设备已空闲（任何占用状态的绑定都不行）
        busy = scope_occupying_bindings(self.conn, scope)
        if busy:
            raise Conflict({"error": "custody_resources_busy",
                            "custody_id": cid, "scope": scope,
                            "bindings": [{"binding_id": b["id"], "zone_id": b["zone_id"],
                                          "status": b["status"],
                                          "source_id": b["source_id"]} for b in busy],
                            "detail": "托管范围内仍有未释放的接线（含确认未知/静音中），"
                                      "设备空闲后才能授权"})
        # 前提 2：没有未决设备命令（PENDING/TIMED_OUT 均算未决）
        unresolved = scope_unresolved_commands(self.conn, scope)
        if unresolved:
            raise Conflict({"error": "custody_commands_pending",
                            "custody_id": cid, "scope": scope,
                            "commands": [{"command_id": c["id"], "status": c["status"],
                                          "target": f"{c['target_type']}:{c['target_id']}"}
                                         for c in unresolved],
                            "detail": "托管范围内存在未决设备命令，等其有确定结果后"
                                      "才能授权（超时不等于确认）"})
        # 前提 3：与其他未归还托管互不重叠
        for row in all_rows(
                self.conn,
                "SELECT * FROM custodies WHERE side='master' AND status=?",
                (ST_AUTHORIZED,)):
            other_scope = json.loads(row["scope_json"])
            hits = scope_overlaps(scope, other_scope)
            if hits:
                raise Conflict({"error": "custody_overlap",
                                "custody_id": cid,
                                "other_custody_id": row["id"],
                                "overlap": hits,
                                "detail": "与尚未归还的托管范围重叠，拒绝授权"})
        # 前提 4：同一分控同一时刻只接一份
        busy_sub = one(
            self.conn,
            "SELECT id FROM custodies WHERE side='master' AND sub_id=? AND status=?",
            (sub_id, ST_AUTHORIZED))
        if busy_sub:
            raise Conflict({"error": "sub_controller_busy", "sub_id": sub_id,
                            "custody_id": busy_sub["id"],
                            "detail": "该分控当前已有一份未归还托管，同一时刻只能接一份"})

        auth_doc = self._build_authorization_doc(cid, sub_id, path_ids, scope)
        ahash = doc_hash(auth_doc)
        now = time.time()
        self.conn.execute(
            "INSERT INTO custodies(id,sub_id,side,status,path_ids_json,scope_json,"
            "auth_doc_json,auth_hash,handback_json,handback_hash,response_json,"
            "imported_at,created_at,updated_at) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (cid, sub_id, "master", ST_AUTHORIZED, _dumps(path_ids), _dumps(scope),
             _dumps(auth_doc), ahash, None, None, None, None, now, now))
        self._insert_resources(cid, scope)
        response = {"custody_id": cid, "sub_id": sub_id, "status": ST_AUTHORIZED,
                    "scope": scope, "auth_hash": ahash,
                    "authorization": auth_doc,
                    "note": "授权即预留资源：即使授权未送达或分控离线，主控也不再"
                            "使用该范围，直至接收交还"}
        self.conn.execute(
            "INSERT INTO custody_idem(custody_id,op,request_hash,response_json,"
            "created_at) VALUES(?,?,?,?,?)",
            (cid, "authorize", doc_hash({"sig": signature}),
             _dumps(response), now))
        add_event(self.conn, "custody.authorize",
                  f"主控授权托管 {cid} → 分控 {sub_id}：通路 {path_ids}，"
                  f"范围 {scope}；资源即刻预留", cid)
        self.conn.commit()
        return response

    def _build_authorization_doc(self, cid: str, sub_id: str,
                                 path_ids: list[str], scope: dict) -> dict:
        """构造自洽授权文档：分控离线期间规划所需的拓扑/准入/讲解归属全在内。"""
        def table(name: str, where: str = "", params: tuple = ()) -> list[dict]:
            return [dict(r) for r in all_rows(
                self.conn, f"SELECT * FROM {name} {where}", params)]

        zq = ",".join("?" * len(scope["zones"])) or "''"
        rq = ",".join("?" * len(scope["relays"])) or "''"
        pq = ",".join("?" * len(scope["paths"])) or "''"
        gq = ",".join("?" * len(scope["xtalk_groups"])) or "''"
        # 只携带托管展区当前在岗讲解员（范围外讲解员的归属展区不在授权拓扑里，
        # 带过去会违反外键）；音源取这些讲解员与托管通路实际用到的并集
        in_scope_guides = [dict(r) for r in all_rows(
            self.conn,
            f"SELECT * FROM guides WHERE current_zone IN ({zq}) "
            "ORDER BY id", tuple(scope["zones"]))]
        in_scope_zone_sources = table(
            "zone_sources", f"WHERE zone_id IN ({zq})", tuple(scope["zones"]))
        # 音源取托管通路源、在岗讲解员源、托管展区准入源三者并集，
        # 保证分控侧 guides / zone_sources 的外键全部有对应 sources 行
        needed_sources = set(p["src_node"] for p in
                             table("paths", f"WHERE id IN ({pq})",
                                   tuple(scope["paths"])))
        needed_sources.update(g["source_id"] for g in in_scope_guides)
        needed_sources.update(zs["source_id"] for zs in in_scope_zone_sources)
        if needed_sources:
            sq = ",".join("?" * len(needed_sources))
            in_scope_sources = table(
                "sources", f"WHERE id IN ({sq})", tuple(sorted(needed_sources)))
        else:
            in_scope_sources = []
        topology = {
            "zones": table("zones", f"WHERE id IN ({zq})", tuple(scope["zones"])),
            "relays": table("relays", f"WHERE id IN ({rq})",
                            tuple(scope["relays"])),
            "paths": table("paths", f"WHERE id IN ({pq})", tuple(scope["paths"])),
            "xtalk_groups": table("xtalk_groups", f"WHERE id IN ({gq})",
                                  tuple(scope["xtalk_groups"])),
            # 整组纳入：组内范围外成员也原样携带，保证分控侧串音判定与主控一致
            "xtalk_members": table(
                "xtalk_members", f"WHERE group_id IN ({gq})",
                tuple(scope["xtalk_groups"])),
            # 只带托管相关音源/讲解员，准入只带托管展区的
            "sources": in_scope_sources,
            "guides": in_scope_guides,
            "zone_sources": in_scope_zone_sources,
        }
        return {"type": "custody_authorization", "custody_id": cid,
                "sub_id": sub_id, "issued_at": time.time(),
                "paths": path_ids, "scope": scope, "topology": topology}

    # ------------------------------------------------------------- 接收交还
    def receive_handback(self, body: dict) -> dict:
        with self.lock:
            try:
                return self._receive_handback(body)
            except Exception:
                self.conn.rollback()
                raise

    def _receive_handback(self, body: dict) -> dict:
        envelope = body.get("handback") or body.get("handback_doc") or body
        if not isinstance(envelope, dict) or envelope.get("type") != "custody_handback":
            raise BadRequest("请求体需携带分控封存的 handback 交还记录"
                             "（type=custody_handback）")
        cid = envelope.get("custody_id")
        if not isinstance(cid, str) or not cid:
            raise BadRequest("交还记录缺少 custody_id")
        hhash = doc_hash(envelope)
        if body.get("handback_hash") and body["handback_hash"] != hhash:
            raise Conflict({"error": "custody_content_conflict",
                            "custody_id": cid,
                            "detail": "交还记录摘要与随附 handback_hash 不一致，"
                                      "传输内容可能被改动"})

        prior = one(self.conn,
                    "SELECT * FROM custody_idem WHERE custody_id=? AND op='handback'",
                    (cid,))
        if prior:
            if prior["request_hash"] != hhash:
                raise Conflict({"error": "custody_content_conflict",
                                "custody_id": cid,
                                "detail": "同一托管编号收到内容不同的交还记录，拒绝"})
            return json.loads(prior["response_json"])

        row = one(self.conn, "SELECT * FROM custodies WHERE id=?", (cid,))
        if not row or row["side"] != "master":
            raise NotFound(f"主控不存在托管 {cid}，无法接收交还")
        if row["status"] == ST_RETURNED:
            # 已接收但幂等行缺失（理论不可达）：只接受同摘要原件查回
            if row["handback_hash"] == hhash:
                return json.loads(row["response_json"])
            raise Conflict({"error": "custody_content_conflict", "custody_id": cid,
                            "detail": "该托管已归还，内容不同的旧交还不能改变现状"})
        if row["status"] != ST_AUTHORIZED:
            raise Conflict({"error": "custody_not_authorized",
                            "custody_id": cid, "status": row["status"],
                            "detail": "托管单状态不允许接收交还"})

        self._validate_handback(row, envelope, hhash)
        response = self._import_handback(row, envelope, hhash)
        self.conn.commit()
        return response

    def _validate_handback(self, row, doc: dict, hhash: str) -> None:
        cid = row["id"]
        scope = json.loads(row["scope_json"])
        problems: list[dict] = []
        # 1) 身份与范围必须匹配当前托管
        if doc.get("sub_id") != row["sub_id"]:
            problems.append({"reason": "sub_mismatch",
                             "expected": row["sub_id"], "actual": doc.get("sub_id")})
        if doc.get("auth_hash") != row["auth_hash"]:
            problems.append({"reason": "auth_hash_mismatch"})
        if doc.get("scope") != scope:
            problems.append({"reason": "scope_mismatch",
                             "expected": scope, "actual": doc.get("scope")})
        bindings = doc.get("bindings")
        commands = doc.get("commands")
        if not isinstance(bindings, list) or not isinstance(commands, list):
            raise BadRequest("交还记录必须包含 bindings 与 commands 数组")

        binding_ids = {b.get("id") for b in bindings}
        cmd_binding_ids = {c.get("binding_id") for c in commands}
        orphan_cmds = sorted(x for x in cmd_binding_ids if x not in binding_ids)
        if orphan_cmds:
            problems.append({"reason": "command_binding_missing",
                             "binding_ids": orphan_cmds})

        # 2) 所有设备命令必须已有确定结果
        for c in commands:
            if c.get("status") not in COMMAND_DECIDED:
                problems.append({"reason": "command_undecided",
                                 "command_id": c.get("id"),
                                 "status": c.get("status")})
        # 3) 现场只留下确认在放音(ACTIVE)或确认空闲(RELEASED/干净 FAILED)的资源
        active_ids, released_ids, failed_ids = [], [], []
        for b in bindings:
            st = b.get("status")
            if st == BINDING_ACTIVE:
                active_ids.append(b["id"])
            elif st == BINDING_RELEASED:
                released_ids.append(b["id"])
            elif st == BINDING_FAILED:
                failed_ids.append(b["id"])
                # 静音失败不能当成已静音：拆线/静音曾被 NACK 的 FAILED 不允许封存
                teardown_nack = [c["id"] for c in commands
                                 if c.get("binding_id") == b["id"]
                                 and c.get("stage") in ("mute", "release")
                                 and c.get("status") == CMD_NACKED]
                if teardown_nack:
                    problems.append({
                        "reason": "teardown_not_confirmed",
                        "binding_id": b["id"],
                        "nacked_commands": teardown_nack,
                        "detail": "静音/拆线被 NACK，静音失败不能当成已静音，"
                                  "分控须重新下发拆线并取得确认后再封存"})
            else:
                problems.append({"reason": "binding_not_settled",
                                 "binding_id": b["id"], "status": st,
                                 "detail": "仍待确认的接线不允许封存（PENDING/MUTING/"
                                           "CONFIRM_UNKNOWN 须先处理出确定结果）"})
            if b.get("path_id") not in scope["paths"]:
                problems.append({"reason": "binding_out_of_scope",
                                 "binding_id": b["id"], "path_id": b.get("path_id")})
            if b.get("zone_id") not in scope["zones"]:
                problems.append({"reason": "binding_out_of_scope",
                                 "binding_id": b["id"], "zone_id": b.get("zone_id")})
        # 4) 编号不得与主控现有数据碰撞
        for bid in binding_ids:
            if one(self.conn, "SELECT 1 FROM bindings WHERE id=?", (bid,)):
                problems.append({"reason": "binding_id_collision", "binding_id": bid})
        for c in commands:
            if one(self.conn, "SELECT 1 FROM commands WHERE id=?", (c.get("id"),)):
                problems.append({"reason": "command_id_collision",
                                 "command_id": c.get("id")})
        if problems:
            # 校验失败：不写任何业务数据，托管占用保留（交还未完整接收）
            self.conn.commit()  # 仅落审计事件
            add_event(self.conn, "custody.handback_rejected",
                      f"托管 {cid} 交还校验未通过 {len(problems)} 项，托管占用保留",
                      cid)
            raise Conflict({"error": "handback_invalid", "custody_id": cid,
                            "problems": problems,
                            "detail": "交还记录不完整或不匹配，主控未接管，托管继续占用"})
        doc["_field_state"] = {"active": sorted(active_ids),
                               "released": sorted(released_ids),
                               "failed": sorted(failed_ids)}

    def _import_handback(self, row, doc: dict, hhash: str) -> dict:
        cid = row["id"]
        now = time.time()
        # 同一事务接管：只插入分控期间的绑定/命令/事件，不产生任何新设备命令
        for b in doc["bindings"]:
            self.conn.execute(
                "INSERT INTO bindings(id,interruption_id,zone_id,source_id,path_id,"
                "kind,status,detail,custody_id,created_at,updated_at) "
                "VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                (b["id"], b.get("interruption_id"), b["zone_id"], b["source_id"],
                 b["path_id"], b.get("kind", "normal"), b["status"],
                 b.get("detail", ""), cid, b["created_at"], b["updated_at"]))
        for c in doc["commands"]:
            self.conn.execute(
                "INSERT INTO commands(id,binding_id,stage,target_type,target_id,"
                "expected_source,status,depends_on,mock_lost,deadline,created_at,"
                "updated_at) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
                (c["id"], c["binding_id"], c["stage"], c["target_type"],
                 c["target_id"], c.get("expected_source"), c["status"],
                 c.get("depends_on"), c.get("mock_lost", 0), c["deadline"],
                 c["created_at"], c["updated_at"]))
        for ev in doc.get("events", []):
            self.conn.execute(
                "INSERT INTO events(ts,type,ref,message) VALUES(?,?,?,?)",
                (ev["ts"], ev["type"], ev.get("ref", ""), ev["message"]))
        self.conn.execute(
            "UPDATE custodies SET status=?,handback_json=?,handback_hash=?,"
            "response_json=?,updated_at=? WHERE id=?",
            (ST_RETURNED, _dumps(doc), hhash,
             _dumps({"custody_id": cid, "status": ST_RETURNED}), now, cid))
        field_state = doc["_field_state"]
        response = {
            "custody_id": cid, "sub_id": row["sub_id"], "status": ST_RETURNED,
            "handback_hash": hhash,
            "imported": {"bindings": len(doc["bindings"]),
                         "commands": len(doc["commands"]),
                         "events": len(doc.get("events", [])),
                         "device_commands_issued": 0},
            "active_bindings": field_state["active"],
            "released_bindings": field_state["released"],
            "failed_bindings": field_state["failed"],
            "note": "主控已一次接管现场状态与全部命令结果；正在放音的绑定计为现有"
                    "占用，可按原绑定编号直接 /bindings/{id}/release 收线；本次接管"
                    "产生零条设备命令",
        }
        self.conn.execute(
            "INSERT INTO custody_idem(custody_id,op,request_hash,response_json,"
            "created_at) VALUES(?,?,?,?,?)",
            (cid, "handback", hhash, _dumps(response), now))
        add_event(self.conn, "custody.returned",
                  f"主控接收托管 {cid} 交还：导入 {len(doc['bindings'])} 绑定、"
                  f"{len(doc['commands'])} 命令（零新命令），放音中 "
                  f"{len(field_state['active'])} 条", cid)
        return response

    # ------------------------------------------------------------- 查询 / 重置
    def list_custodies(self) -> dict:
        with self.lock:
            return {"custodies": [self._row_dict(r) for r in all_rows(
                self.conn,
                "SELECT * FROM custodies WHERE side='master' ORDER BY created_at")]}

    def get_custody(self, cid: str) -> dict:
        with self.lock:
            row = one(self.conn, "SELECT * FROM custodies WHERE id=? AND side='master'",
                      (cid,))
            if not row:
                raise NotFound(f"托管 {cid} 不存在")
            return self._row_dict(row)

    def _row_dict(self, row) -> dict:
        d = {k: row[k] for k in row.keys()}
        for jf in ("path_ids_json", "scope_json", "auth_doc_json",
                   "handback_json", "response_json"):
            if d.get(jf):
                try:
                    d[jf[:-5]] = json.loads(d[jf])
                except (ValueError, TypeError):
                    pass
        d["resources"] = [dict(r) for r in all_rows(
            self.conn,
            "SELECT resource_type,resource_id FROM custody_resources "
            "WHERE custody_id=? ORDER BY resource_type,resource_id", (row["id"],))]
        return d

    def reset(self) -> None:
        with self.lock:
            self.conn.execute("DELETE FROM custody_idem")
            self.conn.execute("DELETE FROM custody_resources")
            self.conn.execute("DELETE FROM custodies")

    def _insert_resources(self, cid: str, scope: dict) -> None:
        rows = [("zone", x) for x in scope["zones"]] \
            + [("relay", x) for x in scope["relays"]] \
            + [("path", x) for x in scope["paths"]] \
            + [("xtalk_group", x) for x in scope["xtalk_groups"]]
        self.conn.executemany(
            "INSERT INTO custody_resources(custody_id,resource_type,resource_id)"
            " VALUES(?,?,?)", [(cid, t, r) for t, r in rows])


# ---------------------------------------------------------------------------
# 分控：CustodySubService
# ---------------------------------------------------------------------------

class CustodySubService:
    def __init__(self, conn, audio, lock) -> None:
        self.conn = conn
        self.audio = audio
        self.lock = lock

    def _active(self):
        return one(self.conn,
                   "SELECT * FROM custodies WHERE side='sub' AND status=?",
                   (ST_IMPORTED,))

    # ------------------------------------------------------------- 授权导入
    def import_authorization(self, body: dict) -> dict:
        with self.lock:
            try:
                return self._import_authorization(body)
            except Exception:
                self.conn.rollback()
                raise

    def _import_authorization(self, body: dict) -> dict:
        envelope = body.get("authorization") or body.get("auth_doc") or body
        if not isinstance(envelope, dict) \
                or envelope.get("type") != "custody_authorization":
            raise BadRequest("请求体需携带主控签发的 authorization 授权文档"
                             "（type=custody_authorization）")
        cid = envelope.get("custody_id")
        if not isinstance(cid, str) or not cid:
            raise BadRequest("授权文档缺少 custody_id")
        ahash = doc_hash(envelope)
        if body.get("auth_hash") and body["auth_hash"] != ahash:
            raise Conflict({"error": "custody_content_conflict",
                            "custody_id": cid,
                            "detail": "授权文档摘要与随附 auth_hash 不一致"})

        prior = one(self.conn,
                    "SELECT * FROM custody_idem WHERE custody_id=? AND op='import'",
                    (cid,))
        if prior:
            if prior["request_hash"] != ahash:
                raise Conflict({"error": "custody_content_conflict",
                                "custody_id": cid,
                                "detail": "同一托管编号的授权文档内容冲突，拒绝导入"})
            return json.loads(prior["response_json"])
        existing = one(self.conn, "SELECT * FROM custodies WHERE id=?", (cid,))
        if existing:
            raise Conflict({"error": "custody_content_conflict", "custody_id": cid,
                            "detail": "托管编号已存在且与本次授权不匹配"})
        active = self._active()
        if active:
            raise Conflict({"error": "sub_controller_busy",
                            "active_custody_id": active["id"],
                            "detail": "本分控同一时刻只能接一份托管，先封存并交还当前托管"})

        scope = envelope["scope"]
        self._import_topology(cid, envelope["topology"])
        now = time.time()
        self.conn.execute(
            "INSERT INTO custodies(id,sub_id,side,status,path_ids_json,scope_json,"
            "auth_doc_json,auth_hash,handback_json,handback_hash,response_json,"
            "imported_at,created_at,updated_at) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (cid, envelope["sub_id"], "sub", ST_IMPORTED,
             _dumps(envelope["paths"]), _dumps(scope), _dumps(envelope), ahash,
             None, None, None, now, now, now))
        self._insert_resources(cid, scope)
        imported = {"zones": len(scope["zones"]), "relays": len(scope["relays"]),
                    "paths": len(scope["paths"]),
                    "xtalk_groups": len(scope["xtalk_groups"])}
        response = {"custody_id": cid, "sub_id": envelope["sub_id"],
                    "status": ST_IMPORTED, "scope": scope, "auth_hash": ahash,
                    "imported_topology": imported,
                    "note": "托管已生效：分控只能对本单通路办理普通接线、拆线与回执"}
        self.conn.execute(
            "INSERT INTO custody_idem(custody_id,op,request_hash,response_json,"
            "created_at) VALUES(?,?,?,?,?)",
            (cid, "import", ahash, _dumps(response), now))
        add_event(self.conn, "custody.import",
                  f"分控 {envelope['sub_id']} 导入托管 {cid}，范围 {scope}", cid)
        self.conn.commit()
        return response

    def _import_topology(self, cid: str, topo: dict) -> None:
        """compare-and-insert：同编号内容冲突即拒绝，相同内容幂等跳过。

        按外键依赖顺序写入：zones/relays/sources 先于 guides/zone_sources，
        xtalk_members 先于其引用的组/成员就绪后写。
        """
        def conflict(kind: str, rid: str):
            raise Conflict({"error": "custody_topology_conflict",
                            "custody_id": cid, "resource_type": kind,
                            "resource_id": rid,
                            "detail": "本地已存在同编号但内容不同的拓扑数据，"
                                      "可信分控只接受与授权文档一致的拓扑"})

        for z in topo["zones"]:
            row = one(self.conn, "SELECT * FROM zones WHERE id=?", (z["id"],))
            if row is None:
                self.conn.execute(
                    "INSERT INTO zones(id,name,delay_limit_ms,created_at)"
                    " VALUES(?,?,?,?)",
                    (z["id"], z["name"], z["delay_limit_ms"], time.time()))
            elif (row["name"], row["delay_limit_ms"]) != (z["name"], z["delay_limit_ms"]):
                conflict("zone", z["id"])
        for r in topo["relays"]:
            row = one(self.conn, "SELECT * FROM relays WHERE id=?", (r["id"],))
            if row is None:
                self.conn.execute(
                    "INSERT INTO relays(id,name,created_at) VALUES(?,?,?)",
                    (r["id"], r["name"], time.time()))
            elif row["name"] != r["name"]:
                conflict("relay", r["id"])
        for s in topo["sources"]:
            row = one(self.conn, "SELECT * FROM sources WHERE id=?", (s["id"],))
            if row is None:
                self.conn.execute(
                    "INSERT INTO sources(id,kind,language,created_at) VALUES(?,?,?,?)",
                    (s["id"], s["kind"], s["language"], time.time()))
            elif (row["kind"], row["language"]) != (s["kind"], s["language"]):
                conflict("source", s["id"])
        for p in topo["paths"]:
            row = one(self.conn, "SELECT * FROM paths WHERE id=?", (p["id"],))
            if row is None:
                self.conn.execute(
                    "INSERT INTO paths(id,src_node,dst_node,delay_ms,relays_csv,"
                    "created_at) VALUES(?,?,?,?,?,?)",
                    (p["id"], p["src_node"], p["dst_node"], p["delay_ms"],
                     p["relays_csv"], time.time()))
            elif (row["src_node"], row["dst_node"], row["delay_ms"],
                  row["relays_csv"]) != (p["src_node"], p["dst_node"],
                                         p["delay_ms"], p["relays_csv"]):
                conflict("path", p["id"])
        for g in topo["xtalk_groups"]:
            row = one(self.conn, "SELECT * FROM xtalk_groups WHERE id=?", (g["id"],))
            if row is None:
                self.conn.execute(
                    "INSERT INTO xtalk_groups(id,name,created_at) VALUES(?,?,?)",
                    (g["id"], g["name"], time.time()))
            elif row["name"] != g["name"]:
                conflict("xtalk_group", g["id"])
        for m in topo["xtalk_members"]:
            self.conn.execute(
                "INSERT OR IGNORE INTO xtalk_members(group_id,member_type,member_id)"
                " VALUES(?,?,?)", (m["group_id"], m["member_type"], m["member_id"]))
        # 依赖 sources/zones 的两张表最后写
        for g in topo["guides"]:
            row = one(self.conn, "SELECT * FROM guides WHERE id=?", (g["id"],))
            if row is None:
                self.conn.execute(
                    "INSERT INTO guides(id,name,source_id,language,current_zone,"
                    "active,updated_at) VALUES(?,?,?,?,?,?,?)",
                    (g["id"], g["name"], g["source_id"], g["language"],
                     g["current_zone"], g["active"], time.time()))
            elif (row["name"], row["source_id"], row["language"],
                  row["current_zone"], row["active"]) != (
                    g["name"], g["source_id"], g["language"],
                    g["current_zone"], g["active"]):
                conflict("guide", g["id"])
        for zs in topo["zone_sources"]:
            self.conn.execute(
                "INSERT OR IGNORE INTO zone_sources(zone_id,source_id) VALUES(?,?)",
                (zs["zone_id"], zs["source_id"]))

    # ------------------------------------------------------------- 托管期操作
    def _require_active(self):
        row = self._active()
        if row is None:
            raise Conflict({"error": "no_active_custody",
                            "detail": "分控当前没有处于托管期（IMPORTED）的托管单"})
        return row

    def _scope(self, row) -> dict:
        return json.loads(row["scope_json"])

    def connect(self, zone_id: str, source_id: str) -> dict:
        """分控普通接线：只允许落在本单托管通路，规则完全沿用主控规划器。"""
        with self.lock:
            row = self._require_active()
            scope = self._scope(row)
            if zone_id not in scope["zones"]:
                raise Conflict({"error": "custody_out_of_scope", "custody_id": row["id"],
                                "zone_id": zone_id,
                                "detail": "分控只能对本托管范围内展区接线"})
            # 先 dry-run 规划：准入/延时/占用/串音/确认未知规则与主控完全一致
            plan = self.audio.probe_plan(zone_id, source_id)
            if not plan.get("feasible"):
                raise Conflict(plan)
            if plan["path_id"] not in scope["paths"]:
                raise Conflict({"error": "custody_out_of_scope",
                                "custody_id": row["id"], "zone_id": zone_id,
                                "planned_path_id": plan["path_id"],
                                "detail": "规划出的通路不在本托管范围内，拒绝接线"})
            result = self.audio.connect_normal(zone_id, source_id)
            self.conn.execute(
                "UPDATE bindings SET custody_id=? WHERE id=?",
                (row["id"], result["binding_id"]))
            self.conn.commit()
            result["custody_id"] = row["id"]
            return result

    def release(self, binding_id: str) -> dict:
        with self.lock:
            row = self._require_active()
            b = one(self.conn, "SELECT * FROM bindings WHERE id=?", (binding_id,))
            if not b:
                raise NotFound(f"绑定 {binding_id} 不存在")
            if b["custody_id"] != row["id"]:
                raise Conflict({"error": "custody_out_of_scope",
                                "custody_id": row["id"], "binding_id": binding_id,
                                "detail": "只能拆除本托管期间建立的绑定"})
            return self.audio.force_release(binding_id)

    def receipt(self, command_id: str, ack: bool, note: str = "") -> dict:
        with self.lock:
            row = self._require_active()
            c = one(self.conn, "SELECT * FROM commands WHERE id=?", (command_id,))
            if not c:
                raise NotFound(f"命令 {command_id} 不存在")
            b = one(self.conn, "SELECT custody_id FROM bindings WHERE id=?",
                    (c["binding_id"],))
            if not b or b["custody_id"] != row["id"]:
                raise Conflict({"error": "custody_out_of_scope",
                                "custody_id": row["id"], "command_id": command_id,
                                "detail": "只能按命令身份回执本托管的设备命令"})
            return self.audio.apply_receipt(command_id, ack, note)

    # ------------------------------------------------------------- 封存交还
    def seal_handback(self, body: dict) -> dict:
        with self.lock:
            try:
                return self._seal_handback(body)
            except Exception:
                self.conn.rollback()
                raise

    def _seal_handback(self, body: dict) -> dict:
        cid = body.get("custody_id") or body.get("id") or body.get("biz_id")
        if not isinstance(cid, str) or not cid:
            raise BadRequest("封存请求必须携带 custody_id")
        row = one(self.conn, "SELECT * FROM custodies WHERE id=? AND side='sub'",
                  (cid,))
        if not row:
            raise NotFound(f"分控不存在托管 {cid}")

        prior = one(self.conn,
                    "SELECT * FROM custody_idem WHERE custody_id=? AND op='seal'",
                    (cid,))
        if prior:
            # 重复封存：同单内容只会随状态推进而变化，封存后已停止设备动作，
            # 重送取回原封存结果；带不同请求参数（note）不影响记录，按原结果返回
            return json.loads(prior["response_json"])

        if row["status"] == ST_SEALED:
            return json.loads(row["response_json"])
        if row["status"] != ST_IMPORTED:
            raise Conflict({"error": "custody_not_active", "custody_id": cid,
                            "status": row["status"],
                            "detail": "托管单当前状态不允许封存"})
        scope = json.loads(row["scope_json"])
        bindings = [dict(b) for b in all_rows(
            self.conn,
            "SELECT * FROM bindings WHERE custody_id=? ORDER BY created_at", (cid,))]
        binding_ids = [b["id"] for b in bindings]
        commands = [dict(c) for c in all_rows(
            self.conn,
            f"SELECT * FROM commands WHERE binding_id IN "
            f"({','.join('?' * len(binding_ids))}) ORDER BY created_at",
            tuple(binding_ids))] if binding_ids else []

        blocked: list[dict] = []
        # 前提 1：所有相关设备命令已有确定结果（超时视为确认未知，属未决）
        for c in commands:
            if c["status"] not in COMMAND_DECIDED:
                blocked.append({"reason": "command_undecided",
                                "command_id": c["id"], "status": c["status"],
                                "detail": "命令尚无确定结果（超时按确认未知处理），"
                                          "请继续等待或补回执"})
        # 前提 2：现场只留下确认放音或确认空闲的资源
        for b in bindings:
            st = b["status"]
            if st in (BINDING_PENDING, BINDING_MUTING, BINDING_CONFIRM_UNKNOWN):
                blocked.append({"reason": "binding_not_settled",
                                "binding_id": b["id"], "status": st,
                                "detail": "接线仍待确认，不能封存"})
            elif st == BINDING_FAILED:
                teardown_nack = [c["id"] for c in commands
                                 if c["binding_id"] == b["id"]
                                 and c["stage"] in ("mute", "release")
                                 and c["status"] == CMD_NACKED]
                if teardown_nack:
                    blocked.append({
                        "reason": "teardown_not_confirmed",
                        "binding_id": b["id"],
                        "nacked_commands": teardown_nack,
                        "detail": "静音失败不能当成已静音：请重新拆线并取得确认后"
                                  "再封存，分控继续负责处理"})
        if blocked:
            self.conn.commit()  # 仅审计
            add_event(self.conn, "custody.seal_blocked",
                      f"托管 {cid} 封存受阻 {len(blocked)} 项，分控继续处理", cid)
            raise Conflict({"error": "handback_not_ready", "custody_id": cid,
                            "blocked": blocked,
                            "detail": "交还条件不满足，分控继续处理，托管未封存"})

        events = [dict(e) for e in all_rows(
            self.conn,
            "SELECT * FROM events WHERE ts>=? ORDER BY id",
            (row["imported_at"],))]
        active = sorted(b["id"] for b in bindings if b["status"] == BINDING_ACTIVE)
        released = sorted(b["id"] for b in bindings
                          if b["status"] == BINDING_RELEASED)
        failed = sorted(b["id"] for b in bindings if b["status"] == BINDING_FAILED)
        handback = {
            "type": "custody_handback", "custody_id": cid,
            "sub_id": row["sub_id"], "auth_hash": row["auth_hash"],
            "sealed_at": time.time(), "scope": scope,
            "bindings": bindings, "commands": commands, "events": events,
            "field_state": {"active": active, "released": released,
                            "failed": failed},
        }
        hhash = doc_hash(handback)
        now = time.time()
        response = {"custody_id": cid, "sub_id": row["sub_id"],
                    "status": ST_SEALED, "handback_hash": hhash,
                    "handback": handback,
                    "summary": {"bindings": len(bindings),
                                "commands": len(commands),
                                "active": active, "released": released,
                                "failed": failed},
                    "note": "已封存并停止对本托管发出任何设备动作；请把 handback 转交"
                            "主控接收（接收前主控仍保留托管占用）"}
        self.conn.execute(
            "UPDATE custodies SET status=?,handback_json=?,handback_hash=?,"
            "response_json=?,updated_at=? WHERE id=?",
            (ST_SEALED, _dumps(handback), hhash, _dumps(response), now, cid))
        self.conn.execute(
            "INSERT INTO custody_idem(custody_id,op,request_hash,response_json,"
            "created_at) VALUES(?,?,?,?,?)",
            (cid, "seal", hhash, _dumps(response), now))
        add_event(self.conn, "custody.seal",
                  f"分控封存托管 {cid} 交还记录：{len(bindings)} 绑定、"
                  f"{len(commands)} 命令均有确定结果，放音中 {len(active)} 条；"
                  f"此后停止一切设备动作", cid)
        self.conn.commit()
        return response

    def get_handback(self, cid: str) -> dict:
        with self.lock:
            row = one(self.conn, "SELECT * FROM custodies WHERE id=? AND side='sub'",
                      (cid,))
            if not row:
                raise NotFound(f"分控不存在托管 {cid}")
            if row["status"] != ST_SEALED or not row["handback_json"]:
                raise Conflict({"error": "handback_not_sealed", "custody_id": cid,
                                "status": row["status"],
                                "detail": "该托管尚未封存，无交还记录可查"})
            return json.loads(row["response_json"])

    def active_custody(self) -> dict:
        with self.lock:
            row = self._active()
            if not row:
                return {"active": None}
            return {"active": {
                "custody_id": row["id"], "sub_id": row["sub_id"],
                "status": row["status"], "scope": json.loads(row["scope_json"]),
                "auth_hash": row["auth_hash"]}}

    def reset(self) -> None:
        with self.lock:
            self.conn.execute("DELETE FROM custody_idem")
            self.conn.execute("DELETE FROM custody_resources")
            self.conn.execute("DELETE FROM custodies")

    def _insert_resources(self, cid: str, scope: dict) -> None:
        rows = [("zone", x) for x in scope["zones"]] \
            + [("relay", x) for x in scope["relays"]] \
            + [("path", x) for x in scope["paths"]] \
            + [("xtalk_group", x) for x in scope["xtalk_groups"]]
        self.conn.executemany(
            "INSERT INTO custody_resources(custody_id,resource_type,resource_id)"
            " VALUES(?,?,?)", [(cid, t, r) for t, r in rows])
