# -*- coding: utf-8 -*-
"""领域服务：登记、接线切换状态机、插播执行与复位、设备回执处理。

关键语义（对应需求）：
* 切换不能凭最终配置判定：binding 只有在沿途中继/功放的 source_select 命令
  全部 CONFIRMED 后才进入 ACTIVE；之前只是 PENDING。
* 主控超时只把命令置 TIMED_OUT、绑定置 CONFIRM_UNKNOWN，资源仍然保留，
  已开放给另一展区的通路不会变空；迟到 ACK/NACK 仍可改变结论。
* 静音命令未确认期间绑定为 MUTING，该路仍算占用。
* 插播结束复位时，先看讲解员当前归属（current_zone / language / active），
  重新做规划，绝不恢复旧影子状态；原讲解已退出/改语种/迁区都按现状处理。
"""
from __future__ import annotations

import threading
import time
import uuid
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
    IT_ACTIVE,
    IT_DONE,
    IT_RESETTING,
    add_event,
    all_rows,
    one,
)
from planner import OCCUPYING_STATUSES, PlanContext, plan_zone

TERMINAL_BINDING = (BINDING_FAILED, BINDING_RELEASED)

# 绑定行实际是 sqlite3.Row，这里只作注解占位
sqlite3_rowish = object


def _uid(prefix: str) -> str:
    return f"{prefix}_{uuid.uuid4().hex[:12]}"


class MockConfig:
    """模拟设备行为配置（不接实体功放，只模拟回执）。"""

    def __init__(self) -> None:
        self.auto_ack = True
        self.delay_ms = 80
        self.lost: set[str] = set()          # 确认永久丢失的命令 id
        self.nack_once: set[str] = set()     # 下一次自动回执给 NACK 的命令 id
        self.lock = threading.Lock()


class AudioService:
    def __init__(self, conn) -> None:
        self.conn = conn
        self.lock = threading.RLock()        # 串行化所有写操作
        self.mock = MockConfig()
        self.cmd_timeout_ms = 500
        # 托管护栏提供者（由 custody 域注入）：返回
        # {"custody_id","zones","relays","paths","xtalk_groups"} 或 None（无托管）。
        # 主控据此把已授权分控的资源按不空处理；分控角色不注入（另有显式范围校验）。
        self.custody_guard_provider: Optional[object] = None

    def _custody_guard(self) -> Optional[dict]:
        provider = self.custody_guard_provider
        if provider is None:
            return None
        guard = provider()
        if not guard:
            return None
        return guard

    def _guarded_ctx(self, source_id: str, zone_id: str,
                     participants: Optional[set] = None, **kw):
        """构造带托管护栏的规划上下文（无托管时退化为普通上下文）。"""
        ctx = PlanContext(self.conn, source_id, zone_id,
                          participants if participants is not None else set(), **kw)
        guard = self._custody_guard()
        if guard:
            ctx.custody_id = guard["custody_id"]
            ctx.custody_zone_ids = set(guard["zones"])
            ctx.custody_relays = set(guard["relays"])
            ctx.custody_paths = set(guard["paths"])
            ctx.custody_xtalk_groups = set(guard["xtalk_groups"])
        return ctx

    def _guard_topology_change(self, *, zones: tuple = (), relays: tuple = (),
                               paths: tuple = (), xtalk_groups: tuple = (),
                               zone_source: Optional[tuple] = None) -> None:
        """托管期间主控只能变更“不会影响托管范围”的拓扑和准入。

        命中任一在托管范围内的展区/中继/通路/串音组（或给托管展区改准入），
        即 409 custody_resource_locked；范围之外的登记照常办理。
        """
        guard = self._custody_guard()
        if not guard:
            return
        cid = guard["custody_id"]
        if any(z in guard["zones"] for z in zones):
            raise Conflict({"error": "custody_resource_locked", "custody_id": cid,
                            "detail": "托管期间不得变更托管展区（含其准入）"})
        if any(r in guard["relays"] for r in relays):
            raise Conflict({"error": "custody_resource_locked", "custody_id": cid,
                            "detail": "托管期间不得变更托管中继"})
        if any(p in guard["paths"] for p in paths):
            raise Conflict({"error": "custody_resource_locked", "custody_id": cid,
                            "detail": "托管期间不得变更托管通路"})
        if any(g in guard["xtalk_groups"] for g in xtalk_groups):
            raise Conflict({"error": "custody_resource_locked", "custody_id": cid,
                            "detail": "托管期间不得变更托管串音互斥组"})
        if zone_source and zone_source[0] in guard["zones"]:
            raise Conflict({"error": "custody_resource_locked", "custody_id": cid,
                            "detail": "托管期间不得变更托管展区的音源准入"})

    # ------------------------------------------------------------------ 登记
    def register_zone(self, zone_id: str, name: str, delay_limit_ms: int) -> dict:
        with self.lock:
            self._guard_topology_change(zones=(zone_id,))
            if one(self.conn, "SELECT 1 FROM zones WHERE id=?", (zone_id,)):
                raise Conflict(f"展区 {zone_id} 已存在")
            self.conn.execute(
                "INSERT INTO zones(id,name,delay_limit_ms,created_at) VALUES(?,?,?,?)",
                (zone_id, name, delay_limit_ms, time.time()))
            self.conn.commit()
            add_event(self.conn, "register", f"登记展区 {name}，延时上限 {delay_limit_ms}ms", zone_id)
            return {"id": zone_id}

    def register_relay(self, relay_id: str, name: str) -> dict:
        with self.lock:
            self._guard_topology_change(relays=(relay_id,))
            if one(self.conn, "SELECT 1 FROM relays WHERE id=?", (relay_id,)):
                raise Conflict(f"中继 {relay_id} 已存在")
            self.conn.execute(
                "INSERT INTO relays(id,name,created_at) VALUES(?,?,?)",
                (relay_id, name, time.time()))
            self.conn.commit()
            add_event(self.conn, "register", f"登记共享中继 {name}", relay_id)
            return {"id": relay_id}

    def register_xtalk_group(self, group_id: str, name: str,
                             members: list[dict]) -> dict:
        with self.lock:
            self._guard_topology_change(xtalk_groups=(group_id,))
            guard = self._custody_guard()
            if guard:
                # 新组即便编号不在范围，只要成员触及托管资源，就会改变托管资源的
                # 串音约束，同样禁止
                for m in members:
                    if m["member_type"] not in ("relay", "path", "zone"):
                        raise BadRequest("member_type 只能是 relay/path/zone")
                    hit = (m["member_type"] == "relay"
                           and m["member_id"] in guard["relays"]) \
                        or (m["member_type"] == "path"
                            and m["member_id"] in guard["paths"]) \
                        or (m["member_type"] == "zone"
                            and m["member_id"] in guard["zones"])
                    if hit:
                        raise Conflict({
                            "error": "custody_resource_locked",
                            "custody_id": guard["custody_id"],
                            "detail": "托管期间不得新增涉及托管资源的串音互斥组"})
            else:
                for m in members:
                    if m["member_type"] not in ("relay", "path", "zone"):
                        raise BadRequest("member_type 只能是 relay/path/zone")
            if one(self.conn, "SELECT 1 FROM xtalk_groups WHERE id=?", (group_id,)):
                raise Conflict(f"串音组 {group_id} 已存在")
            self.conn.execute(
                "INSERT INTO xtalk_groups(id,name,created_at) VALUES(?,?,?)",
                (group_id, name, time.time()))
            self.conn.executemany(
                "INSERT INTO xtalk_members(group_id,member_type,member_id) VALUES(?,?,?)",
                [(group_id, m["member_type"], m["member_id"]) for m in members])
            self.conn.commit()
            add_event(self.conn, "register",
                      f"登记串音互斥组 {name}，成员 {len(members)} 个", group_id)
            return {"id": group_id, "members": members}

    def register_source(self, source_id: str, language: Optional[str],
                        kind: str = "guide") -> dict:
        with self.lock:
            if one(self.conn, "SELECT 1 FROM sources WHERE id=?", (source_id,)):
                raise Conflict(f"源 {source_id} 已存在")
            self.conn.execute(
                "INSERT INTO sources(id,kind,language,created_at) VALUES(?,?,?,?)",
                (source_id, kind, language, time.time()))
            self.conn.commit()
            return {"id": source_id, "language": language, "kind": kind}

    def register_guide(self, guide_id: str, name: str, source_id: str,
                       language: str, zone_id: str) -> dict:
        with self.lock:
            if one(self.conn, "SELECT 1 FROM guides WHERE id=?", (guide_id,)):
                raise Conflict(f"讲解员 {guide_id} 已存在")
            if not one(self.conn, "SELECT 1 FROM zones WHERE id=?", (zone_id,)):
                raise BadRequest(f"展区 {zone_id} 不存在")
            if not one(self.conn, "SELECT 1 FROM sources WHERE id=?", (source_id,)):
                raise BadRequest(f"源 {source_id} 不存在")
            self.conn.execute(
                "INSERT INTO guides(id,name,source_id,language,current_zone,active,updated_at)"
                " VALUES(?,?,?,?,?,1,?)",
                (guide_id, name, source_id, language, zone_id, time.time()))
            self.conn.execute(
                "INSERT OR IGNORE INTO zone_sources(zone_id,source_id) VALUES(?,?)",
                (zone_id, source_id))
            self.conn.commit()
            add_event(self.conn, "register",
                      f"讲解员 {name} 归属 {zone_id}，语种 {language}", guide_id)
            return {"id": guide_id}

    def allow_zone_source(self, zone_id: str, source_id: str) -> dict:
        with self.lock:
            self._guard_topology_change(zone_source=(zone_id, source_id))
            self.conn.execute(
                "INSERT OR IGNORE INTO zone_sources(zone_id,source_id) VALUES(?,?)",
                (zone_id, source_id))
            self.conn.commit()
            return {"zone_id": zone_id, "source_id": source_id}

    def register_path(self, path_id: str, src_node: str, dst_node: str,
                      delay_ms: int, relays: list[str]) -> dict:
        with self.lock:
            self._guard_topology_change(
                paths=(path_id,), relays=tuple(relays),
                zones=(dst_node[5:],) if dst_node.startswith("zone:") else ())
            if one(self.conn, "SELECT 1 FROM paths WHERE id=?", (path_id,)):
                raise Conflict(f"通路 {path_id} 已存在")
            if not dst_node.startswith("zone:"):
                raise BadRequest("有向通路的终点必须是 zone:<展区id>")
            for r in relays:
                if not one(self.conn, "SELECT 1 FROM relays WHERE id=?", (r,)):
                    raise BadRequest(f"中继 {r} 未登记")
            self.conn.execute(
                "INSERT INTO paths(id,src_node,dst_node,delay_ms,relays_csv,created_at)"
                " VALUES(?,?,?,?,?,?)",
                (path_id, src_node, dst_node, delay_ms, ",".join(relays), time.time()))
            self.conn.commit()
            add_event(self.conn, "register",
                      f"登记有向通路 {src_node}->{dst_node}，延时 {delay_ms}ms，"
                      f"中继 {relays or '无'}", path_id)
            return {"id": path_id}

    # ----------------------------------------------------- 讲解员当前归属变更
    def guide_move(self, guide_id: str, to_zone: Optional[str]) -> dict:
        """讲解员迁到别区（to_zone=None 表示退出）。只改归属，不动现有接线。"""
        with self.lock:
            g = one(self.conn, "SELECT * FROM guides WHERE id=?", (guide_id,))
            if not g:
                raise NotFound(f"讲解员 {guide_id} 不存在")
            old = g["current_zone"]
            if to_zone is None:
                self.conn.execute(
                    "UPDATE guides SET current_zone=NULL,active=0,updated_at=? WHERE id=?",
                    (time.time(), guide_id))
                add_event(self.conn, "guide.exit",
                          f"讲解员 {guide_id} 退出（原归属 {old}）", guide_id)
            else:
                if not one(self.conn, "SELECT 1 FROM zones WHERE id=?", (to_zone,)):
                    raise BadRequest(f"展区 {to_zone} 不存在")
                self.conn.execute(
                    "UPDATE guides SET current_zone=?,active=1,updated_at=? WHERE id=?",
                    (to_zone, time.time(), guide_id))
                add_event(self.conn, "guide.move",
                          f"讲解员 {guide_id} 从 {old} 迁到 {to_zone}", guide_id)
            self.conn.commit()
            return {"guide_id": guide_id, "from_zone": old, "to_zone": to_zone}

    def guide_change_language(self, guide_id: str, language: str) -> dict:
        with self.lock:
            g = one(self.conn, "SELECT * FROM guides WHERE id=?", (guide_id,))
            if not g:
                raise NotFound(f"讲解员 {guide_id} 不存在")
            self.conn.execute(
                "UPDATE guides SET language=?,updated_at=? WHERE id=?",
                (language, time.time(), guide_id))
            self.conn.execute(
                "UPDATE sources SET language=? WHERE id=?",
                (language, g["source_id"]))
            self.conn.commit()
            add_event(self.conn, "guide.language",
                      f"讲解员 {guide_id} 语种改为 {language}（旧接线不影子恢复）", guide_id)
            return {"guide_id": guide_id, "language": language}

    # ------------------------------------------------------------- 命令下发
    def _new_command(self, binding_id: str, stage: str, target_type: str,
                     target_id: str, expected_source: Optional[str],
                     depends_on: Optional[str], mock_lost: bool = False) -> str:
        cid = _uid("cmd")
        self.conn.execute(
            "INSERT INTO commands(id,binding_id,stage,target_type,target_id,"
            "expected_source,status,depends_on,mock_lost,deadline,created_at,updated_at)"
            " VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
            (cid, binding_id, stage, target_type, target_id, expected_source,
             CMD_PENDING, depends_on, 1 if mock_lost else 0,
             time.time() + self.cmd_timeout_ms / 1000.0, time.time(), time.time()))
        return cid

    def _create_binding(self, zone_id: str, source_id: str, path_id: str,
                        kind: str, interruption_id: Optional[str],
                        preempt_binding_id: Optional[str],
                        commit: bool = True) -> dict:
        """建绑定并按顺序下发 mute(可选)+source_select 命令链。

        commit=False 时只写不提交，由调用方把多条绑定放进同一事务，
        保证“整场绑定及设备命令一次可见”的原子交接。
        """
        bid = _uid("bind")
        self.conn.execute(
            "INSERT INTO bindings(id,interruption_id,zone_id,source_id,path_id,kind,"
            "status,detail,created_at,updated_at) VALUES(?,?,?,?,?,?,?,?,?,?)",
            (bid, interruption_id, zone_id, source_id, path_id, kind,
             BINDING_PENDING, "", time.time(), time.time()))
        path = one(self.conn, "SELECT * FROM paths WHERE id=?", (path_id,))
        relays = [r for r in path["relays_csv"].split(",") if r]
        steps: list[dict] = []
        prev: Optional[str] = None

        # 1) 抢占：先静音目标区功放上的旧绑定
        if preempt_binding_id:
            old = one(self.conn, "SELECT * FROM bindings WHERE id=?",
                      (preempt_binding_id,))
            if old and old["status"] not in (BINDING_RELEASED, BINDING_FAILED):
                if old["status"] == BINDING_MUTING:
                    # 已有静音在路上（例如复位场景），新命令挂在它后面等确认
                    existing = one(
                        self.conn,
                        "SELECT id,status,mock_lost FROM commands "
                        "WHERE binding_id=? AND stage='mute' "
                        "ORDER BY created_at DESC LIMIT 1", (preempt_binding_id,))
                    if existing:
                        if existing["status"] == CMD_TIMED_OUT \
                                and not existing["mock_lost"]:
                            # 前置静音曾主控超时且未永久丢失：本次显式依赖它，
                            # 重开期限避免链接到“死命令”导致整条链永不确认
                            self.conn.execute(
                                "UPDATE commands SET status=?,deadline=?,updated_at=? "
                                "WHERE id=?",
                                (CMD_PENDING,
                                 time.time() + self.cmd_timeout_ms / 1000.0,
                                 time.time(), existing["id"]))
                            add_event(self.conn, "command.retry",
                                      f"重开超时静音命令 {existing['id']} 的确认期限"
                                      f"（新绑定 {bid} 依赖它）", existing["id"])
                        prev = existing["id"]
                else:
                    self.conn.execute(
                        "UPDATE bindings SET status=?,updated_at=? WHERE id=?",
                        (BINDING_MUTING, time.time(), preempt_binding_id))
                    mid = self._new_command(bid, "mute", "path", old["path_id"],
                                            old["source_id"], None)
                    # 静音命令归属旧绑定：它确认/超时直接驱动旧绑定状态
                    self.conn.execute(
                        "UPDATE commands SET binding_id=? WHERE id=?",
                        (preempt_binding_id, mid))
                    steps.append({"seq": len(steps) + 1, "command_id": mid,
                                  "action": "mute", "target": f"path:{old['path_id']}",
                                  "expected_source": old["source_id"],
                                  "note": f"静音展区 {zone_id} 旧绑定 {preempt_binding_id}"})
                    prev = mid

        # 2) 沿途中继逐一切源（顺序确认），最后功放切源
        for relay_id in relays:
            cid = self._new_command(bid, "source_select", "relay", relay_id,
                                    source_id, prev)
            steps.append({"seq": len(steps) + 1, "command_id": cid,
                          "action": "source_select", "target": f"relay:{relay_id}",
                          "expected_source": source_id,
                          "depends_on": prev})
            prev = cid
        cid = self._new_command(bid, "source_select", "amp", zone_id,
                                source_id, prev)
        steps.append({"seq": len(steps) + 1, "command_id": cid,
                      "action": "source_select", "target": f"amp:{zone_id}",
                      "expected_source": source_id, "depends_on": prev})
        if commit:
            self.conn.commit()
        add_event(self.conn, "binding.create",
                  f"建立 {kind} 绑定 {bid}：{source_id} -> {zone_id}（通路 {path_id}），"
                  f"下发 {len(steps)} 条命令，等待中继/功放确认", bid,
                  commit=commit)
        return {"binding_id": bid, "steps": steps}

    def _amp_holder(self, zone_id: str, exclude: Optional[str] = None):
        row = one(
            self.conn,
            "SELECT * FROM bindings WHERE zone_id=? AND status IN (?,?,?,?) "
            "ORDER BY created_at DESC LIMIT 1",
            (zone_id, *OCCUPYING_STATUSES))
        if row and row["id"] == exclude:
            return None
        return row

    # ---------------------------------------------------------- 普通讲解接线
    def connect_normal(self, zone_id: str, source_id: str) -> dict:
        with self.lock:
            ctx = self._guarded_ctx(source_id, zone_id)
            result = plan_zone(ctx)
            if not result["feasible"]:
                add_event(self.conn, "connect.blocked",
                          f"普通接线被拒 {source_id}->{zone_id}：{result['top_blocker']}",
                          zone_id)
                raise Conflict(result)
            holder = self._amp_holder(zone_id)
            if holder:
                raise Conflict({"zone_id": zone_id, "feasible": False,
                                "top_blocker": "occupied",
                                "blockers": [{"type": "occupied", "resource": "amp",
                                              "binding_id": holder["id"],
                                              "status": holder["status"],
                                              "detail": "区功放已被占用，普通接线不抢占；"
                                                        "请先拆线或走插播"}],
                                "candidates": result["candidates"]})
            created = self._create_binding(zone_id, source_id, result["path_id"],
                                           "normal", None, None)
            return {"zone_id": zone_id, "source_id": source_id,
                    "path_id": result["path_id"], "delay_ms": result["delay_ms"],
                    **created}

    def probe_plan(self, zone_id: str, source_id: str) -> dict:
        """只规划不下发（dry-run），用于演示阻碍分类。"""
        with self.lock:
            ctx = self._guarded_ctx(source_id, zone_id)
            return plan_zone(ctx)

    # --------------------------------------------------------------- 插播
    def create_interruption(self, interruption_id: str, source_id: str,
                            zone_ids: list[str], note: str = "") -> dict:
        with self.lock:
            if not zone_ids:
                raise BadRequest("至少指定一个目标展区")
            if one(self.conn, "SELECT 1 FROM sources WHERE id=?", (source_id,)) is None:
                raise BadRequest(f"插播源 {source_id} 不存在")
            self.conn.execute(
                "INSERT INTO interruptions(id,source_id,status,note,created_at,updated_at)"
                " VALUES(?,?,?,?,?,?)",
                (interruption_id, source_id, IT_ACTIVE, note, time.time(), time.time()))

            participants = set(zone_ids)
            reserved_relays: set[str] = set()
            reserved_paths: set[str] = set()
            switched, blocked, all_steps = [], [], []
            for zid in zone_ids:
                # 多插播互斥下沉到规划器：按目标区功放“当前占用绑定”判定，
                # 已结束/失败的插播不构成覆盖，确认未知给出 confirm_unknown 分类
                ctx = self._guarded_ctx(
                    source_id, zid, participants,
                    reserved_relays=reserved_relays,
                    reserved_paths=reserved_paths,
                    current_interruption_id=interruption_id)
                result = plan_zone(ctx)
                if not result["feasible"]:
                    self.conn.execute(
                        "INSERT INTO interruption_zones(interruption_id,zone_id,result,"
                        "reason,binding_id) VALUES(?,?,?,?,?)",
                        (interruption_id, zid, "blocked", result["top_blocker"], None))
                    blocked.append({"zone_id": zid,
                                    "top_blocker": result["top_blocker"],
                                    "blockers": result["blockers"],
                                    "candidates": result["candidates"]})
                    add_event(self.conn, "interruption.blocked",
                              f"插播 {interruption_id} 无法保证 {zid}："
                              f"{result['top_blocker']}", interruption_id)
                    continue
                holder = self._amp_holder(zid)
                created = self._create_binding(
                    zid, source_id, result["path_id"], "interruption",
                    interruption_id, holder["id"] if holder else None)
                # 记账：本插播已挑走的资源（同源共享在规划器内判定为合法）
                reserved_relays.update(result["relays"])
                reserved_paths.add(result["path_id"])
                self.conn.execute(
                    "INSERT INTO interruption_zones(interruption_id,zone_id,result,"
                    "reason,binding_id) VALUES(?,?,?,?,?)",
                    (interruption_id, zid, "switched", "", created["binding_id"]))
                for st in created["steps"]:
                    st["zone_id"] = zid
                    all_steps.append(st)
                switched.append({"zone_id": zid, "binding_id": created["binding_id"],
                                 "path_id": result["path_id"],
                                 "delay_ms": result["delay_ms"],
                                 "preempted": holder["id"] if holder else None})
            self.conn.commit()
            add_event(self.conn, "interruption.create",
                      f"插播 {interruption_id}（{note}）目标 {zone_ids}："
                      f"可切 {len(switched)} 区，受阻 {len(blocked)} 区；"
                      f"未参与区域的接线完全不动", interruption_id)
            return {"interruption_id": interruption_id, "source_id": source_id,
                    "switched": switched, "blocked": blocked, "steps": all_steps,
                    "reset_outline": self._reset_outline(interruption_id)}

    def _reset_outline(self, interruption_id: str) -> list[dict]:
        """生成复位步骤的静态轮廓（具体复位在 end_interruption 时按当时归属重算）。"""
        rows = all_rows(
            self.conn,
            "SELECT * FROM interruption_zones WHERE interruption_id=?",
            (interruption_id,))
        outline = []
        for r in rows:
            if r["result"] != "switched":
                continue
            outline.append({"zone_id": r["zone_id"],
                            "step1": "release: 对插播绑定下发静音/拆线命令并等确认",
                            "step2": "re-evaluate: 按讲解员当前归属重新规划，"
                                     "不恢复旧影子状态",
                            "step3": "restore 或 SILENCE（退出/迁走/改语种/受阻）"})
        return outline

    # ----------------------------------------------------- 插播结束 + 复位
    def end_interruption(self, interruption_id: str) -> dict:
        with self.lock:
            it = one(self.conn, "SELECT * FROM interruptions WHERE id=?",
                     (interruption_id,))
            if not it:
                raise NotFound(f"插播 {interruption_id} 不存在")
            if it["status"] == IT_DONE:
                raise Conflict("插播已结束并复位")
            self.conn.execute(
                "UPDATE interruptions SET status=?,updated_at=? WHERE id=?",
                (IT_RESETTING, time.time(), interruption_id))
            zones = all_rows(
                self.conn,
                "SELECT * FROM interruption_zones WHERE interruption_id=? "
                "ORDER BY rowid", (interruption_id,))
            reset_steps, silence = [], []
            # 收集本插播所有已下发拆线的绑定：它们的 release 先于 restore 下发，
            # 复位重规划时视为确定让位（确认前在设备侧仍有序执行，不会串音）
            releasing_ids = {
                r0["binding_id"] for r0 in zones if r0["binding_id"]}
            for r in zones:
                zid = r["zone_id"]
                # --- 第一步：拆除插播绑定（确认未知的也发拆线，确认前仍保留占用） ---
                if r["binding_id"]:
                    ib = one(self.conn, "SELECT * FROM bindings WHERE id=?",
                             (r["binding_id"],))
                    if ib and ib["status"] not in (BINDING_RELEASED, BINDING_FAILED):
                        rel = self._release_binding(ib, reason="interruption-end")
                        reset_steps.append({"zone_id": zid, "phase": "release",
                                            **rel})
                # --- 第二步：按“当前”讲解归属重新规划，禁止影子恢复 ---
                g = one(
                    self.conn,
                    "SELECT * FROM guides WHERE current_zone=? AND active=1 "
                    "ORDER BY updated_at DESC LIMIT 1", (zid,))
                if g is None:
                    silence.append({"zone_id": zid, "reason": "no_active_guide",
                                    "detail": "原讲解已退出或迁走，保持静音，不恢复旧状态"})
                    continue
                ctx = self._guarded_ctx(
                    g["source_id"], zid,
                    participants={zid},
                    current_interruption_id=interruption_id,
                    releasing_binding_ids=set(releasing_ids))
                result = plan_zone(ctx)
                if not result["feasible"]:
                    silence.append({"zone_id": zid, "reason": result["top_blocker"],
                                    "guide_id": g["id"],
                                    "detail": "按当前归属重规划仍受阻，保持静音",
                                    "blockers": result["blockers"]})
                    add_event(self.conn, "reset.silence",
                              f" {zid} 复位受阻（{result['top_blocker']}），保持静音",
                              interruption_id)
                    continue
                holder = self._amp_holder(zid)
                created = self._create_binding(
                    zid, g["source_id"], result["path_id"], "restore",
                    interruption_id, holder["id"] if holder else None)
                # restore 后即普通讲解服务：解除与已结束插播的外键，
                # 否则会被后续规划误判为“进行中插播的区间锁”（kind 仍保留溯源）
                self.conn.execute(
                    "UPDATE bindings SET interruption_id=NULL WHERE id=?",
                    (created["binding_id"],))
                reset_steps.append({"zone_id": zid, "phase": "restore",
                                    "guide_id": g["id"],
                                    "source_id": g["source_id"],
                                    "language": g["language"],
                                    "path_id": result["path_id"],
                                    "delay_ms": result["delay_ms"],
                                    "steps": created["steps"]})
                add_event(self.conn, "reset.restore",
                          f"{zid} 按当前讲解 {g['id']}（语种 {g['language']}）"
                          f"重新接线 {g['source_id']}", interruption_id)
            self.conn.execute(
                "UPDATE interruptions SET status=?,updated_at=? WHERE id=?",
                (IT_DONE, time.time(), interruption_id))
            self.conn.commit()
            add_event(self.conn, "interruption.end",
                      f"插播 {interruption_id} 结束：未参与区域全程未中断；"
                      f"复位 {len(reset_steps)} 步，静音 {len(silence)} 区",
                      interruption_id)
            return {"interruption_id": interruption_id, "reset_steps": reset_steps,
                    "silence": silence}

    def _release_binding(self, b: sqlite3_rowish, reason: str) -> dict:
        """对一条绑定下发静音/拆线命令。CONFIRM_UNKNOWN 也照发，确认前资源不空。"""
        bid = b["id"]
        if b["status"] == BINDING_MUTING:
            return {"binding_id": bid, "note": "该路静音尚未完成，维持 MUTING 占用"}
        # FAILED（含静音/拆线曾被 NACK）：静音失败不能当成已静音，允许重新下发
        # 静音/拆线继续处理；新命令仍按命令身份等确认，确认前该路不空
        path = one(self.conn, "SELECT * FROM paths WHERE id=?", (b["path_id"],))
        relays = [r for r in (path["relays_csv"] if path else "").split(",") if r]
        steps, prev = [], None
        cid = self._new_command(bid, "mute", "path", b["path_id"],
                                b["source_id"], None)
        steps.append({"command_id": cid, "action": "mute",
                      "target": f"path:{b['path_id']}"})
        prev = cid
        for relay_id in relays:
            cid = self._new_command(bid, "release", "relay", relay_id,
                                    b["source_id"], prev)
            steps.append({"command_id": cid, "action": "release",
                          "target": f"relay:{relay_id}", "depends_on": prev})
            prev = cid
        self.conn.execute(
            "UPDATE bindings SET status=?,detail=?,updated_at=? WHERE id=?",
            (BINDING_MUTING, reason, time.time(), bid))
        self.conn.commit()
        add_event(self.conn, "binding.release",
                  f"绑定 {bid} 下发拆线（原因 {reason}），确认前该路不空", bid)
        return {"binding_id": bid, "steps": steps}

    def force_release(self, binding_id: str) -> dict:
        with self.lock:
            b = one(self.conn, "SELECT * FROM bindings WHERE id=?", (binding_id,))
            if not b:
                raise NotFound(f"绑定 {binding_id} 不存在")
            if b["status"] == BINDING_RELEASED:
                return {"binding_id": binding_id, "status": b["status"],
                        "note": "已是终态"}
            if b["status"] == BINDING_FAILED:
                # 失败绑定可能因静音 NACK 留在现场：静音失败不等于已静音，
                # 重新下发静音/拆线，由新的命令回执驱动到 RELEASED
                return self._release_binding(b, reason="manual-retry-after-failure")
            return self._release_binding(b, reason="manual")

    # ------------------------------------------------------------- 设备回执
    def apply_receipt(self, command_id: str, ack: bool, note: str = "") -> dict:
        """现场只按命令身份反馈；迟到确认同样走这里。"""
        with self.lock:
            cmd = one(self.conn, "SELECT * FROM commands WHERE id=?", (command_id,))
            if not cmd:
                raise NotFound(f"命令 {command_id} 不存在")
            late = cmd["status"] in (CMD_TIMED_OUT, CMD_CONFIRMED, CMD_NACKED)
            if cmd["status"] in (CMD_CONFIRMED, CMD_NACKED):
                return {"command_id": command_id, "status": cmd["status"],
                        "duplicate": True, "late": late}
            new_status = CMD_CONFIRMED if ack else CMD_NACKED
            self.conn.execute(
                "UPDATE commands SET status=?,updated_at=? WHERE id=?",
                (new_status, time.time(), command_id))
            tag = "迟到ACK" if (ack and late) else ("迟到NACK" if late else
                  ("ACK" if ack else "NACK"))
            add_event(self.conn, "receipt",
                      f"命令 {command_id}（{cmd['stage']} {cmd['target_type']}:"
                      f"{cmd['target_id']}）收到 {tag} {note}", command_id)
            if late and cmd["status"] == CMD_TIMED_OUT:
                # 迟到回执证明通信恢复。命令依赖链可能跨绑定（抢占时静音命令归属
                # 旧绑定，新绑定的切源依赖它），因此沿依赖边做无向连通遍历，把组件内
                # 所有非终态绑定上、非永久丢失的 TIMED_OUT 命令重新纳入轮询
                with self.mock.lock:
                    lost = set(self.mock.lost)
                seen, queue = set(), [command_id]
                component = []
                while queue:
                    cur = queue.pop()
                    if cur in seen:
                        continue
                    seen.add(cur)
                    row = one(self.conn,
                              "SELECT id,binding_id,depends_on,mock_lost,status "
                              "FROM commands WHERE id=?", (cur,))
                    if row is None:
                        continue
                    component.append(row)
                    neighbors = []
                    if row["depends_on"]:
                        neighbors.append(row["depends_on"])
                    neighbors.extend(
                        d["id"] for d in all_rows(
                            self.conn,
                            "SELECT id FROM commands WHERE depends_on=?", (cur,)))
                    queue.extend(n for n in neighbors if n not in seen)
                terminal = set(r["id"] for r in all_rows(
                    self.conn,
                    "SELECT id FROM bindings WHERE status IN (?,?)",
                    (BINDING_FAILED, BINDING_RELEASED)))
                revived = 0
                for row in component:
                    if row["status"] != CMD_TIMED_OUT or row["id"] in lost \
                            or row["binding_id"] in terminal or row["mock_lost"]:
                        continue
                    self.conn.execute(
                        "UPDATE commands SET status=?,deadline=?,created_at=?,"
                        "updated_at=? WHERE id=?",
                        (CMD_PENDING,
                         time.time() + self.cmd_timeout_ms / 1000.0,
                         time.time(), time.time(), row["id"]))
                    revived += 1
                    self._recompute_binding(row["binding_id"])
                if revived:
                    add_event(self.conn, "receipt",
                              f"通信恢复：依赖组件内 {revived} 条 TIMED_OUT 命令"
                              f"（含跨绑定前置）重新等待确认", command_id)
            if not ack:
                # 前置失败：依赖它的后续命令全部 NACK
                self._fail_dependents(command_id)
            self._recompute_binding(cmd["binding_id"])
            self.conn.commit()
            return {"command_id": command_id, "status": new_status, "late": late}

    def _fail_dependents(self, command_id: str) -> None:
        """前置失败：沿 depends_on 链把所有待处理后继命令级联 NACK。"""
        queue = [command_id]
        seen = set()
        while queue:
            parent = queue.pop()
            if parent in seen:
                continue
            seen.add(parent)
            deps = all_rows(
                self.conn,
                "SELECT id FROM commands WHERE depends_on=? AND status=?",
                (parent, CMD_PENDING))
            for d in deps:
                self.conn.execute(
                    "UPDATE commands SET status=?,updated_at=? WHERE id=?",
                    (CMD_NACKED, time.time(), d["id"]))
                add_event(self.conn, "receipt",
                          f"命令 {d['id']} 因前置命令 {parent} NACK 而级联失败",
                          d["id"])
                queue.append(d["id"])

    def _recompute_binding(self, binding_id: str) -> None:
        b = one(self.conn, "SELECT * FROM bindings WHERE id=?", (binding_id,))
        if not b:
            return
        # RELEASED 是绝对终态。FAILED 绑定在重新下发拆线前维持失败态（不再被
        # 普通回执反复重判）；一旦 _release_binding 把它置回 MUTING，就由下面
        # 的 MUTING 分支驱动到 RELEASED（静音失败不能当成已静音，须靠新确认收敛）。
        if b["status"] in (BINDING_RELEASED, BINDING_FAILED):
            return
        cmds = all_rows(self.conn,
                        "SELECT rowid AS rid, * FROM commands "
                        "WHERE binding_id=? ORDER BY rowid",
                        (binding_id,))
        selects = [c for c in cmds if c["stage"] == "source_select"]
        mutes = [c for c in cmds if c["stage"] == "mute"]
        releases = [c for c in cmds if c["stage"] == "release"]

        # 拆线流程：绑定已进入 MUTING（静音/拆线命令已发出，确认前该路不空）。
        # 注意：此时历史 source_select 命令仍在表里，绝不能因迟到 select ACK 翻回 ACTIVE
        if b["status"] == BINDING_MUTING:
            # 只评估“最近一次拆线尝试”（最近一条 mute 及其后命令）。静音失败后
            # 重新拆线会留下历史 NACK 命令，不能让旧 NACK 把新一轮尝试立即判死
            if mutes:
                latest_mute = max(mutes, key=lambda c: c["rid"])
                attempt = [c for c in cmds if c["rid"] >= latest_mute["rid"]]
                attempt_mutes = [c for c in attempt if c["stage"] == "mute"]
            else:
                attempt, attempt_mutes = cmds, mutes
            if any(c["status"] == CMD_NACKED for c in attempt):
                self._set(binding_id, BINDING_FAILED,
                          "本轮拆线命令被 NACK（静音失败不等于已静音），需重新拆线")
                return
            if attempt_mutes and all(c["status"] == CMD_CONFIRMED
                                     for c in attempt_mutes):
                self._set(binding_id, BINDING_RELEASED, "静音/拆线确认完成，资源释放")
                return
            if any(c["status"] == CMD_TIMED_OUT for c in attempt_mutes):
                self._set(binding_id, BINDING_MUTING, "静音确认超时，路仍不空")
                return
            # 尚有 PENDING 静音/拆线命令，维持 MUTING 占用
            return

        if any(c["status"] == CMD_NACKED for c in cmds):
            # 回滚：对已确认的切源补发 release（仅作设备侧追踪，失败绑定不再占资源）
            for c in selects:
                if c["status"] == CMD_CONFIRMED:
                    self._new_command(binding_id, "release", c["target_type"],
                                      c["target_id"], c["expected_source"], None)
            self._set(binding_id, BINDING_FAILED,
                      "存在 NACK，切换不成立，已补发拆线回滚")
            return
        if selects and all(c["status"] == CMD_CONFIRMED for c in selects) and \
                all(c["status"] == CMD_CONFIRMED for c in mutes):
            self._set(binding_id, BINDING_ACTIVE, "中继与功放全部确认，开始放音")
            return
        if any(c["status"] == CMD_TIMED_OUT for c in cmds):
            self._set(binding_id, BINDING_CONFIRM_UNKNOWN,
                      "主控超时：资源保留，等待迟到确认，通路不变空")
            return
        self._set(binding_id, BINDING_PENDING, "等待中继/功放确认")

    def _set(self, binding_id: str, status: str, detail: str) -> None:
        old = one(self.conn, "SELECT status FROM bindings WHERE id=?", (binding_id,))
        if old and old["status"] != status:
            self.conn.execute(
                "UPDATE bindings SET status=?,detail=?,updated_at=? WHERE id=?",
                (status, detail, time.time(), binding_id))
            add_event(self.conn, "binding.status",
                      f"绑定 {binding_id} 状态 {old['status']} -> {status}（{detail}）",
                      binding_id)

    def sweep_timeouts(self) -> dict:
        """主控超时扫描：PENDING 过期 -> TIMED_OUT（只改判定，不释放资源）。"""
        with self.lock:
            expired = all_rows(
                self.conn,
                "SELECT * FROM commands WHERE status=? AND deadline<=?",
                (CMD_PENDING, time.time()))
            touched: set[str] = set()
            for c in expired:
                self.conn.execute(
                    "UPDATE commands SET status=?,updated_at=? WHERE id=?",
                    (CMD_TIMED_OUT, time.time(), c["id"]))
                add_event(self.conn, "timeout",
                          f"命令 {c['id']} 主控超时，置 TIMED_OUT；资源保留不变空",
                          c["id"])
                touched.add(c["binding_id"])
            for bid in touched:
                self._recompute_binding(bid)
            self.conn.commit()
            return {"timed_out": len(expired), "bindings_touched": sorted(touched)}

    # ------------------------------------------------------------- 模拟设备
    def mock_configure(self, auto_ack: Optional[bool] = None,
                       delay_ms: Optional[int] = None) -> dict:
        with self.mock.lock:
            if auto_ack is not None:
                self.mock.auto_ack = auto_ack
            if delay_ms is not None:
                self.mock.delay_ms = delay_ms
            return {"auto_ack": self.mock.auto_ack, "delay_ms": self.mock.delay_ms,
                    "lost": sorted(self.mock.lost), "nack_once": sorted(self.mock.nack_once)}

    def mock_mark_lost(self, command_id: str) -> dict:
        with self.mock.lock:
            self.mock.lost.add(command_id)
        add_event(self.conn, "mock", f"标记命令 {command_id} 确认丢失", command_id)
        return {"command_id": command_id, "lost": True}

    def mock_mark_nack(self, command_id: str) -> dict:
        with self.mock.lock:
            self.mock.nack_once.add(command_id)
        add_event(self.conn, "mock", f"标记命令 {command_id} 下次自动回执 NACK", command_id)
        return {"command_id": command_id, "nack_once": True}

    def auto_ack_loop(self, stop_event: threading.Event) -> None:
        """后台线程：模拟设备按命令身份、按依赖顺序、带延时地自动回执。"""
        while not stop_event.wait(0.03):
            with self.lock:
                with self.mock.lock:
                    auto, delay, lost, nack_once = (
                        self.mock.auto_ack, self.mock.delay_ms,
                        set(self.mock.lost), set(self.mock.nack_once))
                if not auto:
                    continue
                pendings = all_rows(
                    self.conn,
                    "SELECT * FROM commands WHERE status=? ORDER BY created_at",
                    (CMD_PENDING,))
                for c in pendings:
                    if c["id"] in lost:
                        continue
                    if time.time() - c["created_at"] < delay / 1000.0:
                        continue
                    if c["depends_on"]:
                        dep = one(self.conn, "SELECT status FROM commands WHERE id=?",
                                  (c["depends_on"],))
                        if not dep or dep["status"] != CMD_CONFIRMED:
                            continue  # 等前序确认；前序失败/超时由别的路径处理
                    ack = c["id"] not in nack_once
                    self.conn.execute(
                        "UPDATE commands SET status=?,updated_at=? WHERE id=?",
                        (CMD_CONFIRMED if ack else CMD_NACKED, time.time(), c["id"]))
                    if not ack:
                        with self.mock.lock:
                            self.mock.nack_once.discard(c["id"])
                        add_event(self.conn, "receipt",
                                  f"命令 {c['id']} 模拟设备 NACK", c["id"])
                        self._fail_dependents(c["id"])
                    else:
                        add_event(self.conn, "receipt",
                                  f"命令 {c['id']} 模拟设备 ACK", c["id"])
                    self._recompute_binding(c["binding_id"])
                self.conn.commit()

    # ----------------------------------------------------------------- 快照
    def state_snapshot(self) -> dict:
        with self.lock:
            def table(name: str) -> list[dict]:
                return [dict(r) for r in all_rows(self.conn, f"SELECT * FROM {name}")]
            return {
                "zones": table("zones"),
                "relays": table("relays"),
                "xtalk_groups": table("xtalk_groups"),
                "xtalk_members": table("xtalk_members"),
                "sources": table("sources"),
                "guides": table("guides"),
                "paths": table("paths"),
                "zone_sources": table("zone_sources"),
                "bindings": table("bindings"),
                "commands": table("commands"),
                "interruptions": table("interruptions"),
                "interruption_zones": table("interruption_zones"),
                "events": table("events"),
                "mock": self.mock_configure(),
            }


class BadRequest(Exception):
    status = 400


class NotFound(Exception):
    status = 404


class Conflict(Exception):
    status = 409

    def __init__(self, payload: Any = None):
        super().__init__(str(payload))
        self.payload = payload
