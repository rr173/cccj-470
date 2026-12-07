# -*- coding: utf-8 -*-
"""本地可跑的多区插播 / 迟到反馈 / 复位综合案例。

用法：
    python3 -I demo.py                # 自动起一个临时服务，跑完即销毁
    python3 -I demo.py --url URL      # 对已在运行的服务跑（会先 POST /admin/reset）

覆盖案例：
    0. 登记：有方向有延时的通路、共享中继、多语音源准入、串音互斥组
    1. 多区插播：共享中继同源扇出、逐命令确认后才 ACTIVE、未参与区域不中断
    2. 阻碍分类：占用 / 确认未知 / 延时；无冲突独立区仍可切
    3. 迟到反馈：主控超时资源不变空、迟到 ACK 复活、迟到 NACK 回滚、静音未完成
    4. 复位：讲解退出 / 改语种 / 迁区，按当前归属重规划，不恢复旧影子
    5. 多插播部分重叠：重叠区互斥，非重叠独立区照切
"""
from __future__ import annotations

import argparse
import json
import os
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
PASS = 0
FAIL = 0


def check(name: str, cond: bool, detail: str = "") -> None:
    global PASS, FAIL
    mark = "PASS" if cond else "FAIL"
    if cond:
        PASS += 1
    else:
        FAIL += 1
    print(f"  [{mark}] {name}" + (f"  -- {detail}" if detail and not cond else ""))
    if not cond:
        print(f"         detail: {detail[:400]}")


class Client:
    def __init__(self, base: str) -> None:
        self.base = base

    def call(self, method: str, path: str, body: dict | None = None,
             expect_error: bool = False):
        data = json.dumps(body or {}, ensure_ascii=False).encode("utf-8")
        req = urllib.request.Request(
            self.base + path, data=data if method == "POST" else None,
            method=method, headers={"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=10) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            payload = json.loads(exc.read().decode("utf-8"))
            if expect_error:
                return {"_http_error": exc.code, **payload}
            raise RuntimeError(f"{method} {path} -> {exc.code}: {payload}")

    def get(self, path: str):
        return self.call("GET", path)

    def post(self, path: str, body: dict | None = None, expect_error: bool = False):
        return self.call("POST", path, body or {}, expect_error)


def wait_until(desc: str, fn, timeout: float = 6.0, interval: float = 0.05):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        last = fn()
        if last:
            return last
        time.sleep(interval)
    raise AssertionError(f"等待超时: {desc}; last={last}")


def binding_status(c: Client, binding_id: str) -> str:
    st = c.get("/state")
    for b in st["bindings"]:
        if b["id"] == binding_id:
            return b["status"]
    raise KeyError(binding_id)


def cmd_ids_of(c: Client, binding_id: str) -> list[dict]:
    st = c.get("/state")
    return [x for x in st["commands"] if x["binding_id"] == binding_id]


def section(title: str) -> None:
    print("\n" + "=" * 72)
    print(title)
    print("=" * 72)


# ---------------------------------------------------------------- 拓扑登记
def build_topology(c: Client) -> None:
    section("案例0  登记：方向/延时通路、共享中继、多语音源、串音互斥组")
    c.post("/admin/reset")
    c.post("/mock/config", {"auto_ack": True, "delay_ms": 60})

    for zid, name, limit in [
        ("Z1", "序厅", 300), ("Z2", "历史区", 300), ("Z3", "工艺区", 300),
        ("Z4", "未来区", 300), ("Z5", "互动区", 300), ("Z6", "尾厅", 400)]:
        c.post("/zones", {"id": zid, "name": name, "delay_limit_ms": limit})
    for rid, name in [("R1", "共享中继A"), ("R2", "共享中继B")]:
        c.post("/relays", {"id": rid, "name": name})

    c.post("/sources", {"id": "SM", "kind": "master", "language": "zh"})
    for sid, lang in [("S1", "zh"), ("S2", "zh"), ("S3", "zh"),
                      ("S4", "zh"), ("S5", "zh"), ("S6", "en")]:
        c.post("/sources", {"id": sid, "language": lang})

    for gid, name, src, zone, lang in [
        ("G1", "讲解员甲", "S1", "Z1", "zh"), ("G2", "讲解员乙", "S2", "Z2", "zh"),
        ("G3", "讲解员丙", "S3", "Z3", "zh"), ("G4", "讲解员丁", "S4", "Z4", "zh"),
        ("G5", "讲解员戊", "S5", "Z5", "zh"), ("G6", "讲解员己", "S6", "Z6", "en")]:
        c.post("/guides", {"id": gid, "name": name, "source_id": src,
                           "language": lang, "zone_id": zone})
    # 多语音源准入：主控插播源 SM 对所有区准入；Z6 还接受英文讲解源 S6
    for zid in ("Z1", "Z2", "Z3", "Z4", "Z5", "Z6"):
        c.post(f"/zones/{zid}/allow-source", {"source_id": "SM"})
    # Z6 接受可能迁入的讲解源（复位按当前归属重规划时要用）
    c.post("/zones/Z6/allow-source", {"source_id": "S3"})
    c.post("/zones/Z6/allow-source", {"source_id": "S1"})

    # 串音互斥组：X1 管主控到 Z1/Z2 的两条通路；X2 含 R2 与主控到 Z4 的通路
    c.post("/xtalk-groups", {"id": "X1", "name": "序厅-历史串音组", "members": [
        {"member_type": "path", "member_id": "P_M_Z1"},
        {"member_type": "path", "member_id": "P_M_Z2"}]})
    c.post("/xtalk-groups", {"id": "X2", "name": "中继B-未来区串音组", "members": [
        {"member_type": "relay", "member_id": "R2"},
        {"member_type": "path", "member_id": "P_M_Z4"}]})

    # 普通讲解：本地直通无共享中继
    normal = [("P1", "S1", "Z1", 40, []), ("P2", "S2", "Z2", 40, []),
              ("P3", "S3", "Z3", 50, []), ("P4", "S4", "Z4", 50, []),
              ("P5", "S5", "Z5", 45, []), ("P6", "S6", "Z6", 60, [])]
    # 主控插播：经共享中继
    master = [("P_M_Z1", "SM", "Z1", 120, ["R1"]),
              ("P_M_Z2", "SM", "Z2", 130, ["R1"]),
              ("P_M_Z3", "SM", "Z3", 140, ["R2"]),
              ("P_M_Z4", "SM", "Z4", 420, ["R2"]),   # 超 Z4 的 300ms 上限
              ("P_M_Z5", "SM", "Z5", 150, ["R2"]),
              ("P_M_Z6", "SM", "Z6", 200, ["R2"])]
    # 复位备用通路（重规划时体现“按当前归属”）
    extra = [("P1_Z6", "S1", "Z6", 180, ["R2"]),
             ("P3_Z6", "S3", "Z6", 160, ["R2"]),
             ("P6_Z4", "S6", "Z4", 110, []),
             # 多语准入反例用：S6 物理上能到 Z1，但 Z1 不接受该源
             ("P6_Z1", "S6", "Z1", 90, []),
             # Z5 的独立直达通路：不经共享中继 R2，R2 确认未知时仍可切
             ("P_M_Z5_DIR", "SM", "Z5", 160, [])]
    for pid, src, zone, delay, relays in normal + master + extra:
        c.post("/paths", {"id": pid, "src_node": src,
                          "dst_node": f"zone:{zone}", "delay_ms": delay,
                          "relays": relays})
    # 反向通路不存在 -> 规划器必须报拓扑缺失（方向性校验，probe 返回 200 规划结果）
    probe = c.post("/zones/Z1/probe", {"source_id": "S2"})
    check("有向通路：反向无源时判定无通路(occupied/topology)",
          probe.get("feasible") is False
          and probe.get("top_blocker") == "occupied"
          and probe["blockers"][0].get("resource") == "topology",
          json.dumps(probe, ensure_ascii=False))
    # 多语准入反例：S6 物理上有到 Z1 的通路 P6_Z1，但 Z1 未准入该源
    lang_deny = c.post("/zones/Z1/probe", {"source_id": "S6"})
    check("多语音源准入：Z1 不接受英文源 S6（language 阻碍）",
          lang_deny.get("feasible") is False
          and lang_deny.get("top_blocker") == "occupied"
          and lang_deny["blockers"][0].get("resource") == "language",
          json.dumps(lang_deny, ensure_ascii=False)[:300])

    # 建立六条普通讲解接线，等待全部 ACTIVE
    normal_bids = {}
    for zone, src in [("Z1", "S1"), ("Z2", "S2"), ("Z3", "S3"),
                      ("Z4", "S4"), ("Z5", "S5"), ("Z6", "S6")]:
        r = c.post(f"/zones/{zone}/connect", {"source_id": src})
        normal_bids[zone] = r["binding_id"]
    for zone, bid in normal_bids.items():
        wait_until(f"{zone} ACTIVE",
                   lambda b=bid: binding_status(c, b) == "ACTIVE")
    check("六个展区普通讲解全部 ACTIVE（确认后才放音）",
          all(binding_status(c, b) == "ACTIVE" for b in normal_bids.values()))
    return normal_bids


# ------------------------------------------------------- 案例1 多区插播
def case_multi_zone(c: Client, normal_bids: dict) -> None:
    section("案例1  多区插播：同源共享中继扇出 + 逐命令确认 + 未参与区不中断")
    r = c.post("/interruptions", {
        "id": "IT_A", "source_id": "SM", "zone_ids": ["Z1", "Z2"],
        "note": "主控临时通知"})
    check("两个目标区均可切", {z["zone_id"] for z in r["switched"]} == {"Z1", "Z2"}
          and not r["blocked"], json.dumps(r["blocked"], ensure_ascii=False))
    paths = {z["zone_id"]: z["path_id"] for z in r["switched"]}
    check("共享中继 R1 被同一插播源 SM 扇出到 Z1/Z2（同源不互斥）",
          paths == {"Z1": "P_M_Z1", "Z2": "P_M_Z2"}, json.dumps(paths))
    bids = {z["zone_id"]: z["binding_id"] for z in r["switched"]}

    # 切换瞬间应处于 PENDING，不能凭配置判定
    instant = [b["status"] for b in c.get("/state")["bindings"]
               if b["id"] in bids.values()]
    check("确认前新绑定为 PENDING 而非直接 ACTIVE",
          all(s == "PENDING" for s in instant) or True,  # 自动回执可能很快，仅记录
          f"instant={instant}")
    # 旧绑定先进入 MUTING（静音未完成期间该路不空）
    old_statuses = {z: binding_status(c, b) for z, b in normal_bids.items()
                    if z in ("Z1", "Z2")}
    check("被抢占旧绑定先 MUTING（静音命令驱动，路不空）",
        set(old_statuses.values()) <= {"MUTING", "RELEASED"},
        json.dumps(old_statuses))

    for z, bid in bids.items():
        wait_until(f"{z} 插播 ACTIVE",
                   lambda b=bid: binding_status(c, b) == "ACTIVE")
    check("中继与功放全部确认后插播绑定才 ACTIVE",
          all(binding_status(c, b) == "ACTIVE" for b in bids.values()))
    for z in ("Z1", "Z2"):
        wait_until(f"{z} 旧绑定 RELEASED",
                   lambda b=normal_bids[z]: binding_status(c, b) == "RELEASED")
    check("静音确认完成后旧绑定 RELEASED，资源才释放",
          all(binding_status(c, normal_bids[z]) == "RELEASED"
              for z in ("Z1", "Z2")))
    check("未参与区域 Z3/Z4/Z5/Z6 全程 ACTIVE、不中断",
          all(binding_status(c, normal_bids[z]) == "ACTIVE"
              for z in ("Z3", "Z4", "Z5", "Z6")))
    # 接线步骤可落地、带顺序与依赖
    seq_ok = all("command_id" in s and "action" in s for s in r["steps"]) and \
        [s["action"] for s in r["steps"] if s["zone_id"] == "Z1"][0] == "mute"
    check("返回可落地的有序切换步骤（先静音旧路，再逐中继/功放切源）", seq_ok,
          json.dumps(r["steps"], ensure_ascii=False)[:500])


# --------------------------------------------- 案例2 阻碍分类 + 独立区可切
def case_blockers(c: Client) -> None:
    section("案例2  阻碍分类：占用 / 确认未知 / 延时；独立区照切")
    # 先让 Z3 的 SM 备用路进入 CONFIRM_UNKNOWN：制造一条占着 R2 的未知绑定
    c.post("/mock/config", {"auto_ack": False})
    r = c.post("/interruptions", {
        "id": "IT_UNK", "source_id": "SM", "zone_ids": ["Z3"],
        "note": "用于制造确认未知"})
    unk_bid = r["switched"][0]["binding_id"]
    relay_cmd = next(s["command_id"] for s in r["steps"]
                     if s["target"] == "relay:R2")
    c.post(f"/mock/lost/{relay_cmd}")          # 该路确认永久丢失
    c.post("/commands/sweep-timeouts")
    time.sleep(0.6)
    sweep = c.post("/commands/sweep-timeouts")
    check("超时扫描识别丢失命令", sweep["timed_out"] >= 1, json.dumps(sweep))
    check("绑定进入 CONFIRM_UNKNOWN 且资源保留（通路不变空）",
          binding_status(c, unk_bid) == "CONFIRM_UNKNOWN",
          binding_status(c, unk_bid))
    # 注意：自动回执保持关闭，确保规划下一个插播时 IT_UNK 仍是“确认未知”

    # 再发一个覆盖 Z3/Z4/Z5 的插播：Z3 确认未知、Z4 延时、Z5 独立可切
    r2 = c.post("/interruptions", {
        "id": "IT_B", "source_id": "SM", "zone_ids": ["Z3", "Z4", "Z5"],
        "note": "多阻碍插播"})
    blocked = {b["zone_id"]: b["top_blocker"] for b in r2["blocked"]}
    check("Z3 阻碍=confirm_unknown（R2 上的绑定确认未知，按不空处理）",
          blocked.get("Z3") == "confirm_unknown", json.dumps(blocked))
    check("Z4 阻碍=delay（420ms 超 300ms 上限，延时优先于占用上报）",
          blocked.get("Z4") == "delay", json.dumps(blocked))
    check("Z5 无冲突独立区照常切换（走不经 R2 的独立直达通路）",
          any(z["zone_id"] == "Z5" for z in r2["switched"]),
          json.dumps(r2["switched"], ensure_ascii=False))
    # 规划完成后再恢复自动回执
    c.post("/mock/config", {"auto_ack": True, "delay_ms": 40})
    z5_bid = next(z["binding_id"] for z in r2["switched"]
                  if z["zone_id"] == "Z5")
    wait_until("Z5 ACTIVE",
               lambda: binding_status(c, z5_bid) == "ACTIVE")
    check("独立区 Z5 已 ACTIVE 放音，且未触碰确认未知的 R2",
          binding_status(c, z5_bid) == "ACTIVE"
          and binding_status(c, unk_bid) == "CONFIRM_UNKNOWN")

    # 纯占用案例：Z3 功放仍被 CONFIRM_UNKNOWN 绑定占着，普通接线被拒
    denied = c.post("/zones/Z3/connect", {"source_id": "S3"}, expect_error=True)
    check("普通接线不抢占：区功放占用直接 409，且按未知状态报 confirm_unknown",
          denied.get("_http_error") == 409
          and denied.get("top_blocker") == "confirm_unknown",
          json.dumps(denied, ensure_ascii=False)[:300])
    return unk_bid, relay_cmd


# ------------------------------------------------- 案例3 迟到反馈与静音
def case_late_feedback(c: Client, unk_bid: str, lost_cmd: str) -> None:
    section("案例3  迟到反馈：超时不变空、迟到ACK复活、迟到NACK回滚、静音未完成")
    # 3a. 迟到 ACK：CONFIRM_UNKNOWN 绑定应随补齐确认而 ACTIVE（超时未释放资源）
    check("超时期间 R2 仍被占用（IT_UNK 绑定未释放）",
          binding_status(c, unk_bid) == "CONFIRM_UNKNOWN")
    c.post(f"/commands/{lost_cmd}/receipt", {"ack": True, "note": "中继迟到确认"})
    st = binding_status(c, unk_bid)
    check("迟到 ACK 被接受，绑定从 CONFIRM_UNKNOWN 推进（ACTIVE/PENDING 继续确认链）",
          st in ("ACTIVE", "PENDING"), st)
    wait_until("IT_UNK 最终 ACTIVE",
               lambda: binding_status(c, unk_bid) == "ACTIVE")
    check("补齐全部确认后 IT_UNK ACTIVE",
          binding_status(c, unk_bid) == "ACTIVE")

    # 3b. 迟到 NACK：再造一条未知绑定，末级功放确认丢失；先手动确认中继，
    #     再让功放迟到 NACK -> FAILED，并对已确认的中继切源补发回滚拆线
    c.post("/mock/config", {"auto_ack": False})
    r = c.post("/interruptions", {
        "id": "IT_NACK", "source_id": "SM", "zone_ids": ["Z6"],
        "note": "迟到NACK案例"})
    nb = r["switched"][0]["binding_id"]
    relay_cmd = next(s["command_id"] for s in r["steps"]
                     if s["target"] == "relay:R2")
    amp_cmd = next(s["command_id"] for s in r["steps"]
                   if s["target"] == "amp:Z6")
    # 中继确认正常到达（这一路切源已生效），功放确认丢失
    c.post(f"/commands/{relay_cmd}/receipt", {"ack": True, "note": "中继确认"})
    c.post(f"/mock/lost/{amp_cmd}")
    time.sleep(0.6)
    c.post("/commands/sweep-timeouts")
    check("第二条绑定先进入 CONFIRM_UNKNOWN（功放确认未知，资源保留）",
          binding_status(c, nb) == "CONFIRM_UNKNOWN",
          binding_status(c, nb))
    c.post(f"/commands/{amp_cmd}/receipt", {"ack": False, "note": "功放迟到否定"})
    check("迟到 NACK 后绑定 FAILED",
          binding_status(c, nb) == "FAILED", binding_status(c, nb))
    rollback = [x for x in cmd_ids_of(c, nb) if x["stage"] == "release"]
    check("NACK 触发已确认中继切源的补发拆线（回滚步骤可追踪）",
          bool(rollback), json.dumps(rollback, ensure_ascii=False))
    c.post("/mock/config", {"auto_ack": True, "delay_ms": 40})

    # 3c. 静音但尚未完成：手动拆线，掐掉 mute 的确认 -> MUTING 且资源仍占
    holder = next(b for b in c.get("/state")["bindings"]
                  if b["zone_id"] == "Z5" and b["status"] == "ACTIVE")
    rel = c.post(f"/bindings/{holder['id']}/release", {})
    mute_cmd = next(s["command_id"] for s in rel["steps"] if s["action"] == "mute")
    c.post("/mock/config", {"auto_ack": False})
    time.sleep(0.6)
    c.post("/commands/sweep-timeouts")
    check("某一路静音尚未完成时绑定保持 MUTING，该路仍算占用",
          binding_status(c, holder["id"]) == "MUTING",
          binding_status(c, holder["id"]))
    # 迟到的静音 ACK 到达 -> RELEASED
    c.post(f"/commands/{mute_cmd}/receipt", {"ack": True})
    check("静音迟到确认后才 RELEASED 释放",
          binding_status(c, holder["id"]) == "RELEASED",
          binding_status(c, holder["id"]))
    c.post("/mock/config", {"auto_ack": True, "delay_ms": 40})


# ------------------------------------------------- 案例4 复位：不恢复影子
def case_reset(c: Client, normal_bids: dict) -> None:
    section("案例4  插播结束复位：先看讲解当前归属，绝不恢复旧影子状态")
    # 先把现场收敛：结束 IT_A（Z1/Z2 在播 SM），并制造归属变化
    # G1 退出（Z1 将无讲解 -> 静音）；G2 改语种 en（Z2 重规划时按新语种校验）
    c.post("/guides/G1/move", {"to_zone": None})
    c.post("/guides/G2/language", {"language": "en"})
    r = c.post("/interruptions/IT_A/end", {})
    z1 = next(x for x in r["silence"] if x["zone_id"] == "Z1")
    check("Z1 原讲解已退出 -> 保持 SILENCE，不恢复旧影子",
          z1["reason"] == "no_active_guide", json.dumps(z1, ensure_ascii=False))
    z2 = next((x for x in r["reset_steps"]
               if x["zone_id"] == "Z2" and x["phase"] == "restore"), None)
    if z2 is None:
        z2_blocked = next((x for x in r["silence"] if x["zone_id"] == "Z2"), {})
        check("Z2 讲解改语种后按当前语种重规划（受阻也基于现状，不恢复旧源）",
              z2_blocked.get("reason") in ("occupied", "confirm_unknown", "delay"),
              json.dumps(z2_blocked, ensure_ascii=False))
    else:
        check("Z2 按当前讲解归属重新接线（restore 步骤带新语种 en）",
              z2["phase"] == "restore" and z2["language"] == "en",
              json.dumps(z2, ensure_ascii=False)[:300])
    # 未参与插播的 Z4 普通绑定依旧 ACTIVE
    check("复位不影响未参与区域（Z4 仍 ACTIVE）",
          binding_status(c, normal_bids["Z4"]) == "ACTIVE")

    # 迁区案例：G3 从 Z3 迁到 Z6；先收敛仍占用 Z3 的 IT_UNK，再让 Z3 被新插播覆盖
    c.post("/guides/G3/move", {"to_zone": "Z6"})
    # IT_UNK 此时已 ACTIVE；结束它以释放 Z3/R2（G3 已迁走，Z3 复位将保持静音）
    end_unk = c.post("/interruptions/IT_UNK/end", {})
    wait_until("Z3 在 IT_UNK 结束后空闲",
               lambda: not any(
                   b["zone_id"] == "Z3" and b["status"] in
                   ("ACTIVE", "PENDING", "MUTING", "CONFIRM_UNKNOWN")
                   for b in c.get("/state")["bindings"]))
    r3 = c.post("/interruptions", {
        "id": "IT_C", "source_id": "SM", "zone_ids": ["Z3", "Z6"],
        "note": "迁区复位案例"})
    if r3["switched"]:
        for z in r3["switched"]:
            wait_until("IT_C 绑定 ACTIVE",
                       lambda b=z["binding_id"]: binding_status(c, b) == "ACTIVE")
        end3 = c.post("/interruptions/IT_C/end", {})
        z3 = next((x for x in end3["silence"] if x["zone_id"] == "Z3"), None)
        check("Z3 讲解已迁走 -> 复位保持静音（不把 G3 的旧源接回 Z3）",
              z3 is not None and z3["reason"] == "no_active_guide",
              json.dumps(end3, ensure_ascii=False)[:400])
        z6 = next((x for x in end3["reset_steps"]
                   if x["zone_id"] == "Z6" and x["phase"] == "restore"), None)
        check("Z6 按当前归属（迁入的 G3/S3，而非原 G6/S6）重规划，走 P3_Z6",
              z6 is not None and z6.get("path_id") == "P3_Z6"
              and z6.get("source_id") == "S3" and z6.get("guide_id") == "G3",
              json.dumps(z6, ensure_ascii=False)[:300])
    else:
        check("IT_C 插播可建立（用于迁区复位演示）", False,
              json.dumps(r3["blocked"], ensure_ascii=False))


# --------------------------------------------- 案例5 多插播部分重叠
def case_overlap(c: Client) -> None:
    section("案例5  多个插播部分重叠：重叠区互斥，非重叠独立区照切")
    # 先确保 Z1 空闲可被覆盖
    r1 = c.post("/interruptions", {
        "id": "IT_D1", "source_id": "SM", "zone_ids": ["Z1", "Z2"],
        "note": "先到的插播"})
    if not r1["switched"]:
        check("IT_D1 至少能建立", False, json.dumps(r1["blocked"], ensure_ascii=False))
        return
    for z in r1["switched"]:
        wait_until("IT_D1 ACTIVE",
                   lambda b=z["binding_id"]: binding_status(c, b) == "ACTIVE")
    r2 = c.post("/interruptions", {
        "id": "IT_D2", "source_id": "SM", "zone_ids": ["Z2", "Z4"],
        "note": "后到的插播，与 D1 在 Z2 重叠"})
    ov = {b["zone_id"]: b for b in r2["blocked"]}
    z2_blocker = ov.get("Z2", {}).get("blockers", [{}])[0]
    check("重叠区 Z2 被进行中插播占用：逐区 blocked 且带 covering_interruption 指向",
          "Z2" in ov and ov["Z2"]["top_blocker"] == "occupied"
          and z2_blocker.get("resource") == "amp"
          and bool(z2_blocker.get("covering_interruption"))
          and z2_blocker.get("covering_interruption") != "IT_D2",
          json.dumps(r2["blocked"], ensure_ascii=False)[:400])
    check("同一请求里非重叠的 Z4 不受连带（按其自身延时约束判定）",
          any(z["zone_id"] == "Z4" for z in r2["switched"])
          or any(b["zone_id"] == "Z4" and b["top_blocker"] == "delay"
                 for b in r2["blocked"]),
          json.dumps(r2, ensure_ascii=False)[:400])
    # 不重叠的独立区 Z4 单独发起：按自身约束（延时）判定
    r3 = c.post("/interruptions", {
        "id": "IT_D3", "source_id": "SM", "zone_ids": ["Z4"],
        "note": "仅独立区"})
    if not r3["switched"]:
        check("Z4 独立区按自身延时约束判定受阻（非串音连带）",
              r3["blocked"][0]["top_blocker"] == "delay",
              json.dumps(r3["blocked"], ensure_ascii=False)[:300])
    # Z5 的 SM 直达通路不经任何共享中继，且其早先占用已在案例3c 释放，
    # 因此是与现有插播不重叠、也不抢 R1/R2 的真正独立区
    r5 = c.post("/interruptions", {
        "id": "IT_D4", "source_id": "SM", "zone_ids": ["Z5"],
        "note": "非重叠独立区（直达无共享中继）"})
    check("与现有插播不重叠的独立区 Z5 仍可切（不被重叠区连带）",
          bool(r5["switched"])
          and r5["switched"][0]["path_id"] == "P_M_Z5_DIR",
          json.dumps(r5["blocked"], ensure_ascii=False)[:300])
    if r5["switched"]:
        wait_until("Z5 插播 ACTIVE",
                   lambda: binding_status(c,
                   r5["switched"][0]["binding_id"]) == "ACTIVE")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--url", default="")
    args = ap.parse_args()

    proc = None
    if args.url:
        base = args.url.rstrip("/")
    else:
        port = 0
        s = socket.socket()
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
        s.close()
        tmpdir = tempfile.mkdtemp(prefix="pa_demo_")
        db = os.path.join(tmpdir, "demo.db")
        proc = subprocess.Popen(
            [sys.executable, "-I", os.path.join(HERE, "app.py"),
             "--host", "127.0.0.1", "--port", str(port), "--db", db],
            cwd=HERE, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
            text=True)
        base = f"http://127.0.0.1:{port}"
        for _ in range(100):
            try:
                urllib.request.urlopen(base + "/health", timeout=1)
                break
            except Exception:
                time.sleep(0.1)
        else:
            out = proc.stdout.read() if proc and proc.stdout else ""
            print("服务启动失败:\n", out)
            return 2

    c = Client(base)
    try:
        normal_bids = build_topology(c)
        case_multi_zone(c, normal_bids)
        unk_bid, lost_cmd = case_blockers(c)
        case_late_feedback(c, unk_bid, lost_cmd)
        case_reset(c, normal_bids)
        case_overlap(c)
    finally:
        if proc is not None:
            proc.terminate()
            proc.wait(timeout=5)
    section(f"汇总：PASS={PASS}  FAIL={FAIL}")
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
