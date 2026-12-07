# -*- coding: utf-8 -*-
"""离线分控托管：可复跑的双服务综合示例（主控 + 分控，各自独立 SQLite 库）。

用法：
    python3 -I custody_demo.py

叙事主线（与需求逐条对应）：
  0. 主控登记拓扑（托管区 + 范围外区 + 替代通路 + 串音互斥组）
  1. 授权前提：范围内设备占用 / 未决命令 / 托管重叠 / 同一分控重复接单 全部拒绝
  2. 授权成功即预留资源：授权文档落盘，即使分控离线主控也不能碰该范围
  3. 托管期主控护栏：接线/插播/复位/场次交接绕不开即 custody 阻碍，
     有替代通路仍可办理；拓扑与准入只能改范围外；预约/结算照常
  4. 分控启动（独立进程+独立库）：授权导入幂等、内容冲突/拓扑冲突拒绝
  5. 断网接线：分控只对本单通路接线/拆线/回执，沿用准入/延时/占用/串音/确认规则
  6. 确认未知（超时）与静音 NACK：封存被拒并说明受阻原因，分控继续处理到确定结果
  7. 封存交还：重复封存取原结果，封存后分控停止一切设备动作（含重启持久化）
  8. 场务经两端 HTTP 转交文件；主控校验失败拒绝且保留托管占用，原件重放取原结果
  9. 主控零命令接管：放音绑定按原编号可收线、计为现有占用，全部历史绑定/命令保留
 10. 双端重启与旧单据重送：只能查回原结果，不能改变后续托管和接线
"""
from __future__ import annotations

import json
import os
import socket
import sqlite3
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
        print(f"         detail: {detail[:500]}")


def section(title: str) -> None:
    print("\n" + "=" * 74)
    print(title)
    print("=" * 74)


class Client:
    def __init__(self, base: str, tag: str) -> None:
        self.base = base
        self.tag = tag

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
            raise RuntimeError(f"[{self.tag}] {method} {path} -> {exc.code}: {payload}")

    def get(self, path: str):
        return self.call("GET", path)

    def post(self, path: str, body: dict | None = None, expect_error: bool = False):
        return self.call("POST", path, body or {}, expect_error)


def wait_until(desc: str, fn, timeout: float = 8.0, interval: float = 0.05):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        last = fn()
        if last:
            return last
        time.sleep(interval)
    raise AssertionError(f"等待超时: {desc}; last={last}")


def binding_status(c: Client, binding_id: str) -> str:
    for b in c.get("/state")["bindings"]:
        if b["id"] == binding_id:
            return b["status"]
    raise KeyError(binding_id)


def find_binding(c: Client, zone_id: str, status: str | None = None):
    for b in c.get("/state")["bindings"]:
        if b["zone_id"] == zone_id and (status is None or b["status"] == status):
            return b
    return None


def free_port() -> int:
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


class Server:
    """一个 app.py 进程；可杀进程后用同一 SQLite 文件重启。"""

    def __init__(self, role: str, db_path: str, tag: str) -> None:
        self.role = role
        self.db_path = db_path
        self.tag = tag
        self.port = free_port()
        self.base = f"http://127.0.0.1:{self.port}"
        self.proc = None

    def start(self) -> Client:
        self.proc = subprocess.Popen(
            [sys.executable, "-I", os.path.join(HERE, "app.py"),
             "--host", "127.0.0.1", "--port", str(self.port),
             "--db", self.db_path, "--role", self.role],
            cwd=HERE, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        for _ in range(100):
            try:
                with urllib.request.urlopen(self.base + "/health", timeout=1) as r:
                    payload = json.loads(r.read().decode("utf-8"))
                    assert payload["role"] == self.role
                break
            except Exception:
                time.sleep(0.1)
        else:
            out = self.proc.stdout.read() if self.proc.stdout else ""
            raise RuntimeError(f"{self.tag} 启动失败:\n{out}")
        return Client(self.base, self.tag)

    def stop(self) -> None:
        if self.proc is not None:
            self.proc.terminate()
            self.proc.wait(timeout=5)
            self.proc = None

    def restart(self) -> Client:
        self.stop()
        return self.start()


# ---------------------------------------------------------------- 拓扑
def build_topology(m: Client) -> None:
    section("案例0  主控登记拓扑：托管区/范围外区/替代通路/串音互斥组")
    m.post("/admin/reset")
    m.post("/mock/config", {"auto_ack": True, "delay_ms": 40})
    for zid, name, limit in [
        ("Z1", "序厅", 300), ("Z2", "历史区", 300), ("Z3", "工艺区", 300),
        ("Z4", "互动区", 300), ("Z5", "尾厅", 300)]:
        m.post("/zones", {"id": zid, "name": name, "delay_limit_ms": limit})
    for rid, name in [("R1", "共享中继A"), ("R2", "共享中继B")]:
        m.post("/relays", {"id": rid, "name": name})
    for sid, kind in [("SA", "guide"), ("SB", "guide"), ("SC", "guide"),
                      ("SD", "guide"), ("SE", "guide"), ("SM", "master")]:
        m.post("/sources", {"id": sid, "kind": kind, "language": "zh"})
    for gid, src, zone in [("GA", "SA", "Z1"), ("GB", "SB", "Z2"),
                           ("GC", "SC", "Z3"), ("GD", "SD", "Z4"),
                           ("GE", "SE", "Z5")]:
        m.post("/guides", {"id": gid, "name": f"讲解员{gid}", "source_id": src,
                           "language": "zh", "zone_id": zone})
        m.post(f"/zones/{zone}/allow-source", {"source_id": src})
    for zid in ("Z1", "Z2", "Z3", "Z4", "Z5"):
        m.post(f"/zones/{zid}/allow-source", {"source_id": "SM"})
    # 多语音源准入：Z2 同时接受本区讲解员 SB 与 SA，便于演示同源经 R1 扇出
    m.post("/zones/Z2/allow-source", {"source_id": "SA"})
    # XG1：两条托管通路同组；XG2：R2 与 Z3 关联（整组随托管进范围）
    m.post("/xtalk-groups", {"id": "XG1", "name": "序厅历史串音组", "members": [
        {"member_type": "path", "member_id": "PA_Z1"},
        {"member_type": "path", "member_id": "PA_Z2"}]})
    m.post("/xtalk-groups", {"id": "XG2", "name": "中继B工艺串音组", "members": [
        {"member_type": "relay", "member_id": "R2"},
        {"member_type": "zone", "member_id": "Z3"}]})
    paths = [
        # —— 托管范围内 ——
        ("PA_Z1", "SA", "Z1", 80, ["R1"]),     # 经 R1
        ("PA_Z2", "SA", "Z2", 90, ["R1"]),     # 同源扇出共享 R1，与 PA_Z1 同 XG1
        ("PB_Z2", "SB", "Z2", 100, []),        # Z2 本地直通
        ("PC_Z3", "SC", "Z3", 70, ["R2"]),     # 经 R2（XG2）
        ("SM_Z3", "SM", "Z3", 120, ["R2"]),    # 主控到托管区 Z3 的插播路（同范围）
        # —— 范围外 / 替代 ——
        ("PC_Z3_ALT", "SC", "Z3", 200, []),    # Z3 的替代直通路（功放仍在托管范围）
        ("PD_Z4", "SD", "Z4", 60, []),         # Z4 全程不托管
        ("SM_Z4", "SM", "Z4", 110, []),        # 主控插播到 Z4
        ("PE_Z5", "SE", "Z5", 70, ["R1"]),     # 首选路踩托管中继 R1
        ("PE_Z5_ALT", "SE", "Z5", 150, [])]    # 不经过任何托管资源的替代路
    for pid, src, zone, delay, relays in paths:
        m.post("/paths", {"id": pid, "src_node": src,
                          "dst_node": f"zone:{zone}", "delay_ms": delay,
                          "relays": relays})
    check("拓扑登记完成：10 条通路、2 中继、2 串音组、5 展区",
          len(m.get("/state")["paths"]) == 10)
    # 托管开始前先发布一场落在未来托管区的场次：其接线单在发布瞬间冻结，
    # 用于验证“发布过的场次仍须按原接线单办理”（托管后交接被 custody 挡住但不换路）
    base_sec = int(time.time())
    m.post("/admin/clock", {"now_sec": base_sec})
    m.post("/sessions", {"id": "SESS-Q", "start_sec": base_sec + 600,
                         "end_sec": base_sec + 1200,
                         "zones": [{"zone_id": "Z2", "source_id": "SB"}]})
    m.post("/sessions/SESS-Q/publish")
    check("托管前已发布 SESS-Q 并冻结 Z2 接线单 PB_Z2",
          m.get("/sessions/SESS-Q/sheet")["lines"][0]["path_id"] == "PB_Z2")
    return base_sec


CUST_PATHS = ["PA_Z1", "PA_Z2", "PB_Z2", "PC_Z3"]
EXPECTED_SCOPE = {"zones": ["Z1", "Z2", "Z3"], "relays": ["R1", "R2"],
                  "paths": ["PA_Z1", "PA_Z2", "PB_Z2", "PC_Z3"],
                  "xtalk_groups": ["XG1", "XG2"]}


# ------------------------------------------------ 案例1 授权前提校验
def case_authorize_preconditions(m: Client, workdir: str) -> dict:
    section("案例1  授权前提：占用/未决命令/重叠/同分控重复接单 一律拒绝")
    # 1a. 范围内有占用绑定 → 拒绝
    r = m.post("/zones/Z1/connect", {"source_id": "SA"})
    busy_bid = r["binding_id"]
    wait_until("Z1 ACTIVE", lambda: binding_status(m, busy_bid) == "ACTIVE")
    denied = m.post("/custodies/authorize",
                    {"custody_id": "CUST-1", "sub_id": "SUB-1",
                     "paths": CUST_PATHS}, expect_error=True)
    check("范围内有未释放接线 → 409 custody_resources_busy",
          denied.get("_http_error") == 409
          and denied.get("error") == "custody_resources_busy"
          and any(b["binding_id"] == busy_bid for b in denied.get("bindings", [])),
          json.dumps(denied, ensure_ascii=False)[:300])
    m.post(f"/bindings/{busy_bid}/release")
    wait_until("Z1 RELEASED", lambda: binding_status(m, busy_bid) == "RELEASED")

    # 1b. 确认未知（超时）的绑定仍占用 → 被“设备未空闲”挡下（不空处理）
    m.post("/mock/config", {"auto_ack": False})
    r = m.post("/zones/Z2/connect", {"source_id": "SB"})
    pend_bid = r["binding_id"]
    amp_cmd = next(s["command_id"] for s in r["steps"]
                   if s["target"] == "amp:Z2")
    m.post(f"/mock/lost/{amp_cmd}")
    time.sleep(0.6)
    m.post("/commands/sweep-timeouts")
    check("制造一条 CONFIRM_UNKNOWN 绑定（确认丢失，资源不空）",
          binding_status(m, pend_bid) == "CONFIRM_UNKNOWN",
          binding_status(m, pend_bid))
    denied = m.post("/custodies/authorize",
                    {"custody_id": "CUST-1", "sub_id": "SUB-1",
                     "paths": CUST_PATHS}, expect_error=True)
    check("确认未知绑定仍占用 → 409 custody_resources_busy（超时不释放资源）",
          denied.get("_http_error") == 409
          and denied.get("error") == "custody_resources_busy"
          and any(b["binding_id"] == pend_bid
                  and b["status"] == "CONFIRM_UNKNOWN"
                  for b in denied.get("bindings", [])),
          json.dumps(denied, ensure_ascii=False)[:300])
    # 迟到 ACK 补齐后拆线收敛
    m.post(f"/commands/{amp_cmd}/receipt", {"ack": True, "note": "迟到确认"})
    m.post("/mock/config", {"auto_ack": True, "delay_ms": 40})
    wait_until("Z2 补确认后 ACTIVE",
               lambda: binding_status(m, pend_bid) == "ACTIVE")
    m.post(f"/bindings/{pend_bid}/release")
    wait_until("Z2 RELEASED", lambda: binding_status(m, pend_bid) == "RELEASED")

    # 1b'. 设备已空闲（FAILED 不占资源）但仍有未决回滚命令 → custody_commands_pending。
    #      用经托管中继 R2 的 PC_Z3：切源 NACK 后绑定 FAILED，并对已确认中继补一条
    #      release 回滚命令；让该回滚命令超时未决，即可单独命中未决命令护栏
    m.post("/mock/config", {"auto_ack": False})
    r = m.post("/zones/Z3/connect", {"source_id": "SC"})
    fail_bid = r["binding_id"]
    relay_sel = next(st["command_id"] for st in r["steps"]
                     if st["target"] == "relay:R2")
    amp_sel = next(st["command_id"] for st in r["steps"]
                   if st["target"] == "amp:Z3")
    m.post(f"/commands/{relay_sel}/receipt", {"ack": True, "note": "中继已切"})
    m.post(f"/commands/{amp_sel}/receipt", {"ack": False, "note": "功放 NACK"})
    check("功放 NACK 后绑定 FAILED（不占资源），并补发中继 release 回滚命令",
          binding_status(m, fail_bid) == "FAILED",
          binding_status(m, fail_bid))
    rollback = next(x for x in m.get("/state")["commands"]
                    if x["binding_id"] == fail_bid and x["stage"] == "release")
    m.post(f"/mock/lost/{rollback['id']}")
    time.sleep(0.6)
    m.post("/commands/sweep-timeouts")
    check("回滚 release 命令超时未决（TIMED_OUT=确认未知）",
          next(x for x in m.get("/state")["commands"]
               if x["id"] == rollback["id"])["status"] == "TIMED_OUT")
    denied = m.post("/custodies/authorize",
                    {"custody_id": "CUST-1", "sub_id": "SUB-1",
                     "paths": CUST_PATHS}, expect_error=True)
    check("设备已空闲但有未决命令 → 409 custody_commands_pending",
          denied.get("_http_error") == 409
          and denied.get("error") == "custody_commands_pending"
          and any(c["command_id"] == rollback["id"]
                  for c in denied.get("commands", [])),
          json.dumps(denied, ensure_ascii=False)[:300])
    # 迟到 ACK 让回滚命令有确定结果，未决命令清零
    m.post(f"/commands/{rollback['id']}/receipt", {"ack": True, "note": "回滚确认"})
    m.post("/mock/config", {"auto_ack": True, "delay_ms": 40})

    # 1c. 先成功授权 CUST-1，再试重叠托管与同一分控重复接单
    auth = m.post("/custodies/authorize",
                  {"custody_id": "CUST-1", "sub_id": "SUB-1",
                   "paths": CUST_PATHS})
    check("授权成功且资源范围展开正确（展区/中继/通路/串音组整组）",
          auth["status"] == "AUTHORIZED" and auth["scope"] == EXPECTED_SCOPE,
          json.dumps(auth.get("scope"), ensure_ascii=False))
    with open(os.path.join(workdir, "master_authorization.json"), "w",
              encoding="utf-8") as f:
        json.dump(auth["authorization"], f, ensure_ascii=False, indent=2)
    check("授权文档自洽并带 canonical SHA-256 摘要，已落盘待场务转交",
          len(auth["auth_hash"]) == 64
          and os.path.exists(os.path.join(workdir, "master_authorization.json")))

    overlap = m.post("/custodies/authorize",
                     {"custody_id": "CUST-2", "sub_id": "SUB-2",
                      "paths": ["PA_Z1"]}, expect_error=True)
    check("与未归还托管重叠 → 409 custody_overlap（明细到资源）",
          overlap.get("_http_error") == 409
          and overlap.get("error") == "custody_overlap"
          and overlap.get("other_custody_id") == "CUST-1"
          and "path:PA_Z1" in overlap.get("overlap", []),
          json.dumps(overlap, ensure_ascii=False)[:300])
    same_sub = m.post("/custodies/authorize",
                      {"custody_id": "CUST-3", "sub_id": "SUB-1",
                       "paths": ["PD_Z4"]}, expect_error=True)
    check("同一分控同一时刻只能接一份 → 409 sub_controller_busy",
          same_sub.get("_http_error") == 409
          and same_sub.get("error") == "sub_controller_busy"
          and same_sub.get("custody_id") == "CUST-1",
          json.dumps(same_sub, ensure_ascii=False)[:300])
    # 1d. 授权即预留：重复办理取原结果，同号改参拒绝
    replay = m.post("/custodies/authorize",
                    {"custody_id": "CUST-1", "sub_id": "SUB-1",
                     "paths": CUST_PATHS})
    check("相同授权办理重送 → 原结果（同一 auth_hash）",
          replay["auth_hash"] == auth["auth_hash"]
          and replay["scope"] == EXPECTED_SCOPE)
    conflict = m.post("/custodies/authorize",
                      {"custody_id": "CUST-1", "sub_id": "SUB-1",
                       "paths": ["PA_Z1"]}, expect_error=True)
    check("同一身份内容冲突 → 409 custody_param_mismatch",
          conflict.get("_http_error") == 409
          and conflict.get("error") == "custody_param_mismatch",
          json.dumps(conflict, ensure_ascii=False)[:200])
    return auth


# ------------------------------------------------ 案例2 托管期主控护栏
def case_master_guards(m: Client) -> None:
    section("案例2  托管期主控护栏：托管资源按 custody 占用，替代通路照常，拓扑受限")
    # 2a. 普通接线打到托管区功放 → custody 阻碍
    denied = m.post("/zones/Z1/connect", {"source_id": "SA"}, expect_error=True)
    check("主控对托管展区 Z1 接线 → 409，top_blocker=custody",
          denied.get("_http_error") == 409
          and denied.get("top_blocker") == "custody"
          and any(b.get("type") == "custody" for b in denied.get("blockers", [])),
          json.dumps(denied, ensure_ascii=False)[:300])
    # 2b. Z5 首选路 PE_Z5 踩托管中继 R1，但替代路 PE_Z5_ALT 可行 → 仍可办理
    probe = m.post("/zones/Z5/probe", {"source_id": "SE"})
    blocked_cand = next(c for c in probe["candidates"] if c["path_id"] == "PE_Z5")
    check("probe 显示首选通路 PE_Z5 被 custody 挡住（中继 R1 已预留分控）",
          any(b.get("type") == "custody" for b in blocked_cand["blockers"]),
          json.dumps(blocked_cand, ensure_ascii=False)[:300])
    r = m.post("/zones/Z5/connect", {"source_id": "SE"})
    check("有可行替代通路时主控仍可办理：自动绕到 PE_Z5_ALT",
          r["path_id"] == "PE_Z5_ALT", r.get("path_id"))
    z5_bid = r["binding_id"]
    wait_until("Z5 替代路 ACTIVE", lambda: binding_status(m, z5_bid) == "ACTIVE")
    # 2c. 范围外 Z4 完全不受影响
    r = m.post("/zones/Z4/connect", {"source_id": "SD"})
    z4_bid = r["binding_id"]
    wait_until("Z4 ACTIVE", lambda: binding_status(m, z4_bid) == "ACTIVE")
    check("托管范围外的 Z4 接线照常 ACTIVE", True)
    # 2d. 插播：托管区 Z3 逐区 blocked(custody)，范围外 Z4 照常切换
    r = m.post("/interruptions", {"id": "IT-M1", "source_id": "SM",
                                  "zone_ids": ["Z3", "Z4"], "note": "护栏插播"})
    z3 = next((b for b in r["blocked"] if b["zone_id"] == "Z3"), None)
    check("插播逐区处理：Z3 因托管 custody 受阻，不连带 Z4",
          z3 is not None and z3["top_blocker"] == "custody"
          and any(z["zone_id"] == "Z4" for z in r["switched"]),
          json.dumps(r["blocked"], ensure_ascii=False)[:300])
    # 收敛 Z4 的插播（结束复位，可能产生 restore 绑定）与原普通接线，
    # 保证后续办新托管时设备已空闲
    m.post("/interruptions/IT-M1/end")

    def z4_occupying():
        return [b for b in m.get("/state")["bindings"]
                if b["zone_id"] == "Z4" and b["status"] in
                ("ACTIVE", "PENDING", "MUTING", "CONFIRM_UNKNOWN")]

    for b in z4_occupying():
        m.post(f"/bindings/{b['id']}/release")
    wait_until("Z4 全部绑定收敛到终态（无 ACTIVE/PENDING/MUTING/CONFIRM_UNKNOWN）",
               lambda: not z4_occupying())
    # 2e. 拓扑/准入只能改范围外
    locked = m.post("/paths", {"id": "PNEW1", "src_node": "SX",
                               "dst_node": "zone:Z4", "delay_ms": 50,
                               "relays": ["R1"]}, expect_error=True)
    check("新增途经托管中继 R1 的通路 → 409 custody_resource_locked",
          locked.get("_http_error") == 409
          and locked.get("error") == "custody_resource_locked",
          json.dumps(locked, ensure_ascii=False)[:200])
    locked2 = m.post("/zones/Z1/allow-source", {"source_id": "SM"},
                     expect_error=True)
    check("变更托管展区 Z1 的准入 → 409 custody_resource_locked",
          locked2.get("_http_error") == 409
          and locked2.get("error") == "custody_resource_locked")
    ok = m.post("/paths", {"id": "PNEW2", "src_node": "SM",
                           "dst_node": "zone:Z4", "delay_ms": 90, "relays": []})
    check("范围外拓扑登记（Z4 新通路）照常办理", ok.get("id") == "PNEW2")
    # 2f. 预约与结算仍在主控办理（虚拟时钟基准在拓扑登记时已固定）
    base_sec = int(time.time())
    m.post("/admin/clock", {"now_sec": base_sec})
    sess = m.post("/sessions", {"id": "SESS-F", "start_sec": base_sec + 600,
                                "end_sec": base_sec + 900,
                                "zones": [{"zone_id": "Z5", "source_id": "SE"}]})
    planned = next(z for z in sess["session"]["zones"] if z["zone_id"] == "Z5")
    check("托管期场次预约照常，未发布场次自动绕开托管通路（拟用 PE_Z5_ALT）",
          planned["planned_path_id"] == "PE_Z5_ALT", json.dumps(planned))
    contract = m.post("/contracts", {"id": "CT-1", "provider": "声达",
                                     "source_id": "SD", "zone_ids": ["Z4"],
                                     "start_sec": 0, "end_sec": 3600,
                                     "min_zones": 1, "priority": 5,
                                     "price_cents": 100})
    check("托管期服务结算登记仍由主控办理", contract.get("registered") is True)
    # 新预约若整条需求都落在托管范围、无替代通路 → 受理被拒（有效预约必须仍可安排）
    no_alt = m.post("/sessions",
                    {"id": "SESS-BLOCKED", "start_sec": base_sec + 600,
                     "end_sec": base_sec + 900,
                     "zones": [{"zone_id": "Z1", "source_id": "SA"}]},
                    expect_error=True)
    check("托管区 Z1 无替代通路的新预约 → 409 no_feasible_schedule（原数据不变）",
          no_alt.get("_http_error") == 409
          and no_alt.get("error") == "no_feasible_schedule",
          json.dumps(no_alt, ensure_ascii=False)[:200])
    # 2g. 托管前发布的 SESS-Q：冻结通路落在托管范围，交接按 custody 受阻，不换路
    sheet = m.get("/sessions/SESS-Q/sheet")
    frozen = sheet["lines"][0]["path_id"]
    check("已发布场次冻结原接线单通路 PB_Z2（发布后不因托管改单）",
          frozen == "PB_Z2", json.dumps(sheet)[:200])
    # 推进到交接窗口内再发起现场交接
    m.post("/admin/clock", {"now_sec": base_sec + 700})
    hv = m.post("/handovers", {"request_id": "HV-1",
                               "session_id": "SESS-Q"}, expect_error=True)
    check("托管期场次现场交接 → handover_blocked（冻结通路 custody，不留痕）",
          hv.get("_http_error") == 409 and hv.get("error") == "handover_blocked"
          and hv["blocked"][0]["top_blocker"] == "custody",
          json.dumps(hv, ensure_ascii=False)[:300])
    # 同号重试在托管归还后应能成功：验证受阻请求不留痕、编号可复用（案例7后验证）


# ------------------------------------------------ 案例3 分控导入
def case_sub_import(s: Client, sub_server: Server, auth: dict) -> None:
    section("案例3  分控启动独立服务：授权导入幂等、内容冲突与本地拓扑冲突拒绝")
    s.post("/admin/reset")
    # 3a. 本地预置同编号但内容不同的拓扑（模拟分控库残留脏数据）
    with sqlite3.connect(sub_server.db_path) as raw:
        raw.execute(
            "INSERT INTO zones(id,name,delay_limit_ms,created_at) "
            "VALUES('Z1','被污染的旧序厅',99,0)")
        raw.commit()
    bad = s.post("/sub/custodies/import",
                 {"authorization": auth["authorization"]}, expect_error=True)
    check("授权拓扑与分控本地同编号数据冲突 → 409 custody_topology_conflict",
          bad.get("_http_error") == 409
          and bad.get("error") == "custody_topology_conflict"
          and bad.get("resource_id") == "Z1",
          json.dumps(bad, ensure_ascii=False)[:200])
    s.post("/admin/reset")
    # 3b. 正常导入
    imp = s.post("/sub/custodies/import", {"authorization": auth["authorization"]})
    check("授权导入成功，状态 IMPORTED，范围与主控一致",
          imp["status"] == "IMPORTED" and imp["scope"] == EXPECTED_SCOPE
          and imp["auth_hash"] == auth["auth_hash"],
          json.dumps(imp, ensure_ascii=False)[:200])
    check("分控库已获得托管所需拓扑（展区/中继/通路/串音组/准入/讲解归属）",
          {z["id"] for z in s.get("/state")["zones"]} == {"Z1", "Z2", "Z3"}
          and {p["id"] for p in s.get("/state")["paths"]} == set(CUST_PATHS))
    # 3c. 重复导入取原结果；同身份内容冲突拒绝；一分控同时刻只接一份
    again = s.post("/sub/custodies/import", {"authorization": auth["authorization"]})
    check("授权导入重复办理 → 原结果（同 auth_hash）",
          again["auth_hash"] == auth["auth_hash"] and again["status"] == "IMPORTED")
    tampered = json.loads(json.dumps(auth["authorization"]))
    tampered["scope"]["zones"] = ["Z1", "Z2", "Z3", "Z9"]
    bad2 = s.post("/sub/custodies/import",
                  {"authorization": tampered}, expect_error=True)
    check("同一托管编号内容冲突的授权 → 409 custody_content_conflict",
          bad2.get("_http_error") == 409
          and bad2.get("error") == "custody_content_conflict",
          json.dumps(bad2, ensure_ascii=False)[:200])
    other = json.loads(json.dumps(auth["authorization"]))
    other["custody_id"] = "CUST-9"
    busy = s.post("/sub/custodies/import", {"authorization": other},
                  expect_error=True)
    check("本分控已有托管时再导入第二份 → 409 sub_controller_busy",
          busy.get("_http_error") == 409
          and busy.get("error") == "sub_controller_busy"
          and busy.get("active_custody_id") == "CUST-1",
          json.dumps(busy, ensure_ascii=False)[:200])
    # 3d. 范围外操作一律拒绝
    out = s.post("/sub/zones/Z4/connect", {"source_id": "SD"}, expect_error=True)
    check("分控对接管范围外展区 Z4 接线 → 409 custody_out_of_scope",
          out.get("_http_error") == 409
          and out.get("error") == "custody_out_of_scope",
          json.dumps(out, ensure_ascii=False)[:200])


# ------------------------------------------------ 案例4/5 断网接线与回执
def case_sub_offline_ops(s: Client) -> dict:
    section("案例4  断网托管：分控按既有规则接线/拆线/处理模拟设备回执")
    s.post("/mock/config", {"auto_ack": True, "delay_ms": 40})
    # 4a. 正常接线：Z1 经 R1（PA_Z1），确认后才 ACTIVE
    r = s.post("/sub/zones/Z1/connect", {"source_id": "SA"})
    b1 = r["binding_id"]
    check("分控接线落在托管通路 PA_Z1，返回可落地命令链",
          r["path_id"] == "PA_Z1" and r["custody_id"] == "CUST-1"
          and [st["action"] for st in r["steps"]][-1] == "source_select")
    wait_until("分控 B1 ACTIVE（模拟设备 ACK 驱动）",
               lambda: binding_status(s, b1) == "ACTIVE")
    # 4b. 同源扇出合法 / 异源串音互斥：SA 再接 Z2 走 PA_Z2 共享 R1
    r = s.post("/sub/zones/Z2/connect", {"source_id": "SA"})
    b_fan = r["binding_id"]
    check("同源 SA 经 R1 扇出到 Z2（PA_Z2），共享中继与 XG1 均合法",
          r["path_id"] == "PA_Z2")
    wait_until("扇出绑定 ACTIVE", lambda: binding_status(s, b_fan) == "ACTIVE")
    s.post(f"/sub/bindings/{b_fan}/release")
    wait_until("扇出绑定拆线 RELEASED",
               lambda: binding_status(s, b_fan) == "RELEASED")
    # 异源 SB 接 Z2：PA_Z2 与 Z1 的 SA 占用撞 XG1 → 串音阻碍；本地 PB_Z2 直通可行
    r = s.post("/sub/zones/Z2/connect", {"source_id": "SB"})
    b2 = r["binding_id"]
    check("异源接 Z2 自动选用不踩串音组的本地直通 PB_Z2",
          r["path_id"] == "PB_Z2", r.get("path_id"))
    wait_until("B2 ACTIVE", lambda: binding_status(s, b2) == "ACTIVE")
    # 4c. 拆线：确认前路不空，确认后 RELEASED
    rel = s.post(f"/sub/bindings/{b2}/release")
    check("拆线先下发 mute/release 命令链，绑定进入 MUTING（路不空）",
          any(st["action"] == "mute" for st in rel["steps"]))
    wait_until("B2 RELEASED", lambda: binding_status(s, b2) == "RELEASED")
    # 4d. 回执按命令身份：非本托管命令/不存在命令拒绝
    fake = s.post("/sub/commands/cmd_nonexistent/receipt",
                  {"ack": True}, expect_error=True)
    check("分控按命令身份回执：不存在命令 → 404",
          fake.get("_http_error") == 404)

    section("案例5  确认未知与静音失败：封存受阻须说明原因，分控继续处理")
    # 5a. 超时=确认未知：Z3 接线丢失中继确认
    s.post("/mock/config", {"auto_ack": False})
    r = s.post("/sub/zones/Z3/connect", {"source_id": "SC"})
    b3 = r["binding_id"]
    relay_cmd = next(st["command_id"] for st in r["steps"]
                     if st["target"] == "relay:R2")
    s.post(f"/mock/lost/{relay_cmd}")
    time.sleep(0.6)
    s.post("/commands/sweep-timeouts")
    check("命令超时后绑定 CONFIRM_UNKNOWN，资源保留不空",
          binding_status(s, b3) == "CONFIRM_UNKNOWN",
          binding_status(s, b3))
    blocked_seal = s.post("/sub/custodies/seal-handback",
                          {"custody_id": "CUST-1"}, expect_error=True)
    reasons = {x["reason"] for x in blocked_seal.get("blocked", [])}
    check("存在未决命令/未settle绑定 → 封存拒绝并说明 command_undecided、"
          "binding_not_settled",
          blocked_seal.get("_http_error") == 409
          and blocked_seal.get("error") == "handback_not_ready"
          and {"command_undecided", "binding_not_settled"} <= reasons,
          json.dumps(blocked_seal, ensure_ascii=False)[:400])
    # 迟到 ACK 补齐 → ACTIVE → 拆线收敛
    s.post(f"/sub/commands/{relay_cmd}/receipt", {"ack": True, "note": "中继迟到ACK"})
    s.post("/mock/config", {"auto_ack": True, "delay_ms": 30})
    wait_until("B3 迟到确认后 ACTIVE", lambda: binding_status(s, b3) == "ACTIVE")
    s.post(f"/sub/bindings/{b3}/release")
    wait_until("B3 RELEASED", lambda: binding_status(s, b3) == "RELEASED")

    # 5b. 静音失败不能当成已静音：制造 mute NACK → FAILED → 封存拒绝 → 重拆成功
    r = s.post("/sub/zones/Z2/connect", {"source_id": "SB"})
    b4 = r["binding_id"]
    wait_until("B4 ACTIVE", lambda: binding_status(s, b4) == "ACTIVE")
    s.post("/mock/config", {"auto_ack": False})
    rel = s.post(f"/sub/bindings/{b4}/release")
    mute_cmd = next(st["command_id"] for st in rel["steps"]
                    if st["action"] == "mute")
    s.post(f"/mock/nack/{mute_cmd}")
    s.post(f"/sub/commands/{mute_cmd}/receipt", {"ack": False, "note": "静音失败"})
    check("静音 NACK 后绑定 FAILED（静音失败不等于已静音，路仍不空）",
          binding_status(s, b4) == "FAILED", binding_status(s, b4))
    blocked_seal2 = s.post("/sub/custodies/seal-handback",
                           {"custody_id": "CUST-1"}, expect_error=True)
    check("封存拒绝并指明 teardown_not_confirmed（受阻原因可追溯到 NACK 命令）",
          blocked_seal2.get("error") == "handback_not_ready"
          and any(x["reason"] == "teardown_not_confirmed"
                  and mute_cmd in x.get("nacked_commands", [])
                  for x in blocked_seal2.get("blocked", [])),
          json.dumps(blocked_seal2, ensure_ascii=False)[:400])
    # 分控继续处理：对 FAILED 绑定重新拆线，新命令确认后 RELEASED
    s.post("/mock/config", {"auto_ack": True, "delay_ms": 30})
    retry = s.post(f"/sub/bindings/{b4}/release")
    check("FAILED 绑定可重新下发静音/拆线（不把静音失败当已静音）",
          any(st["action"] == "mute" for st in retry["steps"]))
    wait_until("B4 重拆确认后 RELEASED",
               lambda: binding_status(s, b4) == "RELEASED")
    return {"b1": b1, "b_fan": b_fan, "b2": b2, "b3": b3, "b4": b4}


# ------------------------------------------------ 案例6 封存与重启
def case_seal_and_restart(s: Client, sub_server: Server, ids: dict,
                          workdir: str) -> dict:
    section("案例6  封存交还：零未决命令、只留放音/空闲；封存后停止设备动作")
    # 现场终态：B1 确认在放音（Z1），其余全部确认空闲
    statuses = {k: binding_status(s, bid) for k, bid in ids.items()}
    check("封存前现场：仅 B1 ACTIVE 在放音，其余均 RELEASED 确认空闲",
          statuses == {"b1": "ACTIVE", "b_fan": "RELEASED", "b2": "RELEASED",
                       "b3": "RELEASED", "b4": "RELEASED"}, json.dumps(statuses))
    sealed = s.post("/sub/custodies/seal-handback", {"custody_id": "CUST-1"})
    check("封存成功：状态 SEALED，摘要含全部绑定/命令（含已拆线与历史 NACK）",
          sealed["status"] == "SEALED" and len(sealed["handback_hash"]) == 64
          and sealed["summary"]["active"] == [ids["b1"]]
          and len(sealed["summary"]["released"]) == 4,
          json.dumps(sealed["summary"], ensure_ascii=False))
    hb = sealed["handback"]
    check("交还记录保留分控期间全部命令及结果（含 FAILED 绑定上的静音 NACK 历史）",
          any(c["status"] == "NACKED" and c["stage"] == "mute"
              for c in hb["commands"]))
    with open(os.path.join(workdir, "sub_handback.json"), "w",
              encoding="utf-8") as f:
        json.dump(hb, f, ensure_ascii=False, indent=2)
    # 封存后停止设备动作：任何托管操作都被拒绝
    noop = s.post("/sub/zones/Z1/connect", {"source_id": "SA"}, expect_error=True)
    check("封存后分控不能再接线（no_active_custody），设备动作完全停止",
          noop.get("_http_error") == 409
          and noop.get("error") == "no_active_custody",
          json.dumps(noop, ensure_ascii=False)[:200])
    # 重复封存/查回取原结果
    again = s.post("/sub/custodies/seal-handback", {"custody_id": "CUST-1"})
    check("重复封存办理 → 原交还记录（同一 handback_hash）",
          again["handback_hash"] == sealed["handback_hash"])
    got = s.get("/sub/custodies/CUST-1/handback")
    check("交还记录可按托管编号查回", got["handback_hash"] == sealed["handback_hash"])
    # 分控进程重启：同库持久化，封存结果与现场状态都还在
    s2 = sub_server.restart()
    got2 = s2.get("/sub/custodies/CUST-1/handback")
    check("分控重启后封存记录仍可查回（幂等台账持久化）",
          got2["handback_hash"] == sealed["handback_hash"])
    still = s2.post("/sub/custodies/seal-handback", {"custody_id": "CUST-1"})
    check("分控重启后重复封存仍取原结果",
          still["handback_hash"] == sealed["handback_hash"])
    check("分控重启后 B1 仍是 ACTIVE（现场状态随 SQLite 持久化）",
          binding_status(s2, ids["b1"]) == "ACTIVE")
    return hb, sealed["handback_hash"]


# ------------------------------------------------ 案例7 主控接收交还
def case_master_receive(m: Client, hb: dict, hhash: str, ids: dict,
                        workdir: str) -> None:
    section("案例7  主控接收交还：校验失败保留占用，原件零命令接管，放音绑定可收线")
    # 7a. 摘要不符（传输被改动）→ 拒绝，托管占用保留
    bad_hash = m.post("/custodies/receive-handback",
                      {"handback": hb, "handback_hash": "0" * 64},
                      expect_error=True)
    check("随附摘要与记录实算摘要不一致 → 409 custody_content_conflict",
          bad_hash.get("_http_error") == 409
          and bad_hash.get("error") == "custody_content_conflict",
          json.dumps(bad_hash, ensure_ascii=False)[:200])
    # 7b. 内容不完整（把一条命令改成未决）→ handback_invalid，逐项问题明细
    mutated = json.loads(json.dumps(hb))
    mutated["commands"][0]["status"] = "PENDING"
    invalid = m.post("/custodies/receive-handback",
                     {"handback": mutated}, expect_error=True)
    check("交还不完整（存在未决命令）→ 409 handback_invalid 且主控未接管",
          invalid.get("_http_error") == 409
          and invalid.get("error") == "handback_invalid"
          and any(p["reason"] == "command_undecided"
                  for p in invalid.get("problems", [])),
          json.dumps(invalid, ensure_ascii=False)[:300])
    custody_row = m.get("/custodies/CUST-1")
    check("交还未完整接收时主控仍保留托管占用（状态仍 AUTHORIZED、护栏仍在）",
          custody_row["status"] == "AUTHORIZED")
    still_locked = m.post("/zones/Z1/connect", {"source_id": "SA"},
                          expect_error=True)
    check("占用保留期间 Z1 仍按 custody 挡下主控接线",
          still_locked.get("top_blocker") == "custody")

    # 7c. 正式接收（从场务转交的文件读入，模拟人工 HTTP 转交）
    with open(os.path.join(workdir, "sub_handback.json"), encoding="utf-8") as f:
        file_hb = json.load(f)
    recv = m.post("/custodies/receive-handback", {"handback": file_hb})
    check("接收成功：RETURNED，导入全部绑定/命令/事件，接收本身零条设备命令",
          recv["status"] == "RETURNED"
          and recv["imported"]["device_commands_issued"] == 0
          and recv["imported"]["bindings"] == 5
          and recv["active_bindings"] == [ids["b1"]]
          and set(recv["released_bindings"]) == {ids["b_fan"], ids["b2"],
                                                 ids["b3"], ids["b4"]},
          json.dumps(recv, ensure_ascii=False)[:400])
    # 7d. 接管后现场：放音绑定计为现有占用，原绑定编号直接收线
    held = find_binding(m, "Z1", "ACTIVE")
    check("分控放音绑定按原编号出现在主控库并保持 ACTIVE（继续播放不中断）",
          held is not None and held["id"] == ids["b1"]
          and held["custody_id"] == "CUST-1")
    deny = m.post("/zones/Z1/connect", {"source_id": "SA"}, expect_error=True)
    check("后续接线把放音绑定计为现有占用 → 409 occupied（不再是 custody）",
          deny.get("_http_error") == 409
          and deny.get("top_blocker") == "occupied",
          json.dumps(deny, ensure_ascii=False)[:200])
    rel = m.post(f"/bindings/{ids['b1']}/release")
    check("值班员按原绑定编号直接收线（沿用既有拆线接口与命令状态机）",
          rel["binding_id"] == ids["b1"])
    wait_until("原放音绑定 RELEASED",
               lambda: binding_status(m, ids["b1"]) == "RELEASED")
    # 7e. 全部历史保留：已拆线绑定与全部命令（含 NACK）均可在主控库查回
    state = m.get("/state")
    imported_bids = {b["id"] for b in state["bindings"]
                     if b.get("custody_id") == "CUST-1"}
    check("主控保留分控期间全部绑定（含已拆线的 5 条）",
          imported_bids == set(ids.values()))
    check("主控保留分控期间全部命令及结果（含历史静音 NACK）",
          any(c["status"] == "NACKED" and c["stage"] == "mute"
              for c in state["commands"]
              if c["binding_id"] in imported_bids))
    # 7f. 护栏解除：托管资源回归主控
    r = m.post("/zones/Z1/connect", {"source_id": "SA"})
    wait_until("护栏解除后 Z1 可重新接线 ACTIVE",
               lambda: binding_status(m, r["binding_id"]) == "ACTIVE")
    check("托管归还后资源释放，主控恢复对 Z1 的接线", True)
    m.post(f"/bindings/{r['binding_id']}/release")
    wait_until("新接线收线",
               lambda: binding_status(m, r["binding_id"]) == "RELEASED")
    # 7g. 同号原件重放取原结果；旧授权重送不改变现状
    replay = m.post("/custodies/receive-handback", {"handback": file_hb})
    check("交还原件重送 → 查回原接收结果（不重复导入、不产生命令）",
          replay["status"] == "RETURNED"
          and replay["handback_hash"] == recv["handback_hash"]
          and replay["imported"]["device_commands_issued"] == 0)
    old_auth = m.post("/custodies/authorize",
                      {"custody_id": "CUST-1", "sub_id": "SUB-1",
                       "paths": CUST_PATHS})
    check("旧授权重送只能查回原结果，不能改变后续托管（仍 RETURNED）",
          old_auth["status"] == "AUTHORIZED"
          and m.get("/custodies/CUST-1")["status"] == "RETURNED")


# ------------------------------------------------ 案例8 主控重启与后续托管
def case_restart_and_new_custody(m: Client, master_server: Server,
                                 hb: dict, hhash: str, workdir: str) -> None:
    section("案例8  主控重启持久化：旧单据查回原结果，不影响后续新托管")
    m2 = master_server.restart()
    row = m2.get("/custodies/CUST-1")
    check("重启后托管单、范围、交还记录均持久化（RETURNED 可查）",
          row["status"] == "RETURNED" and row["handback_hash"] == hhash
          and row["scope"] == EXPECTED_SCOPE)
    replay = m2.post("/custodies/receive-handback", {"handback": hb})
    check("重启后旧交还重送仍取回原结果",
          replay["status"] == "RETURNED"
          and replay["handback_hash"] == hhash)
    # 旧托管已归还：资源释放，同一份分控可以接新托管（独立身份）
    auth2 = m2.post("/custodies/authorize",
                    {"custody_id": "CUST-4", "sub_id": "SUB-1",
                     "paths": ["PD_Z4"]})
    check("归还后可办理全新身份托管 CUST-4（同一分控再次接单）",
          auth2["status"] == "AUTHORIZED"
          and auth2["scope"] == {"zones": ["Z4"], "relays": [],
                                 "paths": ["PD_Z4"], "xtalk_groups": []},
          json.dumps(auth2.get("scope"), ensure_ascii=False))
    guard = m2.post("/zones/Z4/connect", {"source_id": "SD"}, expect_error=True)
    check("新托管护栏即刻生效（Z4 被 custody 挡住）",
          guard.get("top_blocker") == "custody")
    # 新托管也支持完整闭环：直接构造一份全空闲的封存记录走接收（演示幂等与隔离）
    sub4_scope = auth2["scope"]
    handback4 = {
        "type": "custody_handback", "custody_id": "CUST-4",
        "sub_id": "SUB-1", "auth_hash": auth2["auth_hash"],
        "sealed_at": time.time(), "scope": sub4_scope,
        "bindings": [], "commands": [], "events": [],
        "field_state": {"active": [], "released": [], "failed": []}}
    recv4 = m2.post("/custodies/receive-handback", {"handback": handback4})
    check("零操作托管（现场全程空闲）也可正常封存接收，归还后护栏解除",
          recv4["status"] == "RETURNED"
          and recv4["imported"]["device_commands_issued"] == 0)
    r = m2.post("/zones/Z4/connect", {"source_id": "SD"})
    wait_until("Z4 恢复接线 ACTIVE",
               lambda: binding_status(m2, r["binding_id"]) == "ACTIVE")
    check("两份托管身份彼此独立、编号与历史互不串改",
          [c["id"] for c in m2.get("/custodies")["custodies"]]
          == ["CUST-1", "CUST-4"])
    m2.post(f"/bindings/{r['binding_id']}/release")
    wait_until("Z4 收线", lambda: binding_status(m2, r["binding_id"]) == "RELEASED")


def main() -> int:
    workdir = tempfile.mkdtemp(prefix="pa_custody_")
    master_db = os.path.join(workdir, "master.db")
    sub_db = os.path.join(workdir, "sub.db")
    master_server = Server("master", master_db, "主控")
    sub_server = Server("sub", sub_db, "分控")
    m = master_server.start()
    s = sub_server.start()
    print(f"工作目录（授权/交还文件落盘处）：{workdir}")
    try:
        build_topology(m)
        auth = case_authorize_preconditions(m, workdir)
        case_master_guards(m)
        case_sub_import(s, sub_server, auth)
        ids = case_sub_offline_ops(s)
        hb, hhash = case_seal_and_restart(s, sub_server, ids, workdir)
        case_master_receive(m, hb, hhash, ids, workdir)
        case_restart_and_new_custody(m, master_server, hb, hhash, workdir)
    finally:
        master_server.stop()
        sub_server.stop()
    section(f"离线分控托管示例汇总：PASS={PASS}  FAIL={FAIL}")
    print(f"授权文档：{os.path.join(workdir, 'master_authorization.json')}")
    print(f"交还记录：{os.path.join(workdir, 'sub_handback.json')}")
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
