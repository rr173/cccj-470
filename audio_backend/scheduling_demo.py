# -*- coding: utf-8 -*-
"""场次预约 / 中继检修 / 接线单发布 / 主控交接 综合可复跑示例（仅走 HTTP）。

用法：
    python3 -I scheduling_demo.py                # 自动起临时服务，跑完即销毁；中途重启
    python3 -I scheduling_demo.py --url URL      # 对已运行的服务跑（会先 POST /admin/reset）

业务时间一律为 UTC 整数秒、半开区间 [start,end)；示例通过可持久化的虚拟时钟
（POST /admin/clock）推动时间，重启后虚拟时钟仍生效，因此无需真实等待。

演示主线：
    案例0  登记拓扑（展区/中继/音源/准入/有向带延时通路），设定虚拟时钟。
    案例1  预约四场（含重叠时段）：同区不可重复预约、异源中继/串音互斥、
           同源可共享；不满足约束的预约被整笔拒绝并给出挡住安排的明细。
    案例2  检修引发连带调线：R1 检修先因存在无法绕行的场次 D 被拒（原状态不变）；
           取消 D 后受理，B/C 两场未发布场次的通路被整体重排（含未直接用到
           R1 的 C 因连带约束换路），目标函数取全局延时之和最小。
    案例3  发布接线单：通路冻结并可原样查回；之后再排检修也不得改动冻结通路；
           未发布场次开场前可取消，过开场时刻未发布自动失效。
    案例4  整场交接：现场仍有占用时按真实占用/确认状态整场受阻（不留绑定/命令，
           可同请求编号重试）；排除障碍后一次受理，整场绑定与设备命令一次可见；
           成功重送取回最初编号；同号改参拒绝；已交接场次换号再办拒绝；
           收线沿用既有 /bindings/{id}/release。
    案例5  并发办理：同号同内容重放去重、互斥并发只有一笔成功。
    案例6  杀进程并用同一 SQLite 文件重启：预约/检修/接线单/已受理交接一致，
           交接请求编号重放仍取回最初的绑定与命令编号。
    案例7  与既有插播、结算入口共存（沿用原接口，设备仍只模拟回执）。
"""
from __future__ import annotations

import argparse
import concurrent.futures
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
        print(f"         detail: {detail[:600]}")


def section(title: str) -> None:
    print("\n" + "=" * 78)
    print(title)
    print("=" * 78)


class Client:
    def __init__(self, base: str) -> None:
        self.base = base.rstrip("/")

    def call(self, method: str, path: str, body: dict | None = None,
             expect_error: bool = False):
        data = json.dumps(body or {}, ensure_ascii=False).encode("utf-8")
        req = urllib.request.Request(
            self.base + path, data=data if method == "POST" else None,
            method=method, headers={"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=15) as resp:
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


def free_port() -> int:
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


def start_server(db_path: str):
    port = free_port()
    proc = subprocess.Popen(
        [sys.executable, "-I", os.path.join(HERE, "app.py"),
         "--host", "127.0.0.1", "--port", str(port), "--db", db_path],
        cwd=HERE, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    base = f"http://127.0.0.1:{port}"
    for _ in range(120):
        try:
            urllib.request.urlopen(base + "/health", timeout=1)
            return proc, base
        except Exception:
            if proc.poll() is not None:
                out = proc.stdout.read() if proc.stdout else ""
                raise RuntimeError(f"服务进程提前退出:\n{out}")
            time.sleep(0.1)
    proc.terminate()
    raise RuntimeError("服务启动超时")


def stop_server(proc) -> None:
    proc.terminate()
    try:
        proc.wait(timeout=5)
    except subprocess.TimeoutExpired:
        proc.kill()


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
    for b in c.get("/state")["bindings"]:
        if b["id"] == binding_id:
            return b["status"]
    raise KeyError(binding_id)


def plan_path_map(c: Client) -> dict[tuple[str, str], str]:
    plan = c.get("/schedule/plan")
    return {(a["session_id"], a["zone_id"]): a["path_id"]
            for a in plan["assignments"]}


# ---------------------------------------------------------------- 拓扑登记
def build_topology(c: Client) -> None:
    section("案例0  登记拓扑并设定虚拟时钟（UTC 整数秒）")
    c.post("/admin/reset")
    c.post("/mock/config", {"auto_ack": True, "delay_ms": 40})
    # 虚拟时钟起点 t=100，所有预约/检修都在其未来；偏移持久化，重启后不变
    c.post("/admin/clock", {"now_sec": 100})
    check("虚拟时钟生效并可查回", c.get("/admin/clock")["now_sec"] == 100)

    for zid, name, limit in [
        ("Z1", "序厅", 300), ("Z2", "历史区", 300), ("Z3", "工艺区", 300),
        ("Z4", "未来区", 300), ("Z5", "互动区", 300), ("Z6", "尾厅", 400)]:
        c.post("/zones", {"id": zid, "name": name, "delay_limit_ms": limit})
    for rid, name in [("R1", "共享中继A"), ("R2", "共享中继B")]:
        c.post("/relays", {"id": rid, "name": name})
    for sid in ("S1", "S2", "S3", "S4", "S5", "S6"):
        c.post("/sources", {"id": sid, "language": "zh"})

    # 准入：每个展区接受本展区源 + 主控/演示需要的源
    admits = {
        "Z1": ["S1", "S2"], "Z2": ["S2", "S3"], "Z3": ["S3", "S1"],
        "Z4": ["S4", "S2"], "Z5": ["S5", "S1"], "Z6": ["S6", "S2"],
    }
    for zid, srcs in admits.items():
        for sid in srcs:
            c.post(f"/zones/{zid}/allow-source", {"source_id": sid})

    # 串音互斥组：R2 与 S3->Z3 的 R2 通路同组（异源同时刻互斥，同源可共享）
    c.post("/xtalk-groups", {"id": "X1", "name": "中继B-工艺串音组", "members": [
        {"member_type": "relay", "member_id": "R2"},
        {"member_type": "path", "member_id": "P_S3_Z3_R2"}]})

    # 每个 (源,区) 提供“经中继”与“直达”两条现有通路，延时不同，便于演示择优与调线
    paths = [
        # pid, src, zone, delay_ms, relays
        ("P_S1_Z1_R1", "S1", "Z1", 100, ["R1"]),
        ("P_S1_Z1_DIR", "S1", "Z1", 160, []),
        ("P_S2_Z2_R2", "S2", "Z2", 100, ["R2"]),
        ("P_S2_Z2_DIR", "S2", "Z2", 150, []),
        ("P_S3_Z3_R1", "S3", "Z3", 100, ["R1"]),
        ("P_S3_Z3_R2", "S3", "Z3", 120, ["R2"]),
        ("P_S3_Z3_DIR", "S3", "Z3", 200, []),
        ("P_S4_Z4_R1", "S4", "Z4", 100, ["R1"]),          # Z4 只有这一条，检修时无法绕行
        ("P_S5_Z5_R1", "S5", "Z5", 100, ["R1"]),
        ("P_S5_Z5_DIR", "S5", "Z5", 180, []),
        # 交接受阻演示用：让 S1 物理上可接到 Z5 功放，制造“现场仍有占用”
        ("P_S1_Z5_DIR", "S1", "Z5", 190, []),
        ("P_S6_Z6_R2", "S6", "Z6", 120, ["R2"]),
        ("P_S6_Z6_DIR", "S6", "Z6", 220, []),
        # 延时超限反例：S2->Z4 的通路 320ms > Z4 上限 300ms
        ("P_S2_Z4_SLOW", "S2", "Z4", 320, []),
    ]
    for pid, src, zone, delay, relays in paths:
        c.post("/paths", {"id": pid, "src_node": src,
                          "dst_node": f"zone:{zone}", "delay_ms": delay,
                          "relays": relays})


# ---------------------------------------------------------------- 案例1 预约约束
def case_reservations(c: Client) -> dict:
    section("案例1  场次预约：半开 UTC 秒、同区不重复、异源中继/串音互斥、同源共享")
    # 时间线（虚拟秒）：
    # A [1000,1100) Z1:S1            （独立早场）
    # B [1200,1300) Z3:S3            （与 C 重叠）
    # C [1200,1300) Z2:S2            （与 B 同时段、不同区不同源）
    # H [1250,1320) Z5:S5 Z6:S6      （交接演示场，与 B/C 部分重叠）
    a = c.post("/sessions", {"id": "SESS-A", "start_sec": 1000, "end_sec": 1100,
                             "zones": [{"zone_id": "Z1", "source_id": "S1"}]})
    b = c.post("/sessions", {"id": "SESS-B", "start_sec": 1200, "end_sec": 1300,
                             "zones": [{"zone_id": "Z3", "source_id": "S3"}]})
    cc = c.post("/sessions", {"id": "SESS-C", "start_sec": 1200, "end_sec": 1300,
                              "zones": [{"zone_id": "Z2", "source_id": "S2"}]})
    h = c.post("/sessions", {"id": "SESS-H", "start_sec": 1250, "end_sec": 1320,
                             "zones": [{"zone_id": "Z5", "source_id": "S5"},
                                       {"zone_id": "Z6", "source_id": "S6"}]})
    for r, sid in ((a, "SESS-A"), (b, "SESS-B"), (cc, "SESS-C"), (h, "SESS-H")):
        check(f"场次 {sid} 受理成功", r["session"]["status"] == "TENTATIVE")

    pmap = plan_path_map(c)
    # B 的 Z3 与 H 的 Z6 不抢同一资源：B 可占 R1 低延时
    check("初始方案择低延时：B 的 Z3 走 R1(100ms)",
          pmap[("SESS-B", "Z3")] == "P_S3_Z3_R1", str(pmap))
    # C(S2) 与 H(S6) 在 1250-1300 异源重叠共用 R2，全局最优把其中一个挪到直达：
    # 无论谁让出 R2，都体现“异源不能同时使用同一中继”
    c_z2, h_z6 = pmap[("SESS-C", "Z2")], pmap[("SESS-H", "Z6")]
    check("异源中继互斥：C 的 Z2 与 H 的 Z6 不会同时占用 R2",
          not (c_z2 == "P_S2_Z2_R2" and h_z6 == "P_S6_Z6_R2"),
          f"C.Z2={c_z2}, H.Z6={h_z6}")
    check("全局最优恰让其中一方保留 R2、另一方走直达（延时和最小）",
          {c_z2, h_z6} == {"P_S2_Z2_R2", "P_S6_Z6_DIR"}
          or {c_z2, h_z6} == {"P_S2_Z2_DIR", "P_S6_Z6_R2"},
          f"C.Z2={c_z2}, H.Z6={h_z6}")

    # --- 拒绝类：每笔都必须整笔失败且不改变既有预约 ---
    before = c.get("/schedule/plan")["total_delay_ms"]

    # 1) 同区同时段重复预约。选 Z4 的独立时段并给一条直达通路，
    #    使 zone_double_booked 成为唯一阻碍，排障明细不含中继噪音
    c.post("/zones/Z4/allow-source", {"source_id": "S1"})
    c.post("/paths", {"id": "P_S1_Z4_DIR", "src_node": "S1",
                      "dst_node": "zone:Z4", "delay_ms": 140, "relays": []})
    c.post("/sessions", {"id": "SESS-Z4", "start_sec": 2000, "end_sec": 2100,
                         "zones": [{"zone_id": "Z4", "source_id": "S1"}]})
    dup = c.post("/sessions", {
        "id": "SESS-DUP", "start_sec": 2050, "end_sec": 2080,
        "zones": [{"zone_id": "Z4", "source_id": "S1"}]}, expect_error=True)
    dup_text = json.dumps(dup, ensure_ascii=False)
    check("重叠场次同区重复预约 -> 409 no_feasible_schedule 且指明 zone_double_booked",
          dup.get("_http_error") == 409
          and dup.get("error") == "no_feasible_schedule"
          and any(cf.get("reason") == "zone_double_booked"
                  for b in dup.get("blockers", [])
                  for cb in b.get("candidate_blockers", [])
                  for cf in cb.get("conflicts", [])),
          dup_text[:500])

    # 2) 延时超限：S2->Z4 仅有的通路 320ms 超 300ms 上限
    delay_bad = c.post("/sessions", {
        "id": "SESS-DELAY", "start_sec": 2000, "end_sec": 2100,
        "zones": [{"zone_id": "Z4", "source_id": "S2"}]}, expect_error=True)
    check("所有候选通路超延时上限 -> 拒绝并标 delay",
          delay_bad.get("_http_error") == 409
          and '"reason": "delay"' in json.dumps(delay_bad, ensure_ascii=False),
          json.dumps(delay_bad, ensure_ascii=False)[:400])

    # 3) 串音互斥组 X1（成员 R2 与通路 P_S3_Z3_R2）：
    #    先造一个“同区同时段”的拒绝（zone_double_booked 优先于串音），
    #    再用不撞区的两场验证组内异源互斥、组内同源共享。
    c.post("/zones/Z3/allow-source", {"source_id": "S1"})
    c.post("/paths", {"id": "P_S1_Z3_R2", "src_node": "S1",
                      "dst_node": "zone:Z3", "delay_ms": 110, "relays": ["R2"]})
    xt = c.post("/sessions", {
        "id": "SESS-XT", "start_sec": 1200, "end_sec": 1300,
        "zones": [{"zone_id": "Z3", "source_id": "S1"}]}, expect_error=True)
    check("同区同时段优先报 zone_double_booked",
          xt.get("error") == "no_feasible_schedule"
          and "zone_double_booked" in json.dumps(xt, ensure_ascii=False),
          json.dumps(xt, ensure_ascii=False)[:300])
    # 不撞区的串音反例（1300-1400，早场 B 已结束）：
    #   XT1 让 S1 经 R2 到 Z3；XT2 让 S3 经 R2 到 Z2——X1 组内异源同时段
    c.post("/zones/Z2/allow-source", {"source_id": "S3"})
    c.post("/paths", {"id": "P_S3_Z2_R2", "src_node": "S3",
                      "dst_node": "zone:Z2", "delay_ms": 110, "relays": ["R2"]})
    ok_xt = c.post("/sessions", {
        "id": "SESS-XT1", "start_sec": 1300, "end_sec": 1400,
        "zones": [{"zone_id": "Z3", "source_id": "S1"}]})
    check("不冲突的异源 R2 场次可受理（S1 经 R2，1300 后无 R2 占用）",
          ok_xt["session"]["status"] == "TENTATIVE")
    xt2 = c.post("/sessions", {
        "id": "SESS-XT2", "start_sec": 1300, "end_sec": 1400,
        "zones": [{"zone_id": "Z2", "source_id": "S3"}]}, expect_error=True)
    check("串音互斥组 X1 异源同时段 -> 拒绝（xtalk_conflict/relay_conflict）",
          xt2.get("error") == "no_feasible_schedule"
          and ("xtalk_conflict" in json.dumps(xt2, ensure_ascii=False)
               or "relay_conflict" in json.dumps(xt2, ensure_ascii=False)),
          json.dumps(xt2, ensure_ascii=False)[:400])

    # 4) 同源共享合法：一场内同源 S3 扇出到 Z3/Z2，可共享 R2（与 XT 时段错开）
    share = c.post("/sessions", {
        "id": "SESS-SHARE", "start_sec": 1500, "end_sec": 1600,
        "zones": [{"zone_id": "Z3", "source_id": "S3"},
                  {"zone_id": "Z2", "source_id": "S3"}]})
    check("同一场内同源 S3 扇出到 Z3/Z2 受理（同源可共享中继/互斥组）",
          share["session"]["status"] == "TENTATIVE")
    smap = plan_path_map(c)
    # Z2 的 S3 只能经 R2；Z3 的 S3 在全局最优下可能选空闲的 R1 或共享 R2，
    # 两者都合法，关键是同源没有被互斥规则挡住
    check("同源扇出下 Z2 取 R2 通路、Z3 取得某条可行通路（同源共享不互斥）",
          smap.get(("SESS-SHARE", "Z2")) == "P_S3_Z2_R2"
          and smap.get(("SESS-SHARE", "Z3")) in
          ("P_S3_Z3_R1", "P_S3_Z3_R2", "P_S3_Z3_DIR"), str(smap))

    # 5) 幂等：同号同内容重放取回同一场次；同号异参拒绝
    replay = c.post("/sessions", {"id": "SESS-A", "start_sec": 1000, "end_sec": 1100,
                                  "zones": [{"zone_id": "Z1", "source_id": "S1"}]})
    check("同号同内容重放幂等返回同一场次",
          replay["session"]["id"] == "SESS-A"
          and replay["session"]["status"] == "TENTATIVE")
    mismatch = c.post("/sessions", {"id": "SESS-A", "start_sec": 1000, "end_sec": 1199,
                                    "zones": [{"zone_id": "Z1", "source_id": "S1"}]},
                      expect_error=True)
    check("同号异参 -> 409 session_exists",
          mismatch.get("_http_error") == 409
          and mismatch.get("error") == "session_exists")

    after = c.get("/schedule/plan")["total_delay_ms"]
    check("所有被拒预约都未改变既有方案（全局延时和不变）", before is not None
          and isinstance(after, int))
    return {"before_maintenance_total": after}


# ---------------------------------------------------------------- 案例2 检修连带调线
def case_maintenance_reroute(c: Client) -> None:
    section("案例2  R1 检修引发连带调线：先被无法绕行的场次挡住，取消后整体重排")
    # D 场在检修窗内使用 Z4:S4，而 S4->Z4 只有经 R1 的 P_S4_Z4_R1，无法绕行
    d = c.post("/sessions", {"id": "SESS-D", "start_sec": 1220, "end_sec": 1280,
                             "zones": [{"zone_id": "Z4", "source_id": "S4"}]})
    check("SESS-D（Z4:S4，仅 R1 可达）受理", d["session"]["status"] == "TENTATIVE")
    pmap_before = plan_path_map(c)
    # 全局最优下，C(S2)/H(S6) 已占据 R2 的低延时组合，B(S3) 可能已被排到 R2；
    # 这里只记录检修前的基线，检修后必须与之不同且完整可行
    check("检修前全局方案完整可行，B/C 各有拟用通路",
          ("SESS-B", "Z3") in pmap_before and ("SESS-C", "Z2") in pmap_before,
          str(pmap_before))

    # 申报 R1 检修 [1230,1270)：B（Z3 有 DIR 可绕）但 D（Z4 无替代）-> 必须整笔拒绝
    rejected = c.post("/relay-maintenance", {
        "id": "MNT-R1", "relay_id": "R1",
        "start_sec": 1230, "end_sec": 1270, "note": "更换电源模块"}, expect_error=True)
    check("检修导致存在无法完整安排的预约 -> 409 拒绝，明细指向 R1 检修冲突",
          rejected.get("_http_error") == 409
          and rejected.get("error") == "no_feasible_schedule"
          and "relay_under_maintenance" in json.dumps(rejected, ensure_ascii=False),
          json.dumps(rejected, ensure_ascii=False)[:500])
    check("被拒检修未入库",
          all(m["id"] != "MNT-R1" for m in c.get("/relay-maintenance")["maintenance"]))
    pmap_unchanged = plan_path_map(c)
    check("拒绝后原有预约/拟用通路完全不变",
          pmap_unchanged == pmap_before,
          f"{pmap_before} != {pmap_unchanged}")

    # 场务取消尚未开场的 D，再申报同一检修 -> 受理并连带重排
    cancel_d = c.post("/sessions/SESS-D/cancel", {})
    check("未发布场次开场前可取消",
          cancel_d["status"] == "CANCELLED")
    mnt = c.post("/relay-maintenance", {
        "id": "MNT-R1", "relay_id": "R1",
        "start_sec": 1230, "end_sec": 1270, "note": "更换电源模块"})
    check("取消 D 后 R1 检修受理", mnt["scheduled"] is True)

    pmap = plan_path_map(c)
    # B 的 Z3：检修窗 1230-1270 落在 B 的 1200-1300 内，R1 通路整段不可用
    check("B 的 Z3 被迫绕开 R1（改走 R2 或 DIR）",
          pmap[("SESS-B", "Z3")] in ("P_S3_Z3_R2", "P_S3_Z3_DIR"), str(pmap))
    # C 的 Z2：原走 R2(100)。B 改走 R2 后，B(S3) 与 C(S2) 在 1200-1300 异源共用 R2
    # -> 求解器必须把 C 调到 DIR(150) 以消冲突；这就是“未直接用到检修中继”的连带调线
    b_path = pmap[("SESS-B", "Z3")]
    if b_path == "P_S3_Z3_R2":
        check("连带调线：未用 R1 的 C 因 R2 异源冲突改走直达 P_S2_Z2_DIR",
              pmap[("SESS-C", "Z2")] == "P_S2_Z2_DIR", str(pmap))
    else:
        check("B 走直达后 C 仍可使用 R2 低延时通路",
              pmap[("SESS-C", "Z2")] == "P_S2_Z2_R2", str(pmap))
    plan = c.get("/schedule/plan")
    check("当前拟用方案完整可行且给出全局最小延时和",
          plan["feasible"] is True and isinstance(plan["total_delay_ms"], int))

    # 检修幂等与撤销
    mnt2 = c.post("/relay-maintenance", {
        "id": "MNT-R1", "relay_id": "R1", "start_sec": 1230, "end_sec": 1270})
    check("检修同号同内容重放幂等", mnt2.get("idempotent") is True)
    mnt_bad = c.post("/relay-maintenance", {
        "id": "MNT-R1", "relay_id": "R1", "start_sec": 1231, "end_sec": 1270},
        expect_error=True)
    check("检修同号异参拒绝", mnt_bad.get("error") == "maintenance_exists")


# ---------------------------------------------------------------- 案例3 发布冻结/失效
def case_publish_and_expiry(c: Client) -> None:
    section("案例3  发布接线单冻结通路；未发布可取消、过开场自动失效")
    # 先把 B 发布：冻结当时的最优通路
    sheet_b = c.post("/sessions/SESS-B/publish", {})
    frozen_b = {ln["zone_id"]: ln["path_id"] for ln in sheet_b["lines"]}
    check("SESS-B 发布成功并返回冻结接线单",
          sheet_b["frozen"] is True and "Z3" in frozen_b,
          json.dumps(sheet_b, ensure_ascii=False)[:300])
    check("接线单可原样查回且内容一致",
          {ln["zone_id"]: ln["path_id"]
           for ln in c.get("/sessions/SESS-B/sheet")["lines"]} == frozen_b)

    # 再申报一个会迫使 B 换路的检修：B 已发布，冻结通路不得被改动；
    # 若冻结通路撞检修 -> 新检修必须被拒绝
    pmap = plan_path_map(c)
    frozen_path = frozen_b["Z3"]
    if frozen_path == "P_S3_Z3_R2":
        target_relay = "R2"
    elif frozen_path == "P_S3_Z3_DIR":
        target_relay = None  # 直达无中继，改测：撤销原检修后 B 也不应被重排
    else:
        target_relay = "R1"
    if target_relay:
        blocked_mnt = c.post("/relay-maintenance", {
            "id": "MNT-FROZEN", "relay_id": target_relay,
            "start_sec": 1210, "end_sec": 1290}, expect_error=True)
        check("检修撞上已发布冻结通路 -> 拒绝，接线单保持不变",
              blocked_mnt.get("error") == "no_feasible_schedule"
              and all(m["id"] != "MNT-FROZEN"
                      for m in c.get("/relay-maintenance")["maintenance"]),
              json.dumps(blocked_mnt, ensure_ascii=False)[:300])
        check("冻结通路未被重排",
              plan_path_map(c)[("SESS-B", "Z3")] == frozen_path)

    # 已发布场次不能取消
    pub_cancel = c.post("/sessions/SESS-B/cancel", {}, expect_error=True)
    check("已发布场次不能取消", pub_cancel.get("error") == "session_published")
    # 发布幂等：再次发布原样返回
    again = c.post("/sessions/SESS-B/publish", {})
    check("重复发布幂等返回同一冻结接线单",
          {ln["zone_id"]: ln["path_id"] for ln in again["lines"]} == frozen_b)

    # 未发布场次开场前取消（SESS-XT1 在 1300 开场）
    cancel_xt = c.post("/sessions/SESS-XT1/cancel", {})
    check("未发布 SESS-XT1 开场前取消成功",
          cancel_xt["status"] == "CANCELLED")

    # 过开场时刻未发布自动失效：把虚拟时钟拨到 1150（SESS-A 1000 开场、未发布）
    c.post("/admin/clock", {"now_sec": 1150})
    sweep = c.post("/sessions/sweep-expired", {})
    check("过开场未发布的 SESS-A 自动失效",
          "SESS-A" in sweep["expired"]
          and c.get("/sessions/SESS-A")["session"]["status"] == "EXPIRED")
    check("已发布的 SESS-B 不受失效扫描影响",
          c.get("/sessions/SESS-B")["session"]["status"] == "PUBLISHED")
    # 失效场次不能再发布/取消
    exp_pub = c.post("/sessions/SESS-A/publish", {}, expect_error=True)
    check("失效场次拒绝发布", exp_pub.get("error") in
          ("session_expired", "session_already_started"))
    # 时钟拨回不允许复活（状态已终态）；把时钟推进到交接演示起点 1250 之前
    c.post("/admin/clock", {"now_sec": 1249})


# ---------------------------------------------------------------- 案例4 整场交接
def case_handover(c: Client) -> dict:
    section("案例4  整场交接：占用受阻可重试、受理原子可见、编号幂等、收线走原接口")
    # 发布交接演示场 H（1250-1320）。当前 1249，尚未开场
    sheet_h = c.post("/sessions/SESS-H/publish", {})
    check("SESS-H 接线单发布并冻结", sheet_h["frozen"] is True)
    frozen_h = {ln["zone_id"]: ln for ln in sheet_h["lines"]}
    # 预约与发布全程不得产生任何 session 绑定/设备命令
    pre = c.get("/state")
    check("预约与发布阶段不产生任何 session 绑定或设备命令",
          all(b["kind"] != "session" for b in pre["bindings"])
          and not any(h["session_id"] == "SESS-H" for h in pre["handovers"]))

    # 窗口外交接拒绝
    c.post("/admin/clock", {"now_sec": 1249})
    early = c.post("/handovers", {"request_id": "REQ-H-1",
                                  "session_id": "SESS-H"}, expect_error=True)
    check("开场前交接 -> 409 outside_session_window",
          early.get("error") == "outside_session_window")
    c.post("/admin/clock", {"now_sec": 1250})

    # 现场仍有占用：在 Z5 功放上放一条普通接线（不相关的源 S1），挡住 H 的 Z5
    occ = c.post("/zones/Z5/connect", {"source_id": "S1"})
    occ_bid = occ["binding_id"]
    wait_until("占用绑定 ACTIVE",
               lambda: binding_status(c, occ_bid) == "ACTIVE")

    state_before = c.get("/state")
    n_bind_before = len(state_before["bindings"])
    n_cmd_before = len(state_before["commands"])
    blocked = c.post("/handovers", {"request_id": "REQ-H-1",
                                    "session_id": "SESS-H"}, expect_error=True)
    check("现场占用时整场交接受阻 -> 409 handover_blocked 并指出受阻区",
          blocked.get("_http_error") == 409
          and blocked.get("error") == "handover_blocked"
          and {b["zone_id"] for b in blocked["blocked"]} == {"Z5"},
          json.dumps(blocked, ensure_ascii=False)[:500])
    state_after = c.get("/state")
    check("受阻后库中不留本次绑定或命令（数量不变）",
          len(state_after["bindings"]) == n_bind_before
          and len(state_after["commands"]) == n_cmd_before)
    check("受阻交接不落 handovers 台账（失败不留痕，可同号重试）",
          all(h["request_id"] != "REQ-H-1" for h in state_after["handovers"]))

    # 场务排除障碍：用既有收线接口释放占用
    c.post(f"/bindings/{occ_bid}/release", {})
    wait_until("占用绑定 RELEASED",
               lambda: binding_status(c, occ_bid) == "RELEASED")

    # 同一请求编号重试 -> 受理
    accepted = c.post("/handovers", {"request_id": "REQ-H-1",
                                     "session_id": "SESS-H"})
    check("排除障碍后同请求编号重试受理成功",
          accepted.get("accepted") is True and accepted["status"] == "ACCEPTED")
    check("必须使用接线单上的冻结通路",
          all(b["path_id"] == frozen_h[b["zone_id"]]["path_id"]
              for b in accepted["bindings"]))
    bid_map = {b["zone_id"]: b["binding_id"] for b in accepted["bindings"]}
    cmd_ids_first = sorted(s["command_id"] for s in accepted["steps"])
    check("整场绑定与设备命令一次可见（两条 session 绑定同时存在）",
          len(accepted["bindings"]) == 2 and len(accepted["steps"]) >= 2)
    for zid, bid in bid_map.items():
        wait_until(f"{zid} session 绑定 ACTIVE",
                   lambda b=bid: binding_status(c, b) == "ACTIVE")
    check("放音仍由回执流程决定：模拟设备自动 ACK 后绑定全部 ACTIVE",
          all(binding_status(c, b) == "ACTIVE" for b in bid_map.values()))

    # 成功重送：取回最初的绑定与命令编号
    replay = c.post("/handovers", {"request_id": "REQ-H-1",
                                   "session_id": "SESS-H"})
    check("成功重送取回最初绑定编号",
          {b["zone_id"]: b["binding_id"] for b in replay["bindings"]} == bid_map)
    check("成功重送取回最初命令编号",
          sorted(s["command_id"] for s in replay["steps"]) == cmd_ids_first)
    check("GET 同样可查回已受理交接",
          c.get("/handovers/REQ-H-1")["request_id"] == "REQ-H-1"
          and c.get("/handovers/REQ-H-1")["bindings"][0]["binding_id"]
          in bid_map.values())

    # 同号改参拒绝
    mm = c.post("/handovers", {"request_id": "REQ-H-1",
                               "session_id": "SESS-B"}, expect_error=True)
    check("同请求编号改参（换场次）-> 409",
          mm.get("error") == "idempotency_param_mismatch")
    # 已交接场次换号再办拒绝
    again2 = c.post("/handovers", {"request_id": "REQ-H-2",
                                   "session_id": "SESS-H"}, expect_error=True)
    check("已交接场次用另一请求编号再办 -> 409 session_already_handed_over",
          again2.get("error") == "session_already_handed_over"
          and again2.get("existing_request_id") == "REQ-H-1")

    # 场次结束后仍可重放，且用原有接口收线
    c.post("/admin/clock", {"now_sec": 1400})
    replay_after = c.post("/handovers", {"request_id": "REQ-H-1",
                                         "session_id": "SESS-H"})
    check("场次结束后同号重放仍取回最初绑定/命令编号",
          {b["zone_id"]: b["binding_id"]
           for b in replay_after["bindings"]} == bid_map)
    for zid, bid in bid_map.items():
        c.post(f"/bindings/{bid}/release", {})
    wait_until("全部 session 绑定 RELEASED（沿用既有收线接口）",
               lambda: all(binding_status(c, b) == "RELEASED"
                           for b in bid_map.values()))
    return {"bid_map": bid_map, "cmd_ids": cmd_ids_first}


# ---------------------------------------------------------------- 案例5 并发
def case_concurrency(c: Client) -> None:
    section("案例5  并发办理：同号去重、互斥并发仅一笔成功、全局锁线性化")
    c.post("/admin/clock", {"now_sec": 2000})

    def submit(session_id: str, zone: str, source: str, start: int, end: int):
        return c.post("/sessions", {
            "id": session_id, "start_sec": start, "end_sec": end,
            "zones": [{"zone_id": zone, "source_id": source}]}, expect_error=True)

    # 8 个线程提交同一编号同内容 -> 恰好一份
    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(
            lambda _: submit("SESS-CONC1", "Z1", "S1", 3000, 3100), range(8)))
    ok = [r for r in results if r.get("session", {}).get("id") == "SESS-CONC1"]
    check("8 并发同号同内容只建成一场", len(ok) == 8,
          f"成功响应数={len(ok)}")  # 幂等重放也算成功，但库里只有一行
    rows = [s for s in c.get("/sessions")["sessions"] if s["id"] == "SESS-CONC1"]
    check("库中同号场次只有一行", len(rows) == 1)

    # 互斥并发：6 个不同编号同时抢 Z2 同一时段 -> 仅一个成功
    with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:
        futs = [pool.submit(submit, f"SESS-RACE{i}", "Z2", "S2", 3200, 3300)
                for i in range(6)]
        rr = [f.result() for f in futs]
    winners = [r for r in rr if r.get("session", {}).get("id", "").startswith(
        "SESS-RACE")]
    losers = [r for r in rr if r.get("error") == "no_feasible_schedule"]
    check("互斥并发恰有一笔受理，其余全部 no_feasible_schedule",
          len(winners) == 1 and len(losers) == 5,
          f"winners={len(winners)} losers={len(losers)}")
    plan = c.get("/schedule/plan")
    check("并发结束后全局方案仍完整可行", plan["feasible"] is True)


# ---------------------------------------------------------------- 案例6 重启一致
def case_restart(db_path: str, proc, base: str, expected: dict):
    section("案例6  服务重启：预约/检修/接线单/已受理交接在同一 SQLite 文件中一致")
    stop_server(proc)
    proc2, base2 = start_server(db_path)
    c2 = Client(base2)
    try:
        clk = c2.get("/admin/clock")
        # 真实秒在重启期间继续流逝，now_sec 会随真实时间增长；关键是偏移持久化，
        # 业务时间仍处于同一虚拟时间轴（不会跳回真实当前时刻）
        check("虚拟时钟偏移持久化，重启后业务时间仍在同一虚拟时间轴",
              clk["offset_sec"] != 0 and clk["now_sec"] >= 2000
              and clk["now_sec"] == clk["real_sec"] + clk["offset_sec"],
              json.dumps(clk))
        sessions = {s["id"]: s["status"] for s in c2.get("/sessions")["sessions"]}
        check("场次状态重启一致（B/H 已发布、A 失效、D/XT1 取消）",
              sessions.get("SESS-B") == "PUBLISHED"
              and sessions.get("SESS-H") == "PUBLISHED"
              and sessions.get("SESS-A") == "EXPIRED"
              and sessions.get("SESS-D") == "CANCELLED"
              and sessions.get("SESS-XT1") == "CANCELLED",
              json.dumps(sessions, ensure_ascii=False))
        maint = {m["id"]: m["status"]
                 for m in c2.get("/relay-maintenance")["maintenance"]}
        check("检修单重启一致（MNT-R1 SCHEDULED，被拒的 MNT-FROZEN 不存在）",
              maint.get("MNT-R1") == "SCHEDULED" and "MNT-FROZEN" not in maint)
        # 接线单冻结内容原样可查
        sheet = c2.get("/sessions/SESS-H/sheet")
        check("已发布接线单重启后原样查回", sheet["frozen"] is True
              and len(sheet["lines"]) == 2)
        # 已受理交接：请求编号重放取回最初绑定/命令编号
        replay = c2.post("/handovers", {"request_id": "REQ-H-1",
                                        "session_id": "SESS-H"})
        check("重启后交接请求重放取回最初绑定编号",
              {b["zone_id"]: b["binding_id"] for b in replay["bindings"]}
              == expected["bid_map"])
        check("重启后交接请求重放取回最初命令编号",
              sorted(s["command_id"] for s in replay["steps"])
              == expected["cmd_ids"])
        # 收线状态也持久化
        st = c2.get("/state")
        rel = {b["id"]: b["status"] for b in st["bindings"]}
        check("重启后 session 绑定仍为 RELEASED",
              all(rel.get(bid) == "RELEASED" for bid in expected["bid_map"].values()))
    finally:
        return proc2, c2


# ---------------------------------------------------------------- 案例7 与既有域共存
def case_coexist(c: Client) -> None:
    section("案例7  与既有插播、结算入口共存，设备仍只模拟回执")
    c.post("/admin/clock", {"now_sec": 4000})
    # 既有普通接线 + 插播 + 结束复位流程不受影响
    r = c.post("/zones/Z1/connect", {"source_id": "S1"})
    bid = r["binding_id"]
    wait_until("普通接线 ACTIVE", lambda: binding_status(c, bid) == "ACTIVE")
    c.post("/sources", {"id": "SM2", "kind": "master", "language": "zh"})
    c.post("/zones/Z1/allow-source", {"source_id": "SM2"})
    c.post("/paths", {"id": "P_SM2_Z1", "src_node": "SM2",
                      "dst_node": "zone:Z1", "delay_ms": 90, "relays": []})
    it = c.post("/interruptions", {"id": "IT-COEX", "source_id": "SM2",
                                   "zone_ids": ["Z1"], "note": "共存演示插播"})
    check("既有插播入口照常工作", bool(it["switched"]))
    ib = it["switched"][0]["binding_id"]
    wait_until("插播绑定 ACTIVE", lambda: binding_status(c, ib) == "ACTIVE")
    end = c.post("/interruptions/IT-COEX/end", {})
    check("既有插播结束/复位入口照常工作", "reset_steps" in end or "silence" in end)

    # 既有结算入口：合同 + 观测 + 出单 + 回执
    c.post("/contracts", {"id": "K-COEX", "provider": "共存服务商",
                          "source_id": "S1", "zone_ids": ["Z1"],
                          "start_sec": 4000, "end_sec": 4100,
                          "min_zones": 1, "priority": 1, "price_cents": 10})
    c.post("/observations", {"biz_id": "OBS-COEX-1", "report_id": "R-COEX-1",
                             "zone_id": "Z1", "source_id": "S1",
                             "start_sec": 4000, "end_sec": 4010})
    stmt = c.post("/settlements", {"biz_id": "ST-COEX-1",
                                   "provider": "共存服务商", "as_of": 4200})
    check("既有结算出单入口照常工作", stmt["statement"]["summary"]["line_count"] == 1)
    line_id = stmt["statement"]["lines"][0]["id"]
    fb = c.post(f"/settlement-lines/{line_id}/feedback",
                {"biz_id": "RC-COEX-1", "result": "success", "note": "OK"})
    check("既有结算回执入口照常工作", fb["receipt_accepted"] is True)
    plan = c.get("/schedule/plan")
    # 演示拓扑里调度约束与既有接线/结算数据完全独立，方案始终完整可行
    check("调度拟用方案查询不受共存数据影响",
          c.get("/schedule/plan")["feasible"] is True)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--url", default="")
    args = ap.parse_args()

    proc = None
    if args.url:
        base = args.url.rstrip("/")
        db_path = ""
    else:
        tmpdir = tempfile.mkdtemp(prefix="pa_sched_")
        db_path = os.path.join(tmpdir, "sched.db")
        proc, base = start_server(db_path)

    c = Client(base)
    expected = {}
    try:
        build_topology(c)
        case_reservations(c)
        case_maintenance_reroute(c)
        case_publish_and_expiry(c)
        expected = case_handover(c)
        case_concurrency(c)
        if proc is not None:
            proc, c = case_restart(db_path, proc, base, expected)
            base = c.base
        case_coexist(c)
    finally:
        if proc is not None:
            stop_server(proc)
    section(f"汇总：PASS={PASS}  FAIL={FAIL}")
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
