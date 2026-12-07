# -*- coding: utf-8 -*-
"""服务结算可复跑综合示例（Python + SQLite，零第三方依赖，仅走 HTTP）。

用法：
    python3 -I billing_demo.py                # 自动起临时服务；演示中途重启同一库
    python3 -I billing_demo.py --url URL      # 对已运行的服务跑（先 POST /admin/reset）

演示主线（时间均为整数秒、半开区间）：
    案例0  沿用现有 /zones、/sources 接口登记展区与音源；结算完全由现场观测驱动，
           不读取接线/命令状态（“命令已确认或已发出均不能替代现场观测”）。
    案例A  合同 CA（高优先级、门槛3区、单价100）与 CB（低优先级、门槛2区、单价50）
           竞争 Z1/Z2/Z3 的同源 SX 观测。更正报告 R3 把 [0,3) 补长为 [0,6) 后，
           CA 由 3 达标秒变 6 秒（300->600 分），CB 由 3 秒补达标变 0（150->0），
           应计在合同之间转移；更正前已发出的 ST-A0/ST-B0 行冻结旧金额与旧修订，
           随后用成功/失败回执处理旧行，再出调整单（含 -150 分追回行）。
    案例B  高优先合同 CH 门槛 3 区，撤销 Z5 观测后 CH 失去门槛、释放全部展区，
           低优先 CL 立即补达标（级联重判）。
    案例C  截止时刻尚未结束的高优先合同 CO（[0,10)，as_of=4）仍占位 Z7，
           已结束合同 CE（[0,4)）因此 0 应计；as_of 早于合同结束则拒出单。
    案例D  Z9 同秒被两份报告指向不同源 SX/SY：冲突，该区该秒不给任何合同计费。
    案例E  并发提交观测：同业务编号同内容只落一份；同区同秒同源 8 报告算一个展区。
    案例F  重启进程、沿用同一 SQLite 文件：结算单/行/回执全部可查，重启后完成回执，
           最终各合同 最新应计 == 已成功结算净额，再出单零新行。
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
        print(f"         detail: {detail[:500]}")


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
        proc.wait(timeout=5)


def wait_until(desc: str, fn, timeout: float = 8.0, interval: float = 0.1):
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


# ---------------------------------------------------------------- 案例0 目录
def setup_catalog(c: Client) -> None:
    section("案例0  沿用现有展区/音源登记接口（结算不依赖接线与设备回执）")
    c.post("/admin/reset")
    for zid, name in [
        ("Z1", "序厅A"), ("Z2", "序厅B"), ("Z3", "序厅C"),
        ("Z4", "工艺A"), ("Z5", "工艺B"), ("Z6", "工艺C"),
        ("Z7", "互动A"), ("Z8", "互动B"), ("Z9", "冲突厅"), ("ZC", "并发厅"),
    ]:
        c.post("/zones", {"id": zid, "name": name, "delay_limit_ms": 300})
    c.post("/sources", {"id": "SX", "kind": "master", "language": "zh"})
    c.post("/sources", {"id": "SY", "kind": "master", "language": "zh"})
    c.post("/sources", {"id": "SCONC", "kind": "guide", "language": "zh"})
    check("展区/音源通过既有接口登记完成",
          len(c.get("/state")["zones"]) == 10
          and len(c.get("/state")["sources"]) >= 3)


# --------------------------------------------- 案例A 转移 + 更正前结算行处理
def group_a_transfer(c: Client, st: dict) -> None:
    section("案例A  观测更正让应计在合同间转移，并处理更正前已发出的结算行")

    c.post("/contracts", {
        "id": "CA", "provider": "PV-A", "source_id": "SX",
        "zone_ids": ["Z1", "Z2", "Z3"], "start_sec": 0, "end_sec": 6,
        "min_zones": 3, "priority": 100, "price_cents": 100,
        "note": "高优先三包区门槛合同"})
    c.post("/contracts", {
        "id": "CB", "provider": "PV-B", "source_id": "SX",
        "zone_ids": ["Z1", "Z2", "Z3"], "start_sec": 0, "end_sec": 6,
        "min_zones": 2, "priority": 10, "price_cents": 50,
        "note": "低优先两包区合同"})
    check("合同登记后条款固定（无修改接口；重复编号 409）",
          c.post("/contracts", {
              "id": "CA", "provider": "PV-A", "source_id": "SX",
              "zone_ids": ["Z1", "Z2", "Z3"], "start_sec": 0, "end_sec": 6,
              "min_zones": 3, "priority": 100, "price_cents": 100},
              expect_error=True).get("_http_error") == 409)
    check("单价必须正整数分、门槛不得超过目标展区数",
          c.post("/contracts", {
              "id": "CBAD", "provider": "PV-X", "source_id": "SX",
              "zone_ids": ["Z1"], "start_sec": 0, "end_sec": 6,
              "min_zones": 2, "priority": 1, "price_cents": 0},
              expect_error=True).get("_http_error") == 400)

    r1_body = {"biz_id": "OBS-R1", "report_id": "R1", "zone_id": "Z1",
                "source_id": "SX", "start_sec": 0, "end_sec": 6}
    r1 = c.post("/observations", r1_body)
    check("提交报告 R1（Z1 全程听到 SX）= 修订1",
          r1["report"]["report_id"] == "R1" and r1["revision"] == 1)
    r1_replay = c.post("/observations", r1_body)
    check("观测操作幂等：同业务编号同内容返回首次结果",
          r1_replay["report"]["revision"] == 1 and r1_replay["report"]["report_id"] == "R1")
    r1_mm = c.post("/observations", {**r1_body, "note": "异参复用"}, expect_error=True)
    check("观测幂等：同业务编号异参复用被拒绝(409)",
          r1_mm.get("_http_error") == 409
          and r1_mm.get("error") == "idempotency_param_mismatch",
          json.dumps(r1_mm, ensure_ascii=False))
    dup_report = c.post("/observations", {
        "biz_id": "OBS-R1-DUPBIZ", "report_id": "R1", "zone_id": "Z1",
        "source_id": "SX", "start_sec": 0, "end_sec": 6}, expect_error=True)
    check("报告编号重复提交拒绝（变更须走更正）",
          dup_report.get("_http_error") == 409
          and dup_report.get("error") == "report_exists")

    c.post("/observations", {"biz_id": "OBS-R2", "report_id": "R2", "zone_id": "Z2",
                             "source_id": "SX", "start_sec": 0, "end_sec": 6})
    c.post("/observations", {"biz_id": "OBS-R3-03", "report_id": "R3", "zone_id": "Z3",
                             "source_id": "SX", "start_sec": 0, "end_sec": 3})

    ca0 = c.get("/contracts/CA/accrual")
    check("更正前 CA：R3 只覆盖 0-2 秒，CA 仅 3 个达标秒 = 300 分",
          ca0["accrued_cents"] == 300 and ca0["qualifying_seconds"] == [0, 1, 2],
          json.dumps({k: ca0.get(k) for k in ("accrued_cents", "qualifying_seconds")}))
    cb0 = c.get("/contracts/CB/accrual")
    check("更正前 CB：3-5 秒 CA 门槛不足不占区，CB 补达标 3 秒 = 150 分",
          cb0["accrued_cents"] == 150 and cb0["qualifying_seconds"] == [3, 4, 5],
          json.dumps({k: cb0.get(k) for k in ("accrued_cents", "qualifying_seconds")}))
    ev0 = ca0["basis"][0]["assigned_evidence"][0]["evidence"]
    check("逐秒依据可追到报告与修订（Z1 <- R1@1）",
          any(e["report_id"] == "R1" and e["revision"] == 1 for e in ev0),
          json.dumps(ev0, ensure_ascii=False))

    # ---- 更正前先出单（冻结旧核算） ----
    sa0_body = {"biz_id": "ST-A0", "provider": "PV-A", "as_of": 6}
    sa0 = c.post("/settlements", sa0_body)
    la0 = sa0["statement"]["lines"][0]
    check("更正前出单 ST-A0：CA 行 +300 分，PENDING 等回执，冻结 3 个达标秒",
          la0["contract_id"] == "CA" and la0["amount_cents"] == 300
          and la0["status"] == "PENDING"
          and la0["interval"]["qualifying_second_count"] == 3,
          json.dumps(la0, ensure_ascii=False)[:400])
    st["LA0"] = la0["id"]

    sb0 = c.post("/settlements", {"biz_id": "ST-B0", "provider": "PV-B", "as_of": 6})
    lb0 = sb0["statement"]["lines"][0]
    check("更正前出单 ST-B0：CB 行 +150 分 PENDING",
          lb0["contract_id"] == "CB" and lb0["amount_cents"] == 150
          and lb0["status"] == "PENDING")
    st["LB0"] = lb0["id"]

    sa0_replay = c.post("/settlements", sa0_body)
    check("出单幂等：同号同内容返回首次结算单与同一行 id",
          sa0_replay["statement"]["id"] == "ST-A0"
          and sa0_replay["statement"]["lines"][0]["id"] == la0["id"])
    sa0_mm = c.post("/settlements",
                     {"biz_id": "ST-A0", "provider": "PV-A", "as_of": 7},
                     expect_error=True)
    check("出单幂等：同号异参拒绝(409)",
          sa0_mm.get("_http_error") == 409
          and sa0_mm.get("error") == "idempotency_param_mismatch")

    sa1 = c.post("/settlements", {"biz_id": "ST-A1", "provider": "PV-A", "as_of": 6})
    check("CA 已有待回执行：新单 ST-A1 暂缓出新行并记录 deferred",
          sa1["statement"]["lines"] == []
          and sa1["statement"]["summary"]["deferred"][0]["contract_id"] == "CA"
          and la0["id"] in sa1["statement"]["summary"]["deferred"][0]["pending_line_ids"],
          json.dumps(sa1["statement"]["summary"], ensure_ascii=False))

    rec_a0 = c.get("/providers/PV-A/reconciliation")
    ta = rec_a0["totals"]
    check("更正前对账 PV-A：应计300 / 成功净额0 / 待回执300",
          ta["accrued_cents"] == 300 and ta["settled_net_cents"] == 0
          and ta["pending_receipt_cents"] == 300, json.dumps(ta))

    # ---- 更正 R3：[0,3) -> [0,6)，必须带当前修订 1 ----
    corr_body = {"biz_id": "OBS-R3-EXT", "expected_revision": 1,
                  "end_sec": 6, "note": "现场复核：Z3 实际听到全程，补长区间"}
    corr = c.post("/observations/R3/correct", corr_body)
    check("R3 更正受理：修订 1 -> 2，区间变为 [0,6)",
          corr["revision"] == 2 and corr["report"]["revision"] == 2
          and corr["report"]["end_sec"] == 6)
    stale = c.post("/observations/R3/correct",
                   {"biz_id": "OBS-R3-STALE", "expected_revision": 1, "end_sec": 7},
                   expect_error=True)
    check("更正乐观锁：仍按旧修订1提交被 409 拒绝并回报当前修订2",
          stale.get("_http_error") == 409
          and stale.get("error") == "revision_conflict"
          and stale.get("current_revision") == 2,
          json.dumps(stale, ensure_ascii=False))
    corr_replay = c.post("/observations/R3/correct", corr_body)
    check("更正操作幂等重放：返回首次结果（修订2）",
          corr_replay["revision"] == 2 and corr_replay["report"]["end_sec"] == 6)
    corr_mm = c.post("/observations/R3/correct",
                     {**corr_body, "end_sec": 5}, expect_error=True)
    check("更正幂等：同业务编号异参拒绝(409)",
          corr_mm.get("_http_error") == 409
          and corr_mm.get("error") == "idempotency_param_mismatch")

    ca1 = c.get("/contracts/CA/accrual")
    check("更正后 CA 六个秒全部达标 = 600 分（300 -> 600）",
          ca1["accrued_cents"] == 600
          and ca1["qualifying_seconds"] == [0, 1, 2, 3, 4, 5],
          json.dumps({k: ca1.get(k) for k in ("accrued_cents", "qualifying_seconds")}))
    cb1 = c.get("/contracts/CB/accrual")
    check("更正后 CB 被 CA 占满三区而归零（150 -> 0，应计在合同间转移）",
          cb1["accrued_cents"] == 0 and cb1["qualifying_seconds"] == [],
          json.dumps({k: cb1.get(k) for k in ("accrued_cents", "qualifying_seconds")}))
    cb_t3 = next(d for d in cb1["second_decisions"] if d["sec"] == 3)
    check("CB 第3秒裁决：Z1/Z2/Z3 均已被高优先 CA 占用（taken_by=CA）",
          {t["zone_id"] for t in cb_t3["taken_zones"]} == {"Z1", "Z2", "Z3"}
          and all(t["taken_by"] == "CA" for t in cb_t3["taken_zones"]),
          json.dumps(cb_t3, ensure_ascii=False)[:400])
    ca_t3 = next(d for d in ca1["basis"] if d["sec"] == 3)
    r3_ev = [ev for az in ca_t3["assigned_evidence"] for ev in az["evidence"]
             if ev["report_id"] == "R3"]
    check("CA 第3秒按字典序取用 Z1,Z2,Z3，新增 Z3 证据为 R3@修订2",
          [az["zone_id"] for az in ca_t3["assigned_evidence"]] == ["Z1", "Z2", "Z3"]
          and any(e["revision"] == 2 for e in r3_ev),
          json.dumps(ca_t3["assigned_evidence"], ensure_ascii=False)[:400])

    # ---- 更正前已发出的行必须原样查回 ----
    st_a0 = c.get("/settlements/ST-A0")["statement"]
    old_la0 = next(l for l in st_a0["lines"] if l["id"] == la0["id"])
    check("更正前 LA0 冻结依据原样可查：+300、3 达标秒、采用 R3@修订1（无修订2）",
          old_la0["amount_cents"] == 300
          and old_la0["interval"]["qualifying_second_count"] == 3
          and any(o["report_id"] == "R3" and o["revision"] == 1
                  for o in old_la0["observations"])
          and not any(o["report_id"] == "R3" and o["revision"] == 2
                      for o in old_la0["observations"]),
          json.dumps(old_la0["observations"], ensure_ascii=False)[:400])

    # ---- 处理更正前的两行：都反馈成功，按原金额入账 ----
    rc_la0 = c.post(f"/settlement-lines/{la0['id']}/feedback",
                     {"biz_id": "RC-LA0-OK", "result": "success",
                      "note": "PV-A 款项核对到账"})
    check("LA0 回执 success -> SUCCESS，按原金额 300 入账",
          rc_la0["line"]["status"] == "SUCCESS"
          and rc_la0["line"]["amount_cents"] == 300)
    rc_la0_replay = c.post(f"/settlement-lines/{la0['id']}/feedback",
                           {"biz_id": "RC-LA0-OK", "result": "success",
                            "note": "PV-A 款项核对到账"})
    check("回执幂等重放返回首次结果（SUCCESS）",
          rc_la0_replay["line"]["status"] == "SUCCESS")
    rc_la0_mm = c.post(f"/settlement-lines/{la0['id']}/feedback",
                       {"biz_id": "RC-LA0-OK", "result": "failure"},
                       expect_error=True)
    check("回执幂等：同业务编号异参拒绝(409)",
          rc_la0_mm.get("_http_error") == 409
          and rc_la0_mm.get("error") == "idempotency_param_mismatch")
    rc_terminal = c.post(f"/settlement-lines/{la0['id']}/feedback",
                         {"biz_id": "RC-LA0-AGAIN", "result": "success"},
                         expect_error=True)
    check("终态回执不能改写：新业务编号再回执 409 line_terminal",
          rc_terminal.get("_http_error") == 409
          and rc_terminal.get("error") == "line_terminal",
          json.dumps(rc_terminal, ensure_ascii=False))

    rc_lb0 = c.post(f"/settlement-lines/{lb0['id']}/feedback",
                     {"biz_id": "RC-LB0-OK", "result": "success",
                      "note": "PV-B 款项核对到账"})
    check("LB0 回执 success -> SUCCESS，按原金额 150 入账",
          rc_lb0["line"]["status"] == "SUCCESS"
          and rc_lb0["line"]["amount_cents"] == 150)

    rec_a1 = c.get("/providers/PV-A/reconciliation")
    ra = next(x for x in rec_a1["contracts"] if x["contract"]["id"] == "CA")
    check("更正+回执后 PV-A 对账：应计600 / 已成功300 / 待回执0 / 差额+300",
          ra["accrued_cents"] == 600 and ra["settled_net_cents"] == 300
          and ra["pending_receipt_cents"] == 0 and ra["delta_cents"] == 300,
          json.dumps({k: ra[k] for k in
                      ("accrued_cents", "settled_net_cents",
                       "pending_receipt_cents", "delta_cents")}))
    rec_b1 = c.get("/providers/PV-B/reconciliation")
    rb = next(x for x in rec_b1["contracts"] if x["contract"]["id"] == "CB")
    check("PV-B 对账：应计0 / 已成功150 / 差额 -150（负差额即追回）",
          rb["accrued_cents"] == 0 and rb["settled_net_cents"] == 150
          and rb["delta_cents"] == -150,
          json.dumps({k: rb[k] for k in
                      ("accrued_cents", "settled_net_cents", "delta_cents")}))

    # ---- 按最新应计出调整单：A 补付 +300，B 追回 -150 ----
    sa2 = c.post("/settlements", {"biz_id": "ST-A2", "provider": "PV-A", "as_of": 6})
    la2 = sa2["statement"]["lines"][0]
    check("调整单 ST-A2：CA 新行 +300（600-300），冻结 R3@修订2 与 6 秒依据",
          la2["amount_cents"] == 300 and la2["status"] == "PENDING"
          and la2["interval"]["qualifying_second_count"] == 6
          and any(o["report_id"] == "R3" and o["revision"] == 2
                  for o in la2["observations"]))
    st["LA2"] = la2["id"]

    sb2 = c.post("/settlements", {"biz_id": "ST-B2", "provider": "PV-B", "as_of": 6})
    lb2 = sb2["statement"]["lines"][0]
    check("调整单 ST-B2：CB 追回行 -150（0-150），负额随行可单独回执",
          lb2["amount_cents"] == -150 and lb2["status"] == "PENDING"
          and lb2["interval"]["qualifying_second_count"] == 0)
    st["LB2"] = lb2["id"]

    old_b = c.get("/settlements/ST-B0")["statement"]
    old_lb0 = next(l for l in old_b["lines"] if l["id"] == lb0["id"])
    check("更正前 ST-B0 原行金额与依据不被后续更正改写（仅状态随回执变 SUCCESS）",
          old_lb0["amount_cents"] == 150 and old_lb0["status"] == "SUCCESS"
          and old_lb0["interval"]["qualifying_second_count"] == 3)

    # ---- 失败回执释放该行，随后按最新应计重新出单 ----
    rf = c.post(f"/settlement-lines/{la2['id']}/feedback",
                {"biz_id": "RC-LA2-FAIL", "result": "failure",
                 "note": "模拟支付渠道失败"})
    check("LA2 回执 failure -> FAILED 并释放（不计入成功净额、不再阻塞出单）",
          rf["line"]["status"] == "FAILED")
    rec_a2 = c.get("/providers/PV-A/reconciliation")
    ra2 = next(x for x in rec_a2["contracts"] if x["contract"]["id"] == "CA")
    check("失败后 PV-A：成功净额仍为 300（LA0），失败行计数1，差额仍 +300",
          ra2["settled_net_cents"] == 300 and ra2["failed_line_count"] == 1
          and ra2["delta_cents"] == 300 and ra2["has_pending_line"] is False)
    sa3 = c.post("/settlements", {"biz_id": "ST-A3", "provider": "PV-A", "as_of": 6})
    la3 = sa3["statement"]["lines"][0]
    check("释放后重新出单 ST-A3：按最新应计生成新行 LA3 +300（新行 id）",
          la3["id"] != la2["id"] and la3["amount_cents"] == 300
          and la3["status"] == "PENDING")
    st["LA3"] = la3["id"]

    sb3 = c.post("/settlements", {"biz_id": "ST-B3", "provider": "PV-B", "as_of": 6})
    check("LB2（-150 追回行）待回执期间，PV-B 再次出单同样暂缓",
          sb3["statement"]["lines"] == []
          and sb3["statement"]["summary"]["deferred"][0]["contract_id"] == "CB"
          and st["LB2"] in sb3["statement"]["summary"]["deferred"][0]["pending_line_ids"])


# ------------------------------------------------- 案例B 释放展区级联补达标
def group_b_cascade(c: Client) -> None:
    section("案例B  高优先合同失去门槛即释放展区，低优先合同自动补达标")
    c.post("/contracts", {
        "id": "CH", "provider": "PV-C", "source_id": "SX",
        "zone_ids": ["Z4", "Z5", "Z6"], "start_sec": 0, "end_sec": 4,
        "min_zones": 3, "priority": 200, "price_cents": 10})
    c.post("/contracts", {
        "id": "CL", "provider": "PV-D", "source_id": "SX",
        "zone_ids": ["Z4", "Z5", "Z6"], "start_sec": 0, "end_sec": 4,
        "min_zones": 2, "priority": 1, "price_cents": 10})
    for rid, zid, biz in [("R4", "Z4", "OBS-R4"),
                          ("R5", "Z5", "OBS-R5"),
                          ("R6", "Z6", "OBS-R6")]:
        c.post("/observations", {"biz_id": biz, "report_id": rid, "zone_id": zid,
                                "source_id": "SX", "start_sec": 0, "end_sec": 4})
    ch0 = c.get("/contracts/CH/accrual")
    cl0 = c.get("/contracts/CL/accrual")
    check("撤销前：CH 门槛3区全占用 -> 4 秒达标 = 40；CL 无区可用 = 0",
          ch0["accrued_cents"] == 40 and ch0["qualifying_seconds"] == [0, 1, 2, 3]
          and cl0["accrued_cents"] == 0)
    rev = c.post("/observations/R5/revoke",
                  {"biz_id": "OBS-R5-REV", "expected_revision": 1,
                   "note": "现场误报，撤销 Z5"})
    check("R5 撤销受理（修订2，status=revoked）",
          rev["revision"] == 2 and rev["report"]["status"] == "revoked")
    ch1 = c.get("/contracts/CH/accrual")
    cl1 = c.get("/contracts/CL/accrual")
    check("撤销后 CH 只剩 Z4/Z6 两区、不达门槛 -> 0 且不占区",
          ch1["accrued_cents"] == 0 and ch1["qualifying_seconds"] == [])
    check("撤销后 CL 拿到释放的 Z4/Z6 -> 4 秒补达标 = 40（级联）",
          cl1["accrued_cents"] == 40
          and cl1["qualifying_seconds"] == [0, 1, 2, 3]
          and all([az["zone_id"] for az in rec["assigned_evidence"]] == ["Z4", "Z6"]
                  for rec in cl1["basis"]),
          json.dumps(cl1["basis"][0], ensure_ascii=False)[:400])
    hist = c.get("/observations?report_id=R5")
    check("报告修订链原样可查：submit@1 + revoke@2（旧内容保留）",
          [r["kind"] for r in hist["revisions"]] == ["submit", "revoke"]
          and hist["revisions"][0]["zone_id"] == "Z5")


# --------------------------------------------- 案例C 未结束合同仍占位 + 截止
def group_c_open_contract(c: Client) -> None:
    section("案例C  截至时刻尚未结束的合同仍按规则竞争占位")
    c.post("/contracts", {
        "id": "CO", "provider": "PV-E", "source_id": "SX",
        "zone_ids": ["Z7", "Z8"], "start_sec": 0, "end_sec": 10,
        "min_zones": 1, "priority": 999, "price_cents": 100})
    c.post("/contracts", {
        "id": "CE", "provider": "PV-F", "source_id": "SX",
        "zone_ids": ["Z7"], "start_sec": 0, "end_sec": 4,
        "min_zones": 1, "priority": 1, "price_cents": 100})
    c.post("/observations", {"biz_id": "OBS-R7", "report_id": "R7", "zone_id": "Z7",
                             "source_id": "SX", "start_sec": 0, "end_sec": 4})
    c.post("/observations", {"biz_id": "OBS-R8", "report_id": "R8", "zone_id": "Z8",
                             "source_id": "SX", "start_sec": 0, "end_sec": 4})
    ce = c.get("/contracts/CE/accrual")
    t0 = next(d for d in ce["second_decisions"] if d["sec"] == 0)
    check("CE（已结束）的 Z7 被尚未结束的高优先 CO 字典序先取 -> CE 应计 0",
          ce["accrued_cents"] == 0
          and t0["taken_zones"] == [{"zone_id": "Z7", "taken_by": "CO"}],
          json.dumps(t0, ensure_ascii=False))
    early = c.post("/settlements",
                   {"biz_id": "ST-E-EARLY", "provider": "PV-E", "as_of": 4},
                   expect_error=True)
    check("as_of=4 时 PV-E 无已结束合同（CO 止秒10）-> 400",
          early.get("_http_error") == 400)
    sf = c.post("/settlements", {"biz_id": "ST-F1", "provider": "PV-F", "as_of": 4})
    check("PV-F 出单：CE 差额为 0 -> 无新行，summary.no_change 可核对",
          sf["statement"]["lines"] == []
          and sf["statement"]["summary"]["no_change"][0]["contract_id"] == "CE",
          json.dumps(sf["statement"]["summary"], ensure_ascii=False))
    se = c.post("/settlements", {"biz_id": "ST-E1", "provider": "PV-E", "as_of": 10})
    le = se["statement"]["lines"][0]
    check("as_of=10 CO 已结束：4 个达标秒 ×100 = 400 分",
          le["contract_id"] == "CO" and le["amount_cents"] == 400)
    rec = c.post(f"/settlement-lines/{le['id']}/feedback",
                 {"biz_id": "RC-LE-OK", "result": "success"})
    check("CO 行回执成功入账", rec["line"]["status"] == "SUCCESS")


# ------------------------------------------------- 案例D 异源冲突区不计费
def group_d_conflict(c: Client) -> None:
    section("案例D  同区同秒观测指向不同源：该区该秒暂不给任何合同计费")
    c.post("/contracts", {
        "id": "CF", "provider": "PV-G", "source_id": "SX",
        "zone_ids": ["Z9"], "start_sec": 0, "end_sec": 2,
        "min_zones": 1, "priority": 50, "price_cents": 50})
    c.post("/observations", {"biz_id": "OBS-R9A", "report_id": "R9A", "zone_id": "Z9",
                             "source_id": "SX", "start_sec": 0, "end_sec": 2})
    c.post("/observations", {"biz_id": "OBS-R9B", "report_id": "R9B", "zone_id": "Z9",
                             "source_id": "SY", "start_sec": 0, "end_sec": 2})
    cf = c.get("/contracts/CF/accrual")
    alloc = c.get("/billing/allocation")
    s0 = next(s for s in alloc["seconds"] if s["sec"] == 0)
    z9 = next(z for z in s0["zones"] if z["zone_id"] == "Z9")
    check("Z9 第0秒裁决为 conflict 并列出冲突源 SX/SY",
          z9["conflict"] is True and set(z9["sources"].keys()) == {"SX", "SY"},
          json.dumps(z9, ensure_ascii=False)[:300])
    check("CF 目标区 Z9 冲突 -> 两个秒都不达标，应计 0",
          cf["accrued_cents"] == 0 and cf["qualifying_seconds"] == [])


# ------------------------------------------------- 案例E 并发与幂等
def group_e_concurrency(c: Client) -> None:
    section("案例E  并发观测：业务编号去重 + 同区同秒同源多报告只算一个展区")
    def submit_i(i: int):
        return c.post("/observations", {
            "biz_id": f"CONC-OBS-{i}", "report_id": f"RC-{i}",
            "zone_id": "ZC", "source_id": "SCONC",
            "start_sec": 500, "end_sec": 502})

    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as ex:
        results = list(ex.map(submit_i, range(8)))
    check("8 个不同业务编号/报告并发提交全部成功（各修订1）",
          all(r.get("report", {}).get("revision") == 1 for r in results))

    dup_body = {"biz_id": "CONC-DUP", "report_id": "RC-DUP", "zone_id": "ZC",
                "source_id": "SCONC", "start_sec": 600, "end_sec": 601}
    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as ex:
        dup_results = list(ex.map(lambda _: c.post("/observations", dup_body), range(4)))
    check("4 个并发请求共用业务编号同内容：全部拿到首次结果",
          all(r["report"]["report_id"] == "RC-DUP" and r["revision"] == 1
              for r in dup_results))
    dup_hist = c.get("/observations?report_id=RC-DUP")
    check("并发同号只落一份报告、一条 submit 修订",
          dup_hist["report"]["revision"] == 1 and len(dup_hist["revisions"]) == 1)

    alloc = c.get("/billing/allocation")
    s500 = next(s for s in alloc["seconds"] if s["sec"] == 500)
    zc = next(z for z in s500["zones"] if z["zone_id"] == "ZC")
    check("ZC 第500秒同区同秒同源 8 份报告只算一个展区，证据保留 8 条报告修订",
          zc["conflict"] is False and zc["source_id"] == "SCONC"
          and len(zc["evidence"]) == 8,
          json.dumps(zc, ensure_ascii=False)[:300])


# --------------------------------------------- 案例G 现场清场后财务仍可查
def group_g_teardown(c: Client, st: dict) -> None:
    section("案例G  走一遍既有接线/拆线（现场清场），已受理财务记录照常查账")
    # 用既有接线接口给 Z1->SX 建一条无中继直达通路并接通，再手动拆线清场
    c.post("/mock/config", {"auto_ack": True, "delay_ms": 40})
    c.post("/zones/Z1/allow-source", {"source_id": "SX"})
    c.post("/paths", {"id": "P-BILL-Z1", "src_node": "SX",
                      "dst_node": "zone:Z1", "delay_ms": 20, "relays": []})
    conn = c.post("/zones/Z1/connect", {"source_id": "SX"})
    bid = conn["binding_id"]
    wait_until("Z1 接线 ACTIVE", lambda: binding_status(c, bid) == "ACTIVE")
    check("既有接线链路正常（结算与接线解耦：接线只影响音频状态）",
          binding_status(c, bid) == "ACTIVE")
    rel = c.post(f"/bindings/{bid}/release", {})
    mute_cmd = next(s["command_id"] for s in rel["steps"] if s["action"] == "mute")
    # 自动回执会确认静音；轮询到 RELEASED 即“现场清场”完成
    wait_until("Z1 拆线 RELEASED",
               lambda: binding_status(c, bid) == "RELEASED")
    check("拆线/清场完成，绑定进入 RELEASED",
          binding_status(c, bid) == "RELEASED", f"mute={mute_cmd}")

    # 财务记录不随接线清场消失：此时 PV-A 为 应计600 / 成功300(LA0) / 待回执300(LA3)
    rec = c.get("/providers/PV-A/reconciliation")
    ta = rec["totals"]
    check("清场后 PV-A 对账金额不变（600 / 300 / 300 / 差额300）",
          ta["accrued_cents"] == 600 and ta["settled_net_cents"] == 300
          and ta["pending_receipt_cents"] == 300 and ta["delta_cents"] == 300,
          json.dumps(ta))
    line = c.get(f"/settlement-lines/{st['LA3']}")["line"]
    check("清场后更正前/调整期受理的结算行 LA3 仍可按 id 原样查回（PENDING +300）",
          line["id"] == st["LA3"] and line["status"] == "PENDING"
          and line["amount_cents"] == 300
          and line["basis"]["per_second"][0]["contract_id"] == "CA")


# --------------------------------------------- 案例F 重启续查与最终收敛
def phase_finalize(c: Client, st: dict, restarted: bool) -> None:
    section(f"案例F  {'重启同一 SQLite 后' if restarted else '同进程'}续查账目并完成回执")
    if restarted:
        for sid in ("ST-A0", "ST-B0", "ST-A2", "ST-B2", "ST-A3"):
            r = c.get(f"/settlements/{sid}")
            check(f"重启后结算单 {sid} 原样可查", "statement" in r)
        check("重启后事件流水仍在（财务操作审计不丢）",
              any(e["type"] == "settlement.issue" for e in c.get("/state")["events"]))

    la0 = c.get(f"/settlement-lines/{st['LA0']}")["line"]
    lb0 = c.get(f"/settlement-lines/{st['LB0']}")["line"]
    la2 = c.get(f"/settlement-lines/{st['LA2']}")["line"]
    la3 = c.get(f"/settlement-lines/{st['LA3']}")["line"]
    lb2 = c.get(f"/settlement-lines/{st['LB2']}")["line"]
    check("重启/续查时各行状态保持：LA0/LB0=SUCCESS，LA2=FAILED，LA3/LB2=PENDING",
          la0["status"] == "SUCCESS" and lb0["status"] == "SUCCESS"
          and la2["status"] == "FAILED" and la3["status"] == "PENDING"
          and lb2["status"] == "PENDING",
          json.dumps({k: v["status"] for k, v in
                      [("LA0", la0), ("LB0", lb0), ("LA2", la2),
                       ("LA3", la3), ("LB2", lb2)]}))

    r3ok = c.post(f"/settlement-lines/{st['LA3']}/feedback",
                   {"biz_id": "RC-LA3-OK", "result": "success",
                    "note": "重启后完成 LA3 回款确认"})
    r2ok = c.post(f"/settlement-lines/{st['LB2']}/feedback",
                   {"biz_id": "RC-LB2-OK", "result": "success",
                    "note": "重启后完成追回行 LB2 的回执"})
    check("重启后回执仍可受理：LA3(+300)、LB2(-150) 均 SUCCESS",
          r3ok["line"]["status"] == "SUCCESS" and r2ok["line"]["status"] == "SUCCESS")

    rec_a = c.get("/providers/PV-A/reconciliation")
    ta = rec_a["totals"]
    check("PV-A 最终收敛：最新应计600 == 已成功净额(300+300)，待回执0，差额0",
          ta["accrued_cents"] == 600 and ta["settled_net_cents"] == 600
          and ta["pending_receipt_cents"] == 0 and ta["delta_cents"] == 0,
          json.dumps(ta))
    rec_b = c.get("/providers/PV-B/reconciliation")
    tb = rec_b["totals"]
    check("PV-B 最终收敛：最新应计0 == 已成功净额(150-150)，追回完成，差额0",
          tb["accrued_cents"] == 0 and tb["settled_net_cents"] == 0
          and tb["pending_receipt_cents"] == 0 and tb["delta_cents"] == 0,
          json.dumps(tb))

    sa4 = c.post("/settlements", {"biz_id": "ST-A4", "provider": "PV-A", "as_of": 6})
    sb4 = c.post("/settlements", {"biz_id": "ST-B4", "provider": "PV-B", "as_of": 6})
    check("账目收敛后再出单：两家均无新行（差额为0）",
          sa4["statement"]["lines"] == []
          and any(x["contract_id"] == "CA" for x in sa4["statement"]["summary"]["no_change"])
          and sb4["statement"]["lines"] == []
          and any(x["contract_id"] == "CB" for x in sb4["statement"]["summary"]["no_change"]))

    # 财务视角的完整清单接口可用
    all_stmts = c.get("/settlements")
    check("结算单列表可按服务商过滤查询",
          len(c.get("/settlements?provider=PV-A")["statements"]) >= 4
          and len(all_stmts["statements"]) >= 10)


def main() -> int:
    ap = argparse.ArgumentParser(description="服务结算可复跑示例")
    ap.add_argument("--url", default="", help="对已运行的 app.py 服务跑（不做重启演示）")
    args = ap.parse_args()

    if args.url:
        c = Client(args.url)
        st: dict = {}
        setup_catalog(c)
        group_a_transfer(c, st)
        group_b_cascade(c)
        group_c_open_contract(c)
        group_d_conflict(c)
        group_e_concurrency(c)
        group_g_teardown(c, st)
        phase_finalize(c, st, restarted=False)
    else:
        tmpdir = tempfile.mkdtemp(prefix="billing_demo_")
        db_path = os.path.join(tmpdir, "billing.db")
        proc1, base1 = start_server(db_path)
        st = {}
        try:
            c1 = Client(base1)
            setup_catalog(c1)
            group_a_transfer(c1, st)
            group_b_cascade(c1)
            group_c_open_contract(c1)
            group_d_conflict(c1)
            group_e_concurrency(c1)
            group_g_teardown(c1, st)
        finally:
            stop_server(proc1)
        print("\n--- 第一阶段服务已停止；用同一 SQLite 文件重启服务 ---")
        proc2, base2 = start_server(db_path)
        try:
            c2 = Client(base2)
            phase_finalize(c2, st, restarted=True)
        finally:
            stop_server(proc2)
        print(f"\n（数据库与日志保留在 {tmpdir}，可自行用 app.py --db {db_path} 打开核对）")

    section(f"结算示例汇总：PASS={PASS}  FAIL={FAIL}")
    return 1 if FAIL else 0


if __name__ == "__main__":
    sys.exit(main())
