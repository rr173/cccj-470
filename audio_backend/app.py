# -*- coding: utf-8 -*-
"""HTTP 后端（仅标准库 http.server）。

启动：  python3 -I app.py --host 127.0.0.1 --port 8080 --db pa.db
所有请求/响应均为 application/json；业务错误带 status 与 reason 字段。
"""
from __future__ import annotations

import argparse
import json
import os
import re
import sys
import threading
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

# -I 隔离模式下脚本目录不会自动进 sys.path，这里显式加入以便导入本地模块
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from db import connect, init_db
from service import AudioService, BadRequest, Conflict, NotFound
from billing import BillingService, init_billing_db
from scheduling import SchedulingService, init_scheduling_db


class App:
    def __init__(self, db_path: str) -> None:
        self.conn = connect(db_path)
        init_db(self.conn)
        init_billing_db(self.conn)
        init_scheduling_db(self.conn)
        self.service = AudioService(self.conn)
        # 结算与接线共用同一把 RLock：更正/出单/回执与现场写操作全局串行化
        self.billing = BillingService(self.conn, self.service.lock)
        # 场次预约/检修/交接与接线、结算共用同一把锁，并发办理对应完整顺序
        self.scheduling = SchedulingService(self.conn, self.service, self.service.lock)
        self.stop_event = threading.Event()
        self.worker = threading.Thread(
            target=self.service.auto_ack_loop, args=(self.stop_event,),
            name="mock-device", daemon=True)
        self.worker.start()
        # (method, regex, handler)
        self.routes: list[tuple[str, re.Pattern, object]] = []

    def route(self, method: str, pattern: str):
        rx = re.compile("^" + pattern + "$")

        def deco(fn):
            self.routes.append((method, rx, fn))
            return fn

        return deco

    def shutdown(self) -> None:
        self.stop_event.set()
        self.worker.join(timeout=2)
        self.conn.close()


def build_app(db_path: str) -> App:
    app = App(db_path)
    s = app.service
    r = app.route

    # ---------------------------------------------------------- 登记类
    @r("POST", r"/admin/reset")
    def admin_reset(body, **_):
        # 结算表有指向 sources/zones 的外键，必须先于音频表删除；
        # 与所有业务写操作共用锁，避免清库与后台模拟回执/并发请求交错
        with app.service.lock:
            app.conn.executescript(
                "DELETE FROM settlement_lines;DELETE FROM settlement_statements;"
                "DELETE FROM idem_ops;DELETE FROM observation_revisions;"
                "DELETE FROM observation_reports;DELETE FROM contracts;"
                "DELETE FROM handovers;DELETE FROM session_sheets;"
                "DELETE FROM session_zones;DELETE FROM sessions;"
                "DELETE FROM relay_maintenance;DELETE FROM schedule_meta;"
                "DELETE FROM events;DELETE FROM commands;DELETE FROM bindings;"
                "DELETE FROM interruption_zones;DELETE FROM interruptions;"
                "DELETE FROM xtalk_members;DELETE FROM xtalk_groups;DELETE FROM paths;"
                "DELETE FROM zone_sources;DELETE FROM guides;DELETE FROM sources;"
                "DELETE FROM relays;DELETE FROM zones;")
            app.conn.commit()
        return {"reset": True}

    @r("POST", r"/zones")
    def reg_zone(body, **_):
        return s.register_zone(body["id"], body["name"], int(body["delay_limit_ms"]))

    @r("POST", r"/relays")
    def reg_relay(body, **_):
        return s.register_relay(body["id"], body["name"])

    @r("POST", r"/xtalk-groups")
    def reg_xtalk(body, **_):
        return s.register_xtalk_group(body["id"], body["name"], body["members"])

    @r("POST", r"/sources")
    def reg_source(body, **_):
        return s.register_source(body["id"], body.get("language"),
                                 body.get("kind", "guide"))

    @r("POST", r"/guides")
    def reg_guide(body, **_):
        return s.register_guide(body["id"], body["name"], body["source_id"],
                                body["language"], body["zone_id"])

    @r("POST", r"/zones/(?P<zone_id>[^/]+)/allow-source")
    def allow_source(body, zone_id, **_):
        return s.allow_zone_source(zone_id, body["source_id"])

    @r("POST", r"/paths")
    def reg_path(body, **_):
        return s.register_path(body["id"], body["src_node"], body["dst_node"],
                               int(body["delay_ms"]), body.get("relays", []))

    # ----------------------------------------------------- 讲解员归属变更
    @r("POST", r"/guides/(?P<guide_id>[^/]+)/move")
    def guide_move(body, guide_id, **_):
        return s.guide_move(guide_id, body.get("to_zone"))

    @r("POST", r"/guides/(?P<guide_id>[^/]+)/language")
    def guide_language(body, guide_id, **_):
        return s.guide_change_language(guide_id, body["language"])

    # ------------------------------------------------------------- 接线
    @r("POST", r"/zones/(?P<zone_id>[^/]+)/connect")
    def connect(body, zone_id, **_):
        return s.connect_normal(zone_id, body["source_id"])

    @r("POST", r"/zones/(?P<zone_id>[^/]+)/probe")
    def probe(body, zone_id, **_):
        return s.probe_plan(zone_id, body["source_id"])

    @r("POST", r"/bindings/(?P<binding_id>[^/]+)/release")
    def release(body, binding_id, **_):
        return s.force_release(binding_id)

    # ------------------------------------------------------------- 插播
    @r("POST", r"/interruptions")
    def new_interruption(body, **_):
        return s.create_interruption(
            body["id"], body["source_id"], list(body["zone_ids"]),
            body.get("note", ""))

    @r("POST", r"/interruptions/(?P<interruption_id>[^/]+)/end")
    def end_interruption(body, interruption_id, **_):
        return s.end_interruption(interruption_id)

    # ------------------------------------------------------------- 回执
    @r("POST", r"/commands/(?P<command_id>[^/]+)/receipt")
    def receipt(body, command_id, **_):
        return s.apply_receipt(command_id, bool(body["ack"]), body.get("note", ""))

    @r("POST", r"/commands/sweep-timeouts")
    def sweep(body, **_):
        return s.sweep_timeouts()

    @r("POST", r"/mock/lost/(?P<command_id>[^/]+)")
    def mock_lost(body, command_id, **_):
        return s.mock_mark_lost(command_id)

    @r("POST", r"/mock/nack/(?P<command_id>[^/]+)")
    def mock_nack(body, command_id, **_):
        return s.mock_mark_nack(command_id)

    @r("POST", r"/mock/config")
    def mock_config(body, **_):
        return s.mock_configure(body.get("auto_ack"), body.get("delay_ms"))

    # ===================================================== 场次预约 / 检修 / 交接
    sch = app.scheduling

    # 演示用虚拟时钟（偏移持久化，重启一致）；业务时间均为 UTC 整数秒
    @r("POST", r"/admin/clock")
    def admin_clock(body, **_):
        return sch.set_clock(body)

    @r("GET", r"/admin/clock")
    def admin_clock_get(body, **_):
        return sch.get_clock()

    # ------------------------------------------------------------- 场次预约
    @r("POST", r"/sessions")
    def create_session(body, **_):
        return sch.create_session(body)

    @r("GET", r"/sessions")
    def list_sessions(body, query=None, **_):
        return sch.list_sessions((query or {}).get("status"))

    @r("GET", r"/sessions/(?P<session_id>[^/]+)")
    def get_session(body, session_id, **_):
        return sch.get_session(session_id)

    @r("GET", r"/sessions/(?P<session_id>[^/]+)/sheet")
    def get_sheet(body, session_id, **_):
        return sch.get_sheet(session_id)

    @r("POST", r"/sessions/(?P<session_id>[^/]+)/publish")
    def publish_session(body, session_id, **_):
        return sch.publish_session(session_id)

    @r("POST", r"/sessions/(?P<session_id>[^/]+)/cancel")
    def cancel_session(body, session_id, **_):
        return sch.cancel_session(session_id, body)

    @r("POST", r"/sessions/sweep-expired")
    def sweep_expired(body, **_):
        return sch.sweep_expired()

    @r("GET", r"/schedule/plan")
    def current_plan(body, **_):
        return sch.current_plan()

    # ------------------------------------------------------------- 中继检修
    @r("POST", r"/relay-maintenance")
    def create_maintenance(body, **_):
        return sch.create_maintenance(body)

    @r("GET", r"/relay-maintenance")
    def list_maintenance(body, query=None, **_):
        return sch.list_maintenance((query or {}).get("status"))

    @r("POST", r"/relay-maintenance/(?P<maintenance_id>[^/]+)/revoke")
    def revoke_maintenance(body, maintenance_id, **_):
        return sch.cancel_maintenance(maintenance_id)

    # ------------------------------------------------------------- 主控交接
    @r("POST", r"/handovers")
    def handover(body, **_):
        return sch.handover(body)

    @r("GET", r"/handovers/(?P<request_id>[^/]+)")
    def get_handover(body, request_id, **_):
        return sch.get_handover(request_id)

    # ===================================================== 服务结算
    b = app.billing

    # ------------------------------------------------- 合同（条款固定）
    @r("POST", r"/contracts")
    def billing_register_contract(body, **_):
        return b.register_contract(body)

    @r("GET", r"/contracts")
    def billing_list_contracts(body, query=None, **_):
        return b.list_contracts((query or {}).get("provider"))

    @r("GET", r"/contracts/(?P<contract_id>[^/]+)/accrual")
    def billing_contract_accrual(body, contract_id, **_):
        return b.contract_accrual(contract_id)

    # ------------------------------------------------- 现场观测报告
    @r("POST", r"/observations")
    def billing_submit_observation(body, **_):
        return b.submit_observation(body)

    @r("POST", r"/observations/(?P<report_id>[^/]+)/correct")
    def billing_correct_observation(body, report_id, **_):
        return b.correct_observation(report_id, body)

    @r("POST", r"/observations/(?P<report_id>[^/]+)/revoke")
    def billing_revoke_observation(body, report_id, **_):
        return b.revoke_observation(report_id, body)

    @r("GET", r"/observations")
    def billing_list_observations(body, query=None, **_):
        return b.list_observations((query or {}).get("report_id"))

    # ------------------------------------------------- 分配核对
    @r("GET", r"/billing/allocation")
    def billing_allocation(body, **_):
        return b.allocation_snapshot()

    @r("GET", r"/providers/(?P<provider>[^/]+)/reconciliation")
    def billing_reconciliation(body, provider, query=None, **_):
        raw = (query or {}).get("as_of")
        as_of = None
        if raw not in (None, ""):
            try:
                as_of = int(raw)
            except (TypeError, ValueError):
                raise BadRequest("as_of 必须是整数秒")
        return b.provider_reconciliation(provider, as_of)

    # ------------------------------------------------- 结算单与行回执
    @r("POST", r"/settlements")
    def billing_issue_statement(body, **_):
        return b.issue_statement(body)

    @r("GET", r"/settlements")
    def billing_list_statements(body, query=None, **_):
        return b.list_statements((query or {}).get("provider"))

    @r("GET", r"/settlements/(?P<statement_id>[^/]+)")
    def billing_get_statement(body, statement_id, **_):
        return b.get_statement(statement_id)

    @r("GET", r"/settlement-lines/(?P<line_id>[^/]+)")
    def billing_get_line(body, line_id, **_):
        return b.get_line(line_id)

    @r("POST", r"/settlement-lines/(?P<line_id>[^/]+)/feedback")
    def billing_feedback_line(body, line_id, **_):
        return b.feedback_line(line_id, body)

    # ------------------------------------------------------------- 查询
    @r("GET", r"/state")
    def state(body, **_):
        snap = s.state_snapshot()
        # 调度域表并入同一份全量快照
        for name in ("sessions", "session_zones", "session_sheets",
                     "relay_maintenance", "handovers", "schedule_meta"):
            snap[name] = [dict(r) for r in app.conn.execute(
                f"SELECT * FROM {name}").fetchall()]
        snap["clock"] = sch.get_clock()
        return snap

    @r("GET", r"/health")
    def health(body, **_):
        return {"ok": True}

    return app


class Handler(BaseHTTPRequestHandler):
    app: App = None  # 由 make_server 注入

    def log_message(self, fmt, *args):  # 静音默认访问日志，演示输出更干净
        pass

    def _send(self, code: int, payload) -> None:
        data = json.dumps(payload, ensure_ascii=False, default=str).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def _dispatch(self, method: str) -> None:
        # BaseHTTPRequestHandler 按 latin-1 解码请求行；这里把请求目标还原为
        # 原始 UTF-8 字节再解码，同时让百分号编码的路径/查询参数正确 unquote，
        #  thus 中文业务编号（如服务商名）出现在路径或 query 中也能匹配。
        try:
            target = self.path.encode("latin-1").decode("utf-8")
        except UnicodeEncodeError:
            target = self.path
        parsed_url = urllib.parse.urlsplit(target)
        path = urllib.parse.unquote(parsed_url.path)
        query = {k: v[-1] for k, v in
                 urllib.parse.parse_qs(parsed_url.query).items()}
        body: dict = {}
        if method == "POST":
            length = int(self.headers.get("Content-Length") or 0)
            raw = self.rfile.read(length) if length else b""
            if raw:
                try:
                    body = json.loads(raw.decode("utf-8"))
                except json.JSONDecodeError as exc:
                    self._send(400, {"error": "bad_json", "detail": str(exc)})
                    return
        for m, rx, handler in self.app.routes:
            if m != method:
                continue
            match = rx.match(path)
            if not match:
                continue
            try:
                result = handler(body, query=query, **match.groupdict())
                self._send(200, result)
            except (BadRequest, NotFound, Conflict) as exc:
                payload = getattr(exc, "payload", None) or {
                    "error": type(exc).__name__, "detail": str(exc)}
                if isinstance(payload, dict):
                    payload.setdefault("error", type(exc).__name__)
                self._send(exc.status, payload)
            except KeyError as exc:
                self._send(400, {"error": "missing_field", "field": str(exc)})
            except Exception as exc:  # noqa: BLE001 - 演示后端兜底
                self._send(500, {"error": "internal", "detail": repr(exc)})
            return
        self._send(404, {"error": "not_found", "path": path})

    def do_GET(self):
        self._dispatch("GET")

    def do_POST(self):
        self._dispatch("POST")


def make_server(host: str, port: int, db_path: str) -> tuple[ThreadingHTTPServer, App]:
    app = build_app(db_path)
    Handler.app = app
    httpd = ThreadingHTTPServer((host, port), Handler)
    return httpd, app


def main() -> None:
    parser = argparse.ArgumentParser(description="多展区插播音频接线 HTTP 后端")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8080)
    parser.add_argument("--db", default="pa.db")
    args = parser.parse_args()
    httpd, app = make_server(args.host, args.port, args.db)
    print(f"PA backend on http://{args.host}:{args.port} (db={args.db})")
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        httpd.shutdown()
        app.shutdown()


if __name__ == "__main__":
    main()
