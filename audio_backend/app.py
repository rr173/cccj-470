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
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

# -I 隔离模式下脚本目录不会自动进 sys.path，这里显式加入以便导入本地模块
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from db import connect, init_db
from service import AudioService, BadRequest, Conflict, NotFound


class App:
    def __init__(self, db_path: str) -> None:
        self.conn = connect(db_path)
        init_db(self.conn)
        self.service = AudioService(self.conn)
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
        app.conn.executescript(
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

    # ------------------------------------------------------------- 查询
    @r("GET", r"/state")
    def state(body, **_):
        return s.state_snapshot()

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
        path = self.path.split("?", 1)[0]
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
                result = handler(body, **match.groupdict())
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
