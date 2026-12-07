# -*- coding: utf-8 -*-
"""服务结算域：合同条款、现场观测修订、逐秒分配判定、结算单与行回执。

业务语义（对应需求）：

* 合同登记后条款固定：编号 / 服务商 / 已登记音源（复用 sources）/ 目标展区
  （复用 zones）/ 服务起止秒（整数秒、半开区间 [start,end)）/ 同时听到该源的
  最少展区数 min_zones / 优先级（越大越高）/ 每达标秒单价（正整数分）。
* 现场观测按报告编号提交，报告带修订号；更正/撤销必须指明当前修订（乐观锁）。
  补录可发生在结算之后；命令状态不能替代现场观测——本模块完全不读接线/命令表。
* 逐秒判定：
  - 同区同秒同源的多份报告只算一个展区；
  - 同区同秒观测指向不同源 -> 该区该秒冲突，不给任何合同计费；
  - 每秒把“当时生效”（start<=t<end）的合同按 (-priority, 合同编号) 排序；
  - 合同在自己的目标展区中找“该秒唯一听到本合同音源且未被高优先合同占用”的区，
    按展区编号字典序取用；可用数 >= min_zones 才计一个达标秒，且只占用前
    min_zones 个区；未达门槛不占区（多取的区留给低优先合同）；
  - 同一展区同一秒至多归一份合同。
* 分配是当前观测的纯函数：观测更正后整表重算，高优先合同释放展区会让低优先
  合同自动补达标（级联）。尚未结束的合同在任何结算时刻都参与竞争并占位。
* 出单按服务商 + 截止时刻 as_of：仅 end_sec<=as_of 的已结束合同可成行；
  已有 PENDING 待回执行的合同暂缓出新行；其余合同按
  delta = 最新应计 - 已成功结算净额 出一行（非零才出，负额即追回）。
  行金额、计费区间、采用的观测修订、逐秒分配依据在出单时冻结，原样可查。
* 每行可单独回执 success/failure：success 按原金额入已成功净额；
  failure 释放该行（终态），下次出单按最新应计重新核算。终态回执不可改写。
* 观测操作 / 出单 / 回执均以调用者业务编号幂等：同号同内容返回首次结果，
  同号异参拒绝。所有写操作与 AudioService 共用一把 RLock，并发请求的结果
  对应完整的办理顺序；全部记录落 SQLite，重启后可继续核对。
"""
from __future__ import annotations

import hashlib
import json
import threading
import time
import uuid
from contextlib import contextmanager
from typing import Any, Optional

from db import all_rows, one
from service import BadRequest, Conflict, NotFound

# ---------------------------------------------------------------------------
# 表结构
# ---------------------------------------------------------------------------

BILLING_SCHEMA = """
CREATE TABLE IF NOT EXISTS contracts (
    id TEXT PRIMARY KEY,                    -- 合同编号（登记后固定）
    provider TEXT NOT NULL,                 -- 服务商
    source_id TEXT NOT NULL REFERENCES sources(id),   -- 已登记音源
    zone_ids_json TEXT NOT NULL,             -- 目标展区编号列表（JSON 数组）
    start_sec INTEGER NOT NULL,              -- 服务起秒（含）
    end_sec INTEGER NOT NULL,               -- 服务止秒（不含，半开）
    min_zones INTEGER NOT NULL CHECK(min_zones >= 1),
    priority INTEGER NOT NULL,               -- 优先级，越大越高
    price_cents INTEGER NOT NULL CHECK(price_cents > 0), -- 每达标秒单价（正整数分）
    created_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_contracts_provider ON contracts(provider);

-- 现场观测报告（按报告编号；当前内容 + 当前修订号）
CREATE TABLE IF NOT EXISTS observation_reports (
    report_id TEXT PRIMARY KEY,              -- 报告编号
    zone_id TEXT NOT NULL REFERENCES zones(id),
    source_id TEXT NOT NULL REFERENCES sources(id),
    start_sec INTEGER NOT NULL,
    end_sec INTEGER NOT NULL,
    revision INTEGER NOT NULL DEFAULT 1,     -- 当前修订号（首次提交=1）
    status TEXT NOT NULL DEFAULT 'active',   -- active / revoked
    note TEXT NOT NULL DEFAULT '',
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL
);

-- 报告的每次修订（提交/更正/撤销），内容不可变，供结算行冻结“采用的观测修订”
CREATE TABLE IF NOT EXISTS observation_revisions (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    report_id TEXT NOT NULL REFERENCES observation_reports(report_id),
    revision INTEGER NOT NULL,
    kind TEXT NOT NULL,                      -- submit / correct / revoke
    zone_id TEXT NOT NULL,
    source_id TEXT NOT NULL,
    start_sec INTEGER NOT NULL,
    end_sec INTEGER NOT NULL,
    note TEXT NOT NULL DEFAULT '',
    biz_key TEXT NOT NULL,                   -- 该次操作的调用者业务编号
    created_at REAL NOT NULL,
    UNIQUE(report_id, revision)
);

-- 结算单（一次出单，编号即调用者提供的出单业务编号）
CREATE TABLE IF NOT EXISTS settlement_statements (
    id TEXT PRIMARY KEY,
    provider TEXT NOT NULL,
    as_of_sec INTEGER NOT NULL,              -- 截止时刻（秒）：仅 end<=as_of 的合同
    summary_json TEXT NOT NULL DEFAULT '{}',
    created_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_statements_provider ON settlement_statements(provider);

-- 结算行：一张单每份合同至多一行；出单时冻结全部核算依据
CREATE TABLE IF NOT EXISTS settlement_lines (
    id TEXT PRIMARY KEY,
    statement_id TEXT NOT NULL REFERENCES settlement_statements(id),
    contract_id TEXT NOT NULL REFERENCES contracts(id),
    provider TEXT NOT NULL,
    seq INTEGER NOT NULL,
    amount_cents INTEGER NOT NULL,           -- 正=应付，负=应追回
    status TEXT NOT NULL DEFAULT 'PENDING',  -- PENDING / SUCCESS / FAILED
    interval_json TEXT NOT NULL,             -- 冻结计费区间与达标秒数
    observations_json TEXT NOT NULL,         -- 冻结采用的观测修订快照
    basis_json TEXT NOT NULL,                -- 冻结逐秒分配依据
    accrued_cents_at_issue INTEGER NOT NULL,
    settled_cents_at_issue INTEGER NOT NULL,
    receipt_biz_key TEXT,
    receipt_result TEXT,                     -- success / failure
    receipt_note TEXT NOT NULL DEFAULT '',
    receipt_ts REAL,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL,
    UNIQUE(statement_id, contract_id)
);
CREATE INDEX IF NOT EXISTS idx_lines_contract ON settlement_lines(contract_id);
CREATE INDEX IF NOT EXISTS idx_lines_status ON settlement_lines(status);
CREATE INDEX IF NOT EXISTS idx_lines_statement ON settlement_lines(statement_id);

-- 调用者业务编号幂等台账：全局业务编号命名空间 + biz_key 唯一；
-- 请求哈希覆盖操作类型、路径参数与完整请求体，同号异参一律拒绝
CREATE TABLE IF NOT EXISTS idem_ops (
    scope TEXT NOT NULL DEFAULT 'billing',
    biz_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    response_json TEXT NOT NULL,
    created_at REAL NOT NULL,
    PRIMARY KEY(scope, biz_key)
);
"""

IDEM_SCOPE = "billing"

LINE_PENDING = "PENDING"
LINE_SUCCESS = "SUCCESS"
LINE_FAILED = "FAILED"
LINE_TERMINAL = (LINE_SUCCESS, LINE_FAILED)

REPORT_ACTIVE = "active"
REPORT_REVOKED = "revoked"

# 单条观测区间允许展开的最大秒数（防止异常大区间拖垮逐秒判定；开放日场景足够）
MAX_INTERVAL_SECONDS = 1_000_000


def init_billing_db(conn) -> None:
    conn.executescript(BILLING_SCHEMA)
    conn.commit()


def _canonical_hash(params: dict[str, Any]) -> str:
    raw = json.dumps(params, ensure_ascii=False, sort_keys=True,
                     separators=(",", ":"), default=str)
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def _biz_key(body: dict[str, Any], extra_aliases: tuple[str, ...] = ()) -> str:
    """从请求体取调用者业务编号；兼容常见字段名。"""
    for key in ("biz_id", "idempotency_key", "request_id", *extra_aliases):
        value = body.get(key)
        if isinstance(value, str) and value.strip():
            return value.strip()
    raise BadRequest(
        "请求体必须携带调用者提供的业务编号 biz_id"
        "（也接受 idempotency_key / request_id）")


def _uid(prefix: str) -> str:
    return f"{prefix}_{uuid.uuid4().hex[:12]}"


def _as_int_sec(value: Any, field: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise BadRequest(f"{field} 必须是整数秒")
    return value


# ---------------------------------------------------------------------------
# 逐秒分配引擎（纯读 + 内存计算）
# ---------------------------------------------------------------------------

def _load_contracts(conn) -> list[dict]:
    out = []
    for r in all_rows(conn, "SELECT * FROM contracts ORDER BY id"):
        d = dict(r)
        try:
            d["zone_ids"] = json.loads(d.pop("zone_ids_json"))
        except (ValueError, TypeError):
            d["zone_ids"] = []
        out.append(d)
    return out


def compute_allocation(conn) -> dict[str, Any]:
    """按当前全部有效观测重算逐秒分配。

    返回 {"seconds": [...], "accrual": {contract_id: {...}}}。
    这是“最新应计”和出单冻结依据的唯一计算来源，保证更正后全局一致重判。
    """
    contracts = _load_contracts(conn)
    reports = all_rows(
        conn,
        "SELECT * FROM observation_reports WHERE status=? ORDER BY report_id",
        (REPORT_ACTIVE,))

    # obs_sec[t][zone_id][source_id] = [(report_id, revision), ...]
    obs_sec: dict[int, dict[str, dict[str, list[tuple[str, int]]]]] = {}
    for r in reports:
        length = r["end_sec"] - r["start_sec"]
        if length <= 0 or length > MAX_INTERVAL_SECONDS:
            raise BadRequest(
                f"报告 {r['report_id']} 区间长度非法或超过上限 {MAX_INTERVAL_SECONDS} 秒")
        for t in range(r["start_sec"], r["end_sec"]):
            zone_map = obs_sec.setdefault(t, {})
            src_map = zone_map.setdefault(r["zone_id"], {})
            src_map.setdefault(r["source_id"], []).append(
                (r["report_id"], r["revision"]))

    seconds_out: list[dict[str, Any]] = []
    accrual: dict[str, dict[str, Any]] = {
        c["id"]: {"contract": c, "qualifying_seconds": [], "decisions": {}}
        for c in contracts
    }

    for t in sorted(obs_sec):
        # --- 该秒每个展区的观测裁决：唯一源 or 异源冲突 ---
        zones_state: dict[str, Any] = {}
        for zid, src_map in obs_sec[t].items():
            if len(src_map) == 1:
                src_id, evidence = next(iter(src_map.items()))
                # 同源多报告只算一个展区；证据保留全部报告及修订
                uniq_ev = sorted(set(evidence))
                zones_state[zid] = {
                    "zone_id": zid, "conflict": False, "source_id": src_id,
                    "evidence": [{"report_id": rid, "revision": rev}
                                 for rid, rev in uniq_ev],
                }
            else:
                zones_state[zid] = {
                    "zone_id": zid, "conflict": True, "source_id": None,
                    "sources": {
                        src_id: [{"report_id": rid, "revision": rev}
                                 for rid, rev in sorted(set(ev))]
                        for src_id, ev in sorted(src_map.items())},
                }

        # --- 当时生效的合同：优先级降序，同级合同编号字典序 ---
        effective = [c for c in contracts
                     if c["start_sec"] <= t < c["end_sec"]]
        effective.sort(key=lambda c: (-int(c["priority"]), c["id"]))

        occupied: dict[str, str] = {}   # zone_id -> 已占用它的合同 id
        contract_recs: list[dict[str, Any]] = []

        for c in effective:
            cid = c["id"]
            matching = [z for z in c["zone_ids"]
                        if z in zones_state
                        and not zones_state[z]["conflict"]
                        and zones_state[z]["source_id"] == c["source_id"]]
            matching_sorted = sorted(matching)
            taken = [{"zone_id": z, "taken_by": occupied[z]}
                     for z in matching_sorted if z in occupied]
            free = [z for z in matching_sorted if z not in occupied]
            qualifies = len(free) >= int(c["min_zones"])
            assigned = free[:int(c["min_zones"])] if qualifies else []
            if qualifies:
                for z in assigned:
                    occupied[z] = cid

            assigned_evidence = [
                {"zone_id": z, "source_id": c["source_id"],
                 "evidence": zones_state[z]["evidence"]}
                for z in assigned
            ]
            rec = {
                "sec": t,
                "contract_id": cid,
                "provider": c["provider"],
                "priority": int(c["priority"]),
                "source_id": c["source_id"],
                "threshold_zones": int(c["min_zones"]),
                "qualifies": qualifies,
                "matching_zones": matching_sorted,
                "taken_zones": taken,
                "assigned_zones": assigned,
                "free_unused_zones": [z for z in free if z not in assigned],
                "assigned_evidence": assigned_evidence,
            }
            contract_recs.append(rec)
            if cid in accrual:
                accrual[cid]["decisions"][t] = rec
                if qualifies:
                    accrual[cid]["qualifying_seconds"].append(t)

        seconds_out.append({
            "sec": t,
            "zones": list(zones_state.values()),
            "contracts": contract_recs,
            "occupied": [{"zone_id": z, "contract_id": cid}
                         for z, cid in sorted(occupied.items())],
        })

    for cid, a in accrual.items():
        price = int(a["contract"]["price_cents"])
        a["accrued_cents"] = len(a["qualifying_seconds"]) * price
    return {"seconds": seconds_out, "accrual": accrual}


# ---------------------------------------------------------------------------
# 服务
# ---------------------------------------------------------------------------

class BillingService:
    def __init__(self, conn, lock: Optional[threading.RLock] = None) -> None:
        self.conn = conn
        # 与 AudioService 共用同一把锁：更正 / 出单 / 回执与现场接线写操作
        # 在线程层面线性化，并发结果对应完整办理顺序。
        self.lock = lock or threading.RLock()

    @contextmanager
    def _transaction(self):
        try:
            yield
            self.conn.commit()
        except Exception:
            self.conn.rollback()
            raise

    # ------------------------------------------------------------- 幂等台账
    def _idem_replay(self, biz_key: str,
                     params: dict[str, Any]) -> Optional[dict]:
        row = one(self.conn,
                  "SELECT request_hash, response_json FROM idem_ops "
                  "WHERE scope=? AND biz_key=?", (IDEM_SCOPE, biz_key))
        if row is None:
            return None
        h = _canonical_hash(params)
        if row["request_hash"] != h:
            raise Conflict({
                "error": "idempotency_param_mismatch",
                "biz_id": biz_key,
                "detail": "同一业务编号携带了不同参数（或用于不同操作），"
                          "拒绝复用；请使用新的业务编号",
            })
        return json.loads(row["response_json"])

    def _idem_store(self, biz_key: str,
                    params: dict[str, Any], response: dict) -> None:
        self.conn.execute(
            "INSERT INTO idem_ops(scope,biz_key,request_hash,response_json,created_at)"
            " VALUES(?,?,?,?,?)",
            (IDEM_SCOPE, biz_key, _canonical_hash(params),
             json.dumps(response, ensure_ascii=False), time.time()))

    def _idem_call(self, biz_key: str, params: dict[str, Any], fn) -> dict:
        """锁内调用：命中同号同内容 -> 首次结果；否则执行 fn 并登记首次结果。"""
        cached = self._idem_replay(biz_key, params)
        if cached is not None:
            return cached
        result = fn()
        self._idem_store(biz_key, params, result)
        return result

    # ------------------------------------------------------------- 合同登记
    def register_contract(self, body: dict) -> dict:
        with self.lock, self._transaction():
            cid = body.get("id")
            provider = body.get("provider")
            source_id = body.get("source_id")
            zone_ids = body.get("zone_ids")
            if not isinstance(cid, str) or not cid:
                raise BadRequest("合同编号 id 不能为空")
            if not isinstance(provider, str) or not provider.strip():
                raise BadRequest("服务商 provider 不能为空")
            if not isinstance(source_id, str) or not source_id:
                raise BadRequest("source_id 不能为空")
            if not isinstance(zone_ids, list) or not zone_ids or \
                    not all(isinstance(z, str) and z for z in zone_ids):
                raise BadRequest("zone_ids 必须是非空字符串数组")
            if len(set(zone_ids)) != len(zone_ids):
                raise BadRequest("zone_ids 不能重复")
            start = _as_int_sec(body.get("start_sec"), "start_sec")
            end = _as_int_sec(body.get("end_sec"), "end_sec")
            if start >= end:
                raise BadRequest("服务区间必须满足 start_sec < end_sec（半开区间）")
            min_zones = body.get("min_zones")
            if isinstance(min_zones, bool) or not isinstance(min_zones, int) \
                    or min_zones < 1:
                raise BadRequest("min_zones 必须是正整数")
            if min_zones > len(zone_ids):
                raise BadRequest(
                    f"min_zones={min_zones} 大于目标展区数 {len(zone_ids)}，"
                    "合同永远无法达标")
            priority = body.get("priority")
            if isinstance(priority, bool) or not isinstance(priority, int):
                raise BadRequest("priority 必须是整数（越大优先级越高）")
            price = body.get("price_cents")
            if isinstance(price, bool) or not isinstance(price, int) or price <= 0:
                raise BadRequest("price_cents 必须是正整数（分/达标秒）")
            if one(self.conn, "SELECT 1 FROM contracts WHERE id=?", (cid,)):
                raise Conflict({"error": "contract_exists", "contract_id": cid,
                                "detail": f"合同 {cid} 已登记，条款固定不可修改"})
            if one(self.conn, "SELECT 1 FROM sources WHERE id=?", (source_id,)) is None:
                raise BadRequest(f"已登记音源 {source_id} 不存在，请先 POST /sources")
            missing = [z for z in zone_ids
                       if one(self.conn, "SELECT 1 FROM zones WHERE id=?", (z,)) is None]
            if missing:
                raise BadRequest(f"目标展区不存在：{missing}，请先 POST /zones")

            self.conn.execute(
                "INSERT INTO contracts(id,provider,source_id,zone_ids_json,"
                "start_sec,end_sec,min_zones,priority,price_cents,created_at)"
                " VALUES(?,?,?,?,?,?,?,?,?,?)",
                (cid, provider.strip(), source_id, json.dumps(zone_ids, ensure_ascii=False),
                 start, end, min_zones, priority, price, time.time()))
            self.conn.execute(
                "INSERT INTO events(ts,type,ref,message) VALUES(?,?,?,?)",
                (time.time(), "contract.register", cid,
                 f"登记服务合同 {cid}：服务商 {provider}，音源 {source_id}，"
                 f"目标区 {zone_ids}，区间 [{start},{end})，门槛 {min_zones} 区，"
                 f"优先级 {priority}，单价 {price} 分/达标秒（条款固定）"))
            return {"contract": self.get_contract(cid)["contract"], "registered": True}

    def list_contracts(self, provider: Optional[str] = None) -> dict:
        with self.lock:
            sql = "SELECT * FROM contracts"
            params: tuple = ()
            if provider:
                sql += " WHERE provider=?"
                params = (provider,)
            sql += " ORDER BY id"
            return {"contracts": [self._contract_dict(r) for r in all_rows(self.conn, sql, params)]}

    def get_contract(self, contract_id: str) -> dict:
        with self.lock:
            row = one(self.conn, "SELECT * FROM contracts WHERE id=?", (contract_id,))
            if row is None:
                raise NotFound(f"合同 {contract_id} 不存在")
            return {"contract": self._contract_dict(row)}

    def _contract_dict(self, row) -> dict:
        d = dict(row)
        d["zone_ids"] = json.loads(d.pop("zone_ids_json"))
        return d

    # ------------------------------------------------------------- 观测报告
    def submit_observation(self, body: dict) -> dict:
        with self.lock, self._transaction():
            biz_key = _biz_key(body)
            params = {"kind": "observation_submit", "body": body}

            def do() -> dict:
                report_id = body.get("report_id")
                zone_id = body.get("zone_id")
                source_id = body.get("source_id")
                if not isinstance(report_id, str) or not report_id:
                    raise BadRequest("report_id（报告编号）不能为空")
                if not isinstance(zone_id, str) or not zone_id:
                    raise BadRequest("zone_id 不能为空")
                if not isinstance(source_id, str) or not source_id:
                    raise BadRequest("source_id 不能为空")
                start = _as_int_sec(body.get("start_sec"), "start_sec")
                end = _as_int_sec(body.get("end_sec"), "end_sec")
                note = str(body.get("note", ""))
                if start >= end:
                    raise BadRequest("观测区间必须满足 start_sec < end_sec（半开区间）")
                if end - start > MAX_INTERVAL_SECONDS:
                    raise BadRequest(f"观测区间长度超过上限 {MAX_INTERVAL_SECONDS} 秒")
                if one(self.conn, "SELECT 1 FROM zones WHERE id=?", (zone_id,)) is None:
                    raise BadRequest(f"展区 {zone_id} 不存在")
                if one(self.conn, "SELECT 1 FROM sources WHERE id=?", (source_id,)) is None:
                    raise BadRequest(f"音源 {source_id} 不存在")
                if one(self.conn, "SELECT 1 FROM observation_reports WHERE report_id=?",
                       (report_id,)):
                    raise Conflict({"error": "report_exists", "report_id": report_id,
                                    "detail": "报告编号已存在；内容变更请走 /correct 并带当前修订号"})
                now = time.time()
                self.conn.execute(
                    "INSERT INTO observation_reports(report_id,zone_id,source_id,"
                    "start_sec,end_sec,revision,status,note,created_at,updated_at)"
                    " VALUES(?,?,?,?,?,1,?,?,?,?)",
                    (report_id, zone_id, source_id, start, end,
                     REPORT_ACTIVE, note, now, now))
                self.conn.execute(
                    "INSERT INTO observation_revisions(report_id,revision,kind,zone_id,"
                    "source_id,start_sec,end_sec,note,biz_key,created_at)"
                    " VALUES(?,1,'submit',?,?,?,?,?,?,?)",
                    (report_id, zone_id, source_id, start, end, note, biz_key, now))
                self.conn.execute(
                    "INSERT INTO events(ts,type,ref,message) VALUES(?,?,?,?)",
                    (now, "observation.submit", report_id,
                     f"现场报告 {report_id}：展区 {zone_id} 听到音源 {source_id}，"
                     f"秒区间 [{start},{end})（业务编号 {biz_key}）"))
                return {"report": self._report_dict(
                    one(self.conn, "SELECT * FROM observation_reports WHERE report_id=?",
                        (report_id,))),
                    "revision": 1, "created": True}

            return self._idem_call(biz_key, params, do)

    def correct_observation(self, report_id: str, body: dict) -> dict:
        with self.lock, self._transaction():
            biz_key = _biz_key(body)
            params = {"kind": "observation_correct", "report_id": report_id,
                      "body": body}

            def do() -> dict:
                rep = one(self.conn,
                          "SELECT * FROM observation_reports WHERE report_id=?",
                          (report_id,))
                if rep is None:
                    raise NotFound(f"报告 {report_id} 不存在")
                if rep["status"] != REPORT_ACTIVE:
                    raise Conflict({"error": "report_not_active", "report_id": report_id,
                                    "status": rep["status"],
                                    "detail": "已撤销的报告不能更正"})
                expected = body.get("expected_revision")
                if isinstance(expected, bool) or not isinstance(expected, int):
                    raise BadRequest("expected_revision 必须是该报告的当前修订号（整数）")
                if expected != rep["revision"]:
                    raise Conflict({
                        "error": "revision_conflict", "report_id": report_id,
                        "expected_revision": expected,
                        "current_revision": rep["revision"],
                        "detail": "更正须指明报告的当前修订；请刷新后基于最新修订提交",
                    })
                zone_id = body.get("zone_id", rep["zone_id"])
                source_id = body.get("source_id", rep["source_id"])
                start = body.get("start_sec", rep["start_sec"])
                end = body.get("end_sec", rep["end_sec"])
                note = str(body.get("note", rep["note"]))
                if not isinstance(zone_id, str) or not zone_id:
                    raise BadRequest("zone_id 不能为空")
                if not isinstance(source_id, str) or not source_id:
                    raise BadRequest("source_id 不能为空")
                start = _as_int_sec(start, "start_sec")
                end = _as_int_sec(end, "end_sec")
                if start >= end:
                    raise BadRequest("观测区间必须满足 start_sec < end_sec（半开区间）")
                if end - start > MAX_INTERVAL_SECONDS:
                    raise BadRequest(f"观测区间长度超过上限 {MAX_INTERVAL_SECONDS} 秒")
                if one(self.conn, "SELECT 1 FROM zones WHERE id=?", (zone_id,)) is None:
                    raise BadRequest(f"展区 {zone_id} 不存在")
                if one(self.conn, "SELECT 1 FROM sources WHERE id=?", (source_id,)) is None:
                    raise BadRequest(f"音源 {source_id} 不存在")
                new_rev = rep["revision"] + 1
                now = time.time()
                self.conn.execute(
                    "UPDATE observation_reports SET zone_id=?,source_id=?,"
                    "start_sec=?,end_sec=?,revision=?,note=?,updated_at=? "
                    "WHERE report_id=?",
                    (zone_id, source_id, start, end, new_rev, note, now, report_id))
                self.conn.execute(
                    "INSERT INTO observation_revisions(report_id,revision,kind,zone_id,"
                    "source_id,start_sec,end_sec,note,biz_key,created_at)"
                    " VALUES(?,?,'correct',?,?,?,?,?,?,?)",
                    (report_id, new_rev, zone_id, source_id, start, end, note,
                     biz_key, now))
                self.conn.execute(
                    "INSERT INTO events(ts,type,ref,message) VALUES(?,?,?,?)",
                    (now, "observation.correct", report_id,
                     f"报告 {report_id} 修订 {rep['revision']} -> {new_rev}："
                     f"展区 {zone_id} 音源 {source_id} 区间 [{start},{end})"
                     f"（业务编号 {biz_key}）；应计将按最新观测重判"))
                return {"report": self._report_dict(
                    one(self.conn, "SELECT * FROM observation_reports WHERE report_id=?",
                        (report_id,))),
                    "previous_revision": rep["revision"], "revision": new_rev,
                    "corrected": True}

            return self._idem_call(biz_key, params, do)

    def revoke_observation(self, report_id: str, body: dict) -> dict:
        with self.lock, self._transaction():
            biz_key = _biz_key(body)
            params = {"kind": "observation_revoke", "report_id": report_id,
                      "body": body}

            def do() -> dict:
                rep = one(self.conn,
                          "SELECT * FROM observation_reports WHERE report_id=?",
                          (report_id,))
                if rep is None:
                    raise NotFound(f"报告 {report_id} 不存在")
                if rep["status"] != REPORT_ACTIVE:
                    raise Conflict({"error": "report_not_active", "report_id": report_id,
                                    "status": rep["status"],
                                    "detail": "报告已撤销，不能重复撤销"})
                expected = body.get("expected_revision")
                if isinstance(expected, bool) or not isinstance(expected, int):
                    raise BadRequest("expected_revision 必须是该报告的当前修订号（整数）")
                if expected != rep["revision"]:
                    raise Conflict({
                        "error": "revision_conflict", "report_id": report_id,
                        "expected_revision": expected,
                        "current_revision": rep["revision"],
                        "detail": "撤销须指明报告的当前修订；请刷新后重试",
                    })
                new_rev = rep["revision"] + 1
                now = time.time()
                self.conn.execute(
                    "UPDATE observation_reports SET status=?,revision=?,"
                    "updated_at=? WHERE report_id=?",
                    (REPORT_REVOKED, new_rev, now, report_id))
                # 撤销修订保留撤销前的观测内容快照
                self.conn.execute(
                    "INSERT INTO observation_revisions(report_id,revision,kind,zone_id,"
                    "source_id,start_sec,end_sec,note,biz_key,created_at)"
                    " VALUES(?,?,'revoke',?,?,?,?,?,?,?)",
                    (report_id, new_rev, rep["zone_id"], rep["source_id"],
                     rep["start_sec"], rep["end_sec"],
                     body.get("note", rep["note"]), biz_key, now))
                self.conn.execute(
                    "INSERT INTO events(ts,type,ref,message) VALUES(?,?,?,?)",
                    (now, "observation.revoke", report_id,
                     f"报告 {report_id} 修订 {rep['revision']} -> {new_rev} 被撤销"
                     f"（业务编号 {biz_key}）；相关合同应计将重判"))
                return {"report": self._report_dict(
                    one(self.conn, "SELECT * FROM observation_reports WHERE report_id=?",
                        (report_id,))),
                    "previous_revision": rep["revision"], "revision": new_rev,
                    "revoked": True}

            return self._idem_call(biz_key, params, do)

    def list_observations(self, report_id: Optional[str] = None) -> dict:
        with self.lock:
            if report_id:
                rep = one(self.conn,
                          "SELECT * FROM observation_reports WHERE report_id=?",
                          (report_id,))
                if rep is None:
                    raise NotFound(f"报告 {report_id} 不存在")
                revs = all_rows(
                    self.conn,
                    "SELECT * FROM observation_revisions WHERE report_id=? ORDER BY revision",
                    (report_id,))
                return {"report": self._report_dict(rep),
                        "revisions": [dict(r) for r in revs]}
            reps = all_rows(
                self.conn,
                "SELECT * FROM observation_reports ORDER BY report_id")
            return {"reports": [self._report_dict(r) for r in reps]}

    @staticmethod
    def _report_dict(row) -> dict:
        return dict(row)

    # ------------------------------------------------------------- 核对查询
    def contract_accrual(self, contract_id: str) -> dict:
        with self.lock:
            crow = one(self.conn, "SELECT * FROM contracts WHERE id=?", (contract_id,))
            if crow is None:
                raise NotFound(f"合同 {contract_id} 不存在")
            contract = self._contract_dict(crow)
            alloc = compute_allocation(self.conn)
            a = alloc["accrual"].get(contract_id)
            if a is None:
                # 合同存在但引擎未装载（不应发生），兜底重算
                a = {"qualifying_seconds": [], "decisions": {}, "accrued_cents": 0}
            basis = [a["decisions"][t] for t in a["qualifying_seconds"]]
            considered = [rec for t, rec in sorted(a["decisions"].items())]
            return {
                "contract": contract,
                "unit_price_cents": contract["price_cents"],
                "qualifying_second_count": len(a["qualifying_seconds"]),
                "accrued_cents": a["accrued_cents"],
                "qualifying_seconds": a["qualifying_seconds"],
                "basis": basis,
                "second_decisions": considered,
                "note": "应计=达标秒数×单价；basis 逐秒给出取用展区与所采用的报告修订",
            }

    def provider_reconciliation(self, provider: str,
                                as_of: Optional[int] = None) -> dict:
        """逐合同核对：最新应计 / 已成功结算净额 / 待回执金额 / 差额 / 行明细。"""
        with self.lock:
            if as_of is not None and (isinstance(as_of, bool)
                                       or not isinstance(as_of, int)):
                raise BadRequest("as_of 必须是整数秒")
            alloc = compute_allocation(self.conn)
            crows = all_rows(
                self.conn, "SELECT * FROM contracts WHERE provider=? ORDER BY id",
                (provider,))
            if not crows:
                raise NotFound(f"服务商 {provider} 名下没有合同")
            items = []
            tot_accrued = tot_settled = tot_pending = 0
            for crow in crows:
                c = self._contract_dict(crow)
                cid = c["id"]
                accrued = alloc["accrual"][cid]["accrued_cents"]
                lrows = all_rows(
                    self.conn,
                    "SELECT l.*, s.provider AS stmt_provider, s.as_of_sec AS stmt_as_of "
                    "FROM settlement_lines l JOIN settlement_statements s "
                    "ON l.statement_id=s.id WHERE l.contract_id=? "
                    "ORDER BY l.seq, l.created_at", (cid,))
                lines = [self._line_dict(r) for r in lrows]
                settled = sum(l["amount_cents"] for l in lines
                              if l["status"] == LINE_SUCCESS)
                pending = sum(l["amount_cents"] for l in lines
                              if l["status"] == LINE_PENDING)
                failed_count = sum(1 for l in lines if l["status"] == LINE_FAILED)
                pending_ids = [l["id"] for l in lines if l["status"] == LINE_PENDING]
                delta = accrued - settled
                ended = as_of is None or c["end_sec"] <= as_of
                items.append({
                    "contract": c,
                    "ended": c["end_sec"] <= (as_of if as_of is not None
                                              else c["end_sec"]),
                    "eligible_for_as_of": ended,
                    "accrued_cents": accrued,
                    "settled_net_cents": settled,
                    "pending_receipt_cents": pending,
                    "delta_cents": delta,
                    "has_pending_line": bool(pending_ids),
                    "pending_line_ids": pending_ids,
                    "failed_line_count": failed_count,
                    "lines": lines,
                })
                tot_accrued += accrued
                tot_settled += settled
                tot_pending += pending
            return {
                "provider": provider,
                "as_of_sec": as_of,
                "totals": {
                    "accrued_cents": tot_accrued,
                    "settled_net_cents": tot_settled,
                    "pending_receipt_cents": tot_pending,
                    "delta_cents": tot_accrued - tot_settled,
                },
                "contracts": items,
            }

    def allocation_snapshot(self) -> dict:
        with self.lock:
            return compute_allocation(self.conn)

    # ------------------------------------------------------------- 出单
    def issue_statement(self, body: dict) -> dict:
        with self.lock, self._transaction():
            biz_key = _biz_key(body, extra_aliases=("statement_id",))
            provider = body.get("provider")
            as_of = body.get("as_of")
            if not isinstance(provider, str) or not provider.strip():
                raise BadRequest("provider 不能为空")
            as_of = _as_int_sec(as_of, "as_of")
            params = {"kind": "statement_issue", "body": body}

            def do() -> dict:
                stmt_id = biz_key  # 调用者业务编号即结算单编号
                if one(self.conn,
                       "SELECT 1 FROM settlement_statements WHERE id=?", (stmt_id,)):
                    # 正常情况下幂等台账会先命中；这里兜底防直接写冲突
                    raise Conflict({"error": "statement_exists", "statement_id": stmt_id})
                crows = all_rows(
                    self.conn,
                    "SELECT * FROM contracts WHERE provider=? AND end_sec<=? ORDER BY id",
                    (provider.strip(), as_of))
                if not crows:
                    raise BadRequest(
                        f"服务商 {provider} 在截止秒 {as_of} 之前没有已结束合同"
                        "（合同须满足 end_sec<=as_of）")

                alloc = compute_allocation(self.conn)
                lines_out: list[dict] = []
                line_inserts: list[tuple] = []
                deferred: list[dict] = []
                no_change: list[dict] = []
                seq = 0
                now = time.time()

                for crow in crows:
                    c = self._contract_dict(crow)
                    cid = c["id"]
                    pending_rows = all_rows(
                        self.conn,
                        "SELECT id, amount_cents FROM settlement_lines "
                        "WHERE contract_id=? AND status=?", (cid, LINE_PENDING))
                    if pending_rows:
                        # 已有待回执行：暂缓出新行（旧行金额仍在等回执）
                        deferred.append({
                            "contract_id": cid,
                            "reason": "pending_receipt",
                            "pending_line_ids": [r["id"] for r in pending_rows],
                            "pending_amount_cents": sum(r["amount_cents"]
                                                         for r in pending_rows),
                        })
                        continue
                    settled_row = one(
                        self.conn,
                        "SELECT COALESCE(SUM(amount_cents),0) AS s FROM settlement_lines "
                        "WHERE contract_id=? AND status=?", (cid, LINE_SUCCESS))
                    settled = int(settled_row["s"])
                    accrued = int(alloc["accrual"][cid]["accrued_cents"])
                    delta = accrued - settled
                    if delta == 0:
                        no_change.append({"contract_id": cid,
                                          "accrued_cents": accrued,
                                          "settled_net_cents": settled})
                        continue

                    seq += 1
                    line_id = _uid("sl")
                    a = alloc["accrual"][cid]
                    qual_recs = [a["decisions"][t] for t in a["qualifying_seconds"]]
                    # 收集本行实际采用的 (报告, 修订)，并冻结当时不可变的修订内容
                    used_refs: set[tuple[str, int]] = set()
                    for rec in qual_recs:
                        for az in rec["assigned_evidence"]:
                            for ev in az["evidence"]:
                                used_refs.add((ev["report_id"], ev["revision"]))
                    obs_snapshot = []
                    for rid, rev in sorted(used_refs):
                        rv = one(self.conn,
                                 "SELECT report_id,revision,kind,zone_id,source_id,"
                                 "start_sec,end_sec,biz_key,created_at "
                                 "FROM observation_revisions "
                                 "WHERE report_id=? AND revision=?", (rid, rev))
                        if rv is not None:
                            obs_snapshot.append(dict(rv))
                        else:  # 理论不可达：修订只增不删
                            obs_snapshot.append({"report_id": rid, "revision": rev})
                    interval_snapshot = {
                        "contract_id": cid,
                        "service_start_sec": c["start_sec"],
                        "service_end_sec": c["end_sec"],
                        "half_open": True,
                        "as_of_sec": as_of,
                        "qualifying_second_count": len(a["qualifying_seconds"]),
                        "qualifying_seconds": a["qualifying_seconds"],
                        "unit_price_cents": c["price_cents"],
                        "amount_cents": delta,
                    }
                    basis_snapshot = {
                        "rule": "priority DESC, contract_id ASC; "
                                "zones lexicographic; same zone-second to one contract; "
                                "conflicting-source zone-second billed to none",
                        "priority": c["priority"],
                        "min_zones": c["min_zones"],
                        "source_id": c["source_id"],
                        "target_zone_ids": c["zone_ids"],
                        "per_second": qual_recs,
                    }
                    line_inserts.append((
                        line_id, stmt_id, cid, provider.strip(), seq, delta,
                        LINE_PENDING,
                        json.dumps(interval_snapshot, ensure_ascii=False),
                        json.dumps(obs_snapshot, ensure_ascii=False),
                        json.dumps(basis_snapshot, ensure_ascii=False),
                        accrued, settled, "", now, now))
                    lines_out.append({
                        "id": line_id, "statement_id": stmt_id, "contract_id": cid,
                        "provider": provider.strip(), "seq": seq,
                        "amount_cents": delta, "status": LINE_PENDING,
                        "interval": interval_snapshot,
                        "observations": obs_snapshot,
                        "basis": basis_snapshot,
                        "accrued_cents_at_issue": accrued,
                        "settled_cents_at_issue": settled,
                    })

                summary = {"line_count": len(lines_out),
                            "deferred": deferred, "no_change": no_change,
                            "total_amount_cents": sum(l["amount_cents"]
                                                      for l in lines_out)}
                # 先落结算单父行，再落结算行（外键约束）
                self.conn.execute(
                    "INSERT INTO settlement_statements(id,provider,as_of_sec,"
                    "summary_json,created_at) VALUES(?,?,?,?,?)",
                    (stmt_id, provider.strip(), as_of,
                     json.dumps(summary, ensure_ascii=False), now))
                self.conn.executemany(
                    "INSERT INTO settlement_lines(id,statement_id,contract_id,"
                    "provider,seq,amount_cents,status,interval_json,"
                    "observations_json,basis_json,accrued_cents_at_issue,"
                    "settled_cents_at_issue,receipt_note,created_at,updated_at)"
                    " VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)", line_inserts)
                self.conn.execute(
                    "INSERT INTO events(ts,type,ref,message) VALUES(?,?,?,?)",
                    (now, "settlement.issue", stmt_id,
                     f"出单 {stmt_id}：服务商 {provider} 截止 {as_of}，"
                     f"新行 {len(lines_out)} 条（合计 {summary['total_amount_cents']} 分，"
                     f"追回负额随行），暂缓 {len(deferred)} 份待回执合同，"
                     f"无差额 {len(no_change)} 份"))
                return {
                    "statement": {
                        "id": stmt_id, "provider": provider.strip(),
                        "as_of_sec": as_of, "status": "issued",
                        "summary": summary, "created_at": now,
                        "lines": lines_out,
                    },
                    "issued": True,
                }

            return self._idem_call(biz_key, params, do)

    def list_statements(self, provider: Optional[str] = None) -> dict:
        with self.lock:
            sql = "SELECT * FROM settlement_statements"
            params: tuple = ()
            if provider:
                sql += " WHERE provider=?"
                params = (provider,)
            sql += " ORDER BY created_at, id"
            stmts = all_rows(self.conn, sql, params)
            return {"statements": [self._statement_dict(r) for r in stmts]}

    def get_statement(self, statement_id: str) -> dict:
        with self.lock:
            row = one(self.conn,
                      "SELECT * FROM settlement_statements WHERE id=?",
                      (statement_id,))
            if row is None:
                raise NotFound(f"结算单 {statement_id} 不存在")
            return {"statement": self._statement_dict(row)}

    def get_line(self, line_id: str) -> dict:
        with self.lock:
            row = one(self.conn,
                      "SELECT * FROM settlement_lines WHERE id=?", (line_id,))
            if row is None:
                raise NotFound(f"结算行 {line_id} 不存在")
            return {"line": self._line_dict(row)}

    def _statement_dict(self, row) -> dict:
        d = dict(row)
        d["summary"] = json.loads(d.pop("summary_json") or "{}")
        lines = all_rows(
            self.conn,
            "SELECT * FROM settlement_lines WHERE statement_id=? ORDER BY seq, id",
            (row["id"],))
        d["lines"] = [self._line_dict(l) for l in lines]
        return d

    @staticmethod
    def _line_dict(row) -> dict:
        d = dict(row)
        d["interval"] = json.loads(d.pop("interval_json"))
        d["observations"] = json.loads(d.pop("observations_json"))
        d["basis"] = json.loads(d.pop("basis_json"))
        return d

    # ------------------------------------------------------------- 行回执
    def feedback_line(self, line_id: str, body: dict) -> dict:
        with self.lock, self._transaction():
            biz_key = _biz_key(body, extra_aliases=("receipt_id",))
            result = body.get("result")
            if result not in ("success", "failure"):
                raise BadRequest("result 只能是 success 或 failure")
            note = str(body.get("note", ""))
            params = {"kind": "line_receipt", "line_id": line_id, "body": body}

            def do() -> dict:
                line = one(self.conn,
                           "SELECT * FROM settlement_lines WHERE id=?", (line_id,))
                if line is None:
                    raise NotFound(f"结算行 {line_id} 不存在")
                if line["status"] != LINE_PENDING:
                    # 终态回执不能改写：换业务编号也不行
                    raise Conflict({
                        "error": "line_terminal", "line_id": line_id,
                        "status": line["status"],
                        "receipt_biz_key": line["receipt_biz_key"],
                        "detail": "该行已有终态回执，不能改写；失败行已释放，"
                                  "请对最新出单的新行回执",
                    })
                new_status = LINE_SUCCESS if result == "success" else LINE_FAILED
                now = time.time()
                self.conn.execute(
                    "UPDATE settlement_lines SET status=?,receipt_biz_key=?,"
                    "receipt_result=?,receipt_note=?,receipt_ts=?,updated_at=? "
                    "WHERE id=?",
                    (new_status, biz_key, result, note, now, now, line_id))
                action = ("成功按原金额入账" if result == "success"
                          else "失败释放该行，下次出单按最新应计额核算")
                self.conn.execute(
                    "INSERT INTO events(ts,type,ref,message) VALUES(?,?,?,?)",
                    (now, "settlement.receipt", line_id,
                     f"结算行 {line_id}（合同 {line['contract_id']}，"
                     f"金额 {line['amount_cents']} 分）回执 {result}（业务编号 "
                     f"{biz_key}）：{action}"))
                fresh = one(self.conn,
                            "SELECT * FROM settlement_lines WHERE id=?", (line_id,))
                return {"line": self._line_dict(fresh), "receipt_accepted": True,
                        "result": result, "effect": action}

            return self._idem_call(biz_key, params, do)
