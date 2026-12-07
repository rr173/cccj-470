# -*- coding: utf-8 -*-
"""SQLite 持久层：建表与通用访问助手。

只用标准库 sqlite3。所有表都带状态/时间字段，方便复盘迟到确认、
主控超时、静音未完成等现场现象。
"""
from __future__ import annotations

import sqlite3
import time
from typing import Any, Iterable, Optional

SCHEMA = """
CREATE TABLE IF NOT EXISTS zones (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    delay_limit_ms INTEGER NOT NULL,          -- 该展区可接受的最大端到端延时
    created_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS relays (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    created_at REAL NOT NULL
);

-- 串音互斥组：成员是 relay / path / zone，组内不允许同时存在不同源的活跃放音
CREATE TABLE IF NOT EXISTS xtalk_groups (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    created_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS xtalk_members (
    group_id TEXT NOT NULL REFERENCES xtalk_groups(id),
    member_type TEXT NOT NULL CHECK(member_type IN ('relay','path','zone')),
    member_id TEXT NOT NULL,
    PRIMARY KEY(group_id, member_type, member_id)
);

-- 讲解源（讲解员自己的扩声源）
CREATE TABLE IF NOT EXISTS sources (
    id TEXT PRIMARY KEY,
    kind TEXT NOT NULL DEFAULT 'guide',      -- guide(讲解) / master(主控插播)
    language TEXT,
    created_at REAL NOT NULL
);

-- 讲解员：当前归属展区与语种；退出后 current_zone 置空
CREATE TABLE IF NOT EXISTS guides (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    source_id TEXT REFERENCES sources(id),
    language TEXT NOT NULL,
    current_zone TEXT REFERENCES zones(id),  -- 退出或迁走后可能为 NULL/变更
    active INTEGER NOT NULL DEFAULT 1,
    updated_at REAL NOT NULL
);

-- 有方向、有延时的音频通路（source 节点 -> zone 节点的单跳通路；
-- 多跳时把沿途中继写在 relays_csv 里，延时为逐跳之和由登记方直接给出）
CREATE TABLE IF NOT EXISTS paths (
    id TEXT PRIMARY KEY,
    src_node TEXT NOT NULL,
    dst_node TEXT NOT NULL,
    delay_ms INTEGER NOT NULL CHECK(delay_ms >= 0),
    relays_csv TEXT NOT NULL DEFAULT '',
    created_at REAL NOT NULL
);

-- 某展区能接受哪些语种的哪些源（多语音源准入）
CREATE TABLE IF NOT EXISTS zone_sources (
    zone_id TEXT NOT NULL REFERENCES zones(id),
    source_id TEXT NOT NULL REFERENCES sources(id),
    PRIMARY KEY(zone_id, source_id)
);

-- 一次接线尝试（一个“绑定”：把某源接到某区功放），含状态机
CREATE TABLE IF NOT EXISTS bindings (
    id TEXT PRIMARY KEY,
    interruption_id TEXT,                    -- 普通接线为 NULL
    zone_id TEXT NOT NULL,
    source_id TEXT NOT NULL,
    path_id TEXT,                            -- 规划选中的通路
    kind TEXT NOT NULL,                      -- normal / interruption / restore
    status TEXT NOT NULL,                    -- 见 BINDING_*
    detail TEXT NOT NULL DEFAULT '',
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL
);

-- 设备回执驱动的命令（source-select / mute / release）
CREATE TABLE IF NOT EXISTS commands (
    id TEXT PRIMARY KEY,
    binding_id TEXT NOT NULL REFERENCES bindings(id),
    stage TEXT NOT NULL,                     -- source_select / mute / release
    target_type TEXT NOT NULL,               -- relay / path / amp
    target_id TEXT NOT NULL,
    expected_source TEXT,
    status TEXT NOT NULL,                    -- 见 CMD_*
    depends_on TEXT,                         -- 前序命令 id（顺序确认）
    mock_lost INTEGER NOT NULL DEFAULT 0,    -- 模拟该路确认丢失
    deadline REAL NOT NULL,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL
);

-- 插播
CREATE TABLE IF NOT EXISTS interruptions (
    id TEXT PRIMARY KEY,
    source_id TEXT NOT NULL,
    status TEXT NOT NULL,                    -- ACTIVE / RESETTING / DONE
    note TEXT NOT NULL DEFAULT '',
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS interruption_zones (
    interruption_id TEXT NOT NULL REFERENCES interruptions(id),
    zone_id TEXT NOT NULL,
    result TEXT NOT NULL,                    -- switched / blocked
    reason TEXT NOT NULL DEFAULT '',
    binding_id TEXT,
    PRIMARY KEY(interruption_id, zone_id)
);

-- 事件审计流水
CREATE TABLE IF NOT EXISTS events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts REAL NOT NULL,
    type TEXT NOT NULL,
    ref TEXT NOT NULL DEFAULT '',
    message TEXT NOT NULL
);
"""

# 绑定状态
BINDING_PENDING = "PENDING"                 # 源选择命令已下发，等中继/功放确认
BINDING_ACTIVE = "ACTIVE"                   # 全部确认，正在放音
BINDING_MUTING = "MUTING"                   # 静音命令已下发但尚未确认（路不空）
BINDING_CONFIRM_UNKNOWN = "CONFIRM_UNKNOWN" # 主控超时，资源保留，确认未知
BINDING_FAILED = "FAILED"                   # 设备 NACK，已回滚
BINDING_RELEASED = "RELEASED"               # 已拆线，资源释放

# 命令状态
CMD_PENDING = "PENDING"
CMD_CONFIRMED = "CONFIRMED"
CMD_NACKED = "NACKED"
CMD_TIMED_OUT = "TIMED_OUT"

# 插播状态
IT_ACTIVE = "ACTIVE"
IT_RESETTING = "RESETTING"
IT_DONE = "DONE"


def connect(db_path: str) -> sqlite3.Connection:
    conn = sqlite3.connect(db_path, timeout=15, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys=ON")
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA busy_timeout=15000")
    return conn


def init_db(conn: sqlite3.Connection) -> None:
    conn.executescript(SCHEMA)
    # 离线分控托管：绑定归属的托管单（主控本地接线为 NULL；分控期间产生、
    # 随交还记录导入主控的绑定带其托管编号）。老库平滑升级，用 ALTER 补列。
    cols = {r["name"] for r in conn.execute("PRAGMA table_info(bindings)").fetchall()}
    if "custody_id" not in cols:
        conn.execute("ALTER TABLE bindings ADD COLUMN custody_id TEXT")
    conn.commit()


def now_ms() -> int:
    return int(time.time() * 1000)


def add_event(conn: sqlite3.Connection, ev_type: str, message: str, ref: str = "",
              commit: bool = True) -> None:
    conn.execute(
        "INSERT INTO events(ts,type,ref,message) VALUES(?,?,?,?)",
        (time.time(), ev_type, ref, message),
    )
    if commit:
        conn.commit()


def rows_to_dicts(rows: Iterable[sqlite3.Row]) -> list[dict[str, Any]]:
    return [dict(r) for r in rows]


def one(conn: sqlite3.Connection, sql: str, params: tuple = ()) -> Optional[sqlite3.Row]:
    return conn.execute(sql, params).fetchone()


def all_rows(conn: sqlite3.Connection, sql: str, params: tuple = ()) -> list[sqlite3.Row]:
    return conn.execute(sql, params).fetchall()
