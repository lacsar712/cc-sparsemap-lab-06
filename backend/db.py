# -*- coding: utf-8 -*-
from __future__ import annotations

import os
import sqlite3
import threading
from datetime import datetime, timezone
from pathlib import Path


def data_dir() -> Path:
    raw = os.environ.get("SPARSEMAP_DATA")
    if raw:
        return Path(raw)
    return Path(__file__).resolve().parent / "data"


#: 每个数据目录一条进程内常驻“守库连接”。
#: WAL 模式下最后一条连接关闭时 SQLite 会执行检查点并回收 WAL/SHM，
#: 高频短连接写链路里，写事务连接常常恰好是“最后一条”，close 会退化成
#: 数十毫秒的检查点/落盘。常驻连接只占位、不参与业务，使业务短连接关闭
#: 不再触发末连接检查点；事务原子性、WAL 互斥与 busy_timeout 均不变。
_KEEPERS: dict[str, sqlite3.Connection] = {}
_KEEPER_GUARD = threading.Lock()


def _keeper_conn(folder: Path) -> sqlite3.Connection:
    key = str(folder.resolve())
    keeper = _KEEPERS.get(key)
    if keeper is None:
        with _KEEPER_GUARD:
            keeper = _KEEPERS.get(key)
            if keeper is None:
                keeper = sqlite3.connect(folder / "sparsemap.sqlite3", timeout=8)
                keeper.execute("PRAGMA busy_timeout=8000")
                # 守库连接自己把库置为 WAL：若它在 ensure_db 切 WAL 之前就打开，
                # 仅靠“另一条连接切模式”会让本连接停留在 delete 口径、失去占位
                # 意义（实测 close 仍触发末连接检查点，百毫秒级）。
                keeper.execute("PRAGMA journal_mode=WAL")
                keeper.execute("PRAGMA synchronous=NORMAL")
                _KEEPERS[key] = keeper
    return keeper


def now_iso() -> str:
    return datetime.now(timezone.utc).astimezone().isoformat(timespec="seconds")


SCHEMA = """
CREATE TABLE IF NOT EXISTS volume_book(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  vol_code TEXT NOT NULL UNIQUE,
  label TEXT NOT NULL,
  sector_bytes REAL NOT NULL,
  capacity_lba REAL NOT NULL,
  status TEXT NOT NULL,
  note TEXT,
  actor TEXT,
  created_at TEXT,
  updated_at TEXT
);
CREATE TABLE IF NOT EXISTS extent_alloc(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  ext_code TEXT NOT NULL UNIQUE,
  vol_code TEXT NOT NULL,
  start_lba REAL NOT NULL,
  length_sec REAL NOT NULL,
  status TEXT NOT NULL,
  note TEXT,
  actor TEXT,
  created_at TEXT,
  updated_at TEXT
);
CREATE TABLE IF NOT EXISTS punch_hole(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  punch_code TEXT NOT NULL UNIQUE,
  ext_code TEXT NOT NULL,
  hole_lba REAL NOT NULL,
  hole_len REAL NOT NULL,
  status TEXT NOT NULL,
  note TEXT,
  actor TEXT,
  created_at TEXT,
  updated_at TEXT
);
CREATE TABLE IF NOT EXISTS extent_journal(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  jrn_code TEXT NOT NULL UNIQUE,
  vol_code TEXT NOT NULL,
  op_kind TEXT NOT NULL,
  payload_line TEXT NOT NULL,
  status TEXT NOT NULL,
  note TEXT,
  actor TEXT,
  created_at TEXT,
  updated_at TEXT
);
CREATE TABLE IF NOT EXISTS scrub_scan(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  scrub_code TEXT NOT NULL UNIQUE,
  ext_code TEXT NOT NULL,
  expect_crc TEXT NOT NULL,
  got_crc TEXT NOT NULL,
  status TEXT NOT NULL,
  note TEXT,
  actor TEXT,
  created_at TEXT,
  updated_at TEXT
);
CREATE TABLE IF NOT EXISTS snap_pin(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  snap_code TEXT NOT NULL UNIQUE,
  vol_code TEXT NOT NULL,
  pin_lba REAL NOT NULL,
  extent_count REAL NOT NULL,
  status TEXT NOT NULL,
  note TEXT,
  actor TEXT,
  created_at TEXT,
  updated_at TEXT
);
CREATE TABLE IF NOT EXISTS promote_sign(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  promo_code TEXT NOT NULL UNIQUE,
  snap_code TEXT NOT NULL,
  signer TEXT NOT NULL,
  gate_note TEXT NOT NULL,
  status TEXT NOT NULL,
  note TEXT,
  actor TEXT,
  created_at TEXT,
  updated_at TEXT
);
CREATE TABLE IF NOT EXISTS report_issue(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  report_code TEXT NOT NULL UNIQUE,
  order_key TEXT NOT NULL,
  vol_code TEXT NOT NULL,
  snap_code TEXT NOT NULL DEFAULT '',
  route_digest TEXT NOT NULL DEFAULT '',
  title TEXT NOT NULL DEFAULT '',
  kind TEXT NOT NULL DEFAULT 'formal',
  status TEXT NOT NULL DEFAULT '已出报',
  summary_json TEXT NOT NULL DEFAULT '{}',
  required_extents INTEGER NOT NULL DEFAULT 0,
  covered_extents INTEGER NOT NULL DEFAULT 0,
  passed_summaries INTEGER NOT NULL DEFAULT 0,
  scrub_total INTEGER NOT NULL DEFAULT 0,
  missing_json TEXT NOT NULL DEFAULT '[]',
  lock_reason TEXT NOT NULL DEFAULT '',
  actor TEXT,
  created_at TEXT,
  updated_at TEXT,
  issued_at TEXT
);
CREATE TABLE IF NOT EXISTS report_edge(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  report_code TEXT NOT NULL,
  order_key TEXT NOT NULL,
  scrub_code TEXT NOT NULL,
  ext_code TEXT NOT NULL,
  expect_crc TEXT NOT NULL DEFAULT '',
  got_crc TEXT NOT NULL DEFAULT '',
  edge_digest TEXT NOT NULL DEFAULT '',
  created_at TEXT,
  UNIQUE(report_code, scrub_code)
);
CREATE TABLE IF NOT EXISTS appendix_edge(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  promo_code TEXT NOT NULL,
  snap_code TEXT NOT NULL DEFAULT '',
  order_key TEXT NOT NULL DEFAULT '',
  report_code TEXT NOT NULL DEFAULT '',
  lock_state TEXT NOT NULL DEFAULT '',
  lock_reason TEXT NOT NULL DEFAULT '',
  actor TEXT,
  created_at TEXT
);
CREATE TABLE IF NOT EXISTS users(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  username TEXT UNIQUE NOT NULL,
  password TEXT NOT NULL,
  role TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS audit_log(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  table_name TEXT,
  row_id INTEGER,
  action TEXT,
  detail TEXT,
  actor TEXT,
  created_at TEXT
);
CREATE INDEX IF NOT EXISTS idx_extent_vol ON extent_alloc(vol_code);
CREATE INDEX IF NOT EXISTS idx_punch_ext ON punch_hole(ext_code);
CREATE INDEX IF NOT EXISTS idx_journal_vol ON extent_journal(vol_code);
CREATE INDEX IF NOT EXISTS idx_scrub_ext ON scrub_scan(ext_code);
CREATE INDEX IF NOT EXISTS idx_snap_vol ON snap_pin(vol_code);
CREATE INDEX IF NOT EXISTS idx_report_order ON report_issue(order_key);
CREATE INDEX IF NOT EXISTS idx_report_kind ON report_issue(kind, status);
CREATE UNIQUE INDEX IF NOT EXISTS ux_report_formal_order
  ON report_issue(order_key) WHERE kind = 'formal' AND status = '已出报';
CREATE INDEX IF NOT EXISTS idx_report_edge_report ON report_edge(report_code);
CREATE INDEX IF NOT EXISTS idx_report_edge_scrub ON report_edge(scrub_code);
CREATE INDEX IF NOT EXISTS idx_appendix_promo ON appendix_edge(promo_code);
"""


class _Conn:
    def __init__(self, conn: sqlite3.Connection):
        self.conn = conn

    def __enter__(self) -> sqlite3.Connection:
        return self.conn

    def __exit__(self, exc_type, exc, tb) -> bool:
        try:
            if exc_type:
                self.conn.rollback()
            else:
                self.conn.commit()
        finally:
            self.conn.close()
        return False


def connect() -> _Conn:
    folder = data_dir()
    folder.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(folder / "sparsemap.sqlite3", timeout=8)
    conn.row_factory = sqlite3.Row
    # 双台并发抢写时给写锁等待留足时间，避免立刻把锁冲突抛成主键/数据库错误。
    conn.execute("PRAGMA busy_timeout=8000")
    # 库已启用 WAL：NORMAL 档位下提交不再每次 fsync（仅检查点落盘），
    # 并发写入链路吞吐稳态的关键；不影响事务原子性与唯一索引互斥。
    conn.execute("PRAGMA synchronous=NORMAL")
    return _Conn(conn)


def ensure_db() -> None:
    folder = data_dir()
    folder.mkdir(parents=True, exist_ok=True)
    with connect() as conn:
        conn.executescript(SCHEMA)
        # WAL 让压测时的并发读与写不互相阻塞，写入链路吞吐更稳。
        conn.execute("PRAGMA journal_mode=WAL")
    # 顺序至关重要：必须等 schema 落盘、库已切到 WAL、初始化短连接关闭后，
    # 再开常驻守库连接。若守库连接在空库阶段先打开并亲自完成 WAL 切换，它
    # 不会正常参与后续 WAL 协同，业务短连接关闭仍会触发末连接检查点（实测
    # 每事务 commit+close 退化为百毫秒级）；WAL 就绪后再占位，短连接开关
    # 降到亚毫秒，高频写入链路吞吐才有稳态保证。
    _keeper_conn(folder)


def audit(table: str, row_id: int, action: str, detail: str, actor: str) -> None:
    with connect() as conn:
        conn.execute(
            "INSERT INTO audit_log(table_name, row_id, action, detail, actor, created_at) VALUES (?,?,?,?,?,?)",
            (table, row_id, action, detail, actor, now_iso()),
        )
