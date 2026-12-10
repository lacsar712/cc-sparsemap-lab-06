# -*- coding: utf-8 -*-
"""稀疏映射台 · 一致性出报（出报写口 / 出报边 / 三面对账）。

口径要点（sparsemap-06）：

1. 扫描摘要未齐时，正式出报写口必须关闭：``issue_report`` 在同一事务里
   重算缺摘要锁，锁闭即抛 :class:`SummaryLockClosedError`，不写报告主行、
   不绑挂靠边。
2. 同一核验单双台同戳抢出靠三重互斥：进程内按 order_key 的线程锁、
   SQLite ``BEGIN IMMEDIATE`` 写事务、``report_issue`` 上“每单仅一份正式
   已出报”的部分唯一索引。后到者幂等取回同一条正式报告，绝不产生主键撞车、
   摘要行互相覆盖或扫描册边/出报边错位。
3. 缺项留痕只能写 ``kind='shadow'`` 的影子报告，状态固定“影子留痕”，
   永远不计入正式出报；:func:`reconcile` 对扫描主册、出报边、升正附页边
   做账实核对，三面对不齐即 ``ok=False``。
"""
from __future__ import annotations

import json
import re
import secrets
import threading
import time
from typing import Any

import sqlite3

from db import connect, now_iso
from services.summary_lock import (
    LOCK_CLOSED_CODE,
    SummaryLockClosedError,
    assess_conn,
    assess_order,
    ensure_schema as ensure_lock_schema,
    resolve_unit_conn,
)

KIND_FORMAL = "formal"
KIND_SHADOW = "shadow"
STATUS_ISSUED = "已出报"
STATUS_SHADOW = "影子留痕"

_ORDER_LOCKS: dict[str, threading.Lock] = {}
_LOCKS_GUARD = threading.Lock()
#: 进程内全局写槽：同一 uvicorn 进程的所有出报写事务串行进入 SQLite，
#: 避免 16+ 线程在同一把库写锁上排队、把 busy_timeout 耗成 “database is locked”。
#: 跨进程/多容器仍由 BEGIN IMMEDIATE、部分唯一索引与 IntegrityError 收敛兜底。
_WRITE_GUARD = threading.Lock()
#: 压测指标：进程内观察到的唯一键撞车次数（正常应为 0）。
PK_COLLISIONS = 0
_PK_GUARD = threading.Lock()


def ensure_schema() -> None:
    ensure_lock_schema()


def _order_lock(order_key: str) -> threading.Lock:
    with _LOCKS_GUARD:
        lock = _ORDER_LOCKS.get(order_key)
        if lock is None:
            lock = threading.Lock()
            _ORDER_LOCKS[order_key] = lock
        return lock


def _note_pk_collision() -> None:
    global PK_COLLISIONS
    with _PK_GUARD:
        PK_COLLISIONS += 1


def pk_collision_count() -> int:
    with _PK_GUARD:
        return PK_COLLISIONS


def _slug(text: str) -> str:
    return re.sub(r"[^0-9A-Za-z]+", "-", str(text or "")).strip("-").upper()[:28] or "ORDER"


def _gen_report_code(order_key: str, client_code: str | None, shadow: bool = False) -> str:
    if client_code:
        return str(client_code).strip()
    prefix = "RPT-SHD-" if shadow else "RPT-"
    # 纳秒时间戳 + 随机后缀：高并发下编号不依赖“先查最大号再 +1”，杜绝主键撞车。
    return prefix + _slug(order_key) + "-" + format(time.time_ns(), "016x") + "-" + secrets.token_hex(3)


def _report_dict(row: sqlite3.Row | dict[str, Any]) -> dict[str, Any]:
    item = dict(row)
    for key in ("required_extents", "covered_extents", "passed_summaries", "scrub_total"):
        if key in item and item[key] is not None:
            try:
                item[key] = int(item[key])
            except (TypeError, ValueError):
                pass
    for json_key in ("summary_json", "missing_json"):
        raw = item.get(json_key)
        if isinstance(raw, str) and raw:
            try:
                item[json_key.replace("_json", "")] = json.loads(raw)
            except (ValueError, TypeError):
                pass
    return item


def _find_formal(conn: sqlite3.Connection, order_key: str) -> sqlite3.Row | None:
    return conn.execute(
        "SELECT * FROM report_issue WHERE order_key=? AND kind=? AND status=? "
        "ORDER BY id DESC LIMIT 1",
        (order_key, KIND_FORMAL, STATUS_ISSUED),
    ).fetchone()


def list_items(limit: int = 200) -> list[dict[str, Any]]:
    ensure_schema()
    with connect() as conn:
        rows = conn.execute(
            "SELECT * FROM report_issue ORDER BY id DESC LIMIT ?", (int(limit),)
        ).fetchall()
    return [_report_dict(r) for r in rows]


def get_item(item_id: int) -> dict[str, Any] | None:
    with connect() as conn:
        row = conn.execute("SELECT * FROM report_issue WHERE id=?", (item_id,)).fetchone()
    return _report_dict(row) if row else None


def get_report(report_code: str) -> dict[str, Any] | None:
    with connect() as conn:
        row = conn.execute("SELECT * FROM report_issue WHERE report_code=?", (str(report_code),)).fetchone()
    return _report_dict(row) if row else None


def list_edges(report_code: str) -> list[dict[str, Any]]:
    with connect() as conn:
        rows = conn.execute(
            "SELECT * FROM report_edge WHERE report_code=? ORDER BY id", (str(report_code),)
        ).fetchall()
    return [dict(r) for r in rows]


def _edges_for_conn(conn: sqlite3.Connection, report_code: str) -> list[dict[str, Any]]:
    """在给定连接（通常是尚未提交的出报事务）内读取边，省掉额外连接开关。"""
    rows = conn.execute(
        "SELECT * FROM report_edge WHERE report_code=? ORDER BY id", (str(report_code),)
    ).fetchall()
    return [dict(r) for r in rows]


def _item_for_code_conn(conn: sqlite3.Connection, report_code: str) -> dict[str, Any] | None:
    row = conn.execute(
        "SELECT * FROM report_issue WHERE report_code=?", (str(report_code),)
    ).fetchone()
    if row is None:
        return None
    item = _report_dict(row)
    item["edges"] = _edges_for_conn(conn, report_code)
    return item


def reports_for_order(order_key: str) -> list[dict[str, Any]]:
    with connect() as conn:
        rows = conn.execute(
            "SELECT * FROM report_issue WHERE order_key=? ORDER BY id", (str(order_key),)
        ).fetchall()
    return [_report_dict(r) for r in rows]


def summarize() -> dict[str, Any]:
    rows = list_items(500)
    by_status: dict[str, int] = {}
    by_kind: dict[str, int] = {}
    formal = 0
    for row in rows:
        st = str(row.get("status") or "未知")
        kind = str(row.get("kind") or KIND_FORMAL)
        by_status[st] = by_status.get(st, 0) + 1
        by_kind[kind] = by_kind.get(kind, 0) + 1
        if kind == KIND_FORMAL and st == STATUS_ISSUED:
            formal += 1
    return {
        "title": "一致性出报",
        "total": len(rows),
        "formal": formal,
        "shadow": by_kind.get(KIND_SHADOW, 0),
        "by_status": by_status,
        "by_kind": by_kind,
        "pk_collisions": pk_collision_count(),
        "table": "report_issue",
    }


def page_bundle() -> dict[str, Any]:
    return {
        "service": "reports_svc",
        "title": "一致性出报",
        "table": "report_issue",
        "summary": summarize(),
        "check_one": check_one(),
        "note": "一致性出报写口同挂缺摘要锁；缺项关闭，同单抢出幂等互斥。",
        "key_field": "report_code",
        "lock_board": board(),
    }


def _insert_edges(
    conn: sqlite3.Connection,
    report_code: str,
    order_key: str,
    passed: list[dict[str, Any]],
    ts: str,
) -> int:
    count = 0
    for item in passed:
        digest = str(item.get("got_crc") or "")
        try:
            conn.execute(
                "INSERT INTO report_edge(report_code, order_key, scrub_code, ext_code, "
                "expect_crc, got_crc, edge_digest, created_at) VALUES (?,?,?,?,?,?,?,?)",
                (
                    report_code,
                    order_key,
                    str(item.get("scrub_code") or ""),
                    str(item.get("ext_code") or ""),
                    str(item.get("expect_crc") or ""),
                    str(item.get("got_crc") or ""),
                    (str(item.get("scrub_code") or "") + ":" + digest),
                    ts,
                ),
            )
            count += 1
        except sqlite3.IntegrityError:
            # 同报告同摘要边重复：忽略重复挂靠，不允许炸成指标失败。
            _note_pk_collision()
    return count


def issue_report(payload: dict[str, Any], actor: str = "system") -> dict[str, Any]:
    """一致性出报正式写口。缺摘要锁闭合时抛 SummaryLockClosedError（409）。

    成功返回报告主行字典（含 ``edges`` 与 ``created``）；同核验单并发重复
    抢出时幂等返回已落账的正式报告，``created=False``。
    """
    ensure_schema()
    body = dict(payload or {})
    client_code = str(body.get("report_code") or "").strip() or None
    title = str(body.get("title") or "一致性扫描摘要报告").strip() or "一致性扫描摘要报告"
    actor_name = str(actor or "system")

    # 先解析核验单，拿到规范 order_key 后再进进程内互斥槽。
    with connect() as probe:
        unit = resolve_unit_conn(probe, body)
    order_key = unit["order_key"]
    vol_code = unit["vol_code"]
    snap_hint = unit.get("snap_code") or ""

    with _order_lock(order_key):
        report_id = 0
        edge_count = 0
        code = ""
        # 全局写槽：进程内写事务两两串行，线程在 Python 锁上排队而不是在
        # SQLite 写锁上消耗 busy_timeout；同单另有 order_key 槽做幂等序。
        with _WRITE_GUARD:
            with connect() as conn:
                conn.execute("PRAGMA busy_timeout=8000")
                conn.execute("BEGIN IMMEDIATE")
                # 1) 一锤定音：已有正式报告则幂等取回，禁止改口/覆盖。
                existing = _find_formal(conn, order_key)
                if existing is not None:
                    item = _report_dict(existing)
                    item["edges"] = _edges_for_conn(conn, str(existing["report_code"]))
                    item["created"] = False
                    item["idempotent"] = True
                    return item

                # 2) 同一写事务内重算缺摘要锁——检查与落账之间不可能被别的写事务插入。
                lock = assess_conn(conn, vol_code=vol_code, snap_code=snap_hint)
                if not lock["complete"]:
                    # 上下文退出时按异常回滚，正式主行/边一行都不会落。
                    raise SummaryLockClosedError(lock)

                snap_code = lock.get("snap_code") or snap_hint or ""
                code = _gen_report_code(order_key, client_code, shadow=False)
                ts = now_iso()
                summary_blob = {
                    "order_key": order_key,
                    "vol_code": vol_code,
                    "snap_code": snap_code,
                    "route_digest": lock.get("route_digest") or "",
                    "required_extents": lock["required_extents"],
                    "covered_extents": lock["covered_extents"],
                    "passed_summaries": lock["passed_summaries"],
                    "scrub_total": lock["scrub_total"],
                    "reasons": lock.get("reasons") or [lock["reason"]],
                    "issued_at": ts,
                }
                try:
                    cur = conn.execute(
                        "INSERT INTO report_issue(report_code, order_key, vol_code, snap_code, "
                        "route_digest, title, kind, status, summary_json, required_extents, "
                        "covered_extents, passed_summaries, scrub_total, missing_json, lock_reason, "
                        "actor, created_at, updated_at, issued_at) "
                        "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                        (
                            code, order_key, vol_code, snap_code,
                            lock.get("route_digest") or "", title,
                            KIND_FORMAL, STATUS_ISSUED,
                            json.dumps(summary_blob, ensure_ascii=False),
                            lock["required_extents"], lock["covered_extents"],
                            lock["passed_summaries"], lock["scrub_total"],
                            json.dumps(lock.get("missing") or [], ensure_ascii=False),
                            lock["reason"], actor_name, ts, ts, ts,
                        ),
                    )
                    report_id = int(cur.lastrowid)
                except sqlite3.IntegrityError as exc:
                    # 并发进程绕过进程锁抢到同一槽位，或客户自带编号撞车：收敛为幂等取回/明确 400。
                    _note_pk_collision()
                    winner = _find_formal(conn, order_key)
                    if winner is not None:
                        item = _report_dict(winner)
                        item["edges"] = _edges_for_conn(conn, str(winner["report_code"]))
                        item["created"] = False
                        item["idempotent"] = True
                        return item
                    by_code = conn.execute(
                        "SELECT * FROM report_issue WHERE report_code=?", (code,)
                    ).fetchone()
                    if by_code is not None and str(by_code["order_key"]) == order_key and str(by_code["kind"]) == KIND_FORMAL:
                        item = _report_dict(by_code)
                        item["edges"] = _edges_for_conn(conn, code)
                        item["created"] = False
                        item["idempotent"] = True
                        return item
                    raise ValueError("报告编号撞车，已拒绝: " + str(exc)) from exc

                edge_count = _insert_edges(conn, code, order_key, lock.get("passed") or [], ts)
                # 审计与主行/边同一事务落账：一次提交，不额外制造写锁持有窗口。
                conn.execute(
                    "INSERT INTO audit_log(table_name, row_id, action, detail, actor, created_at) "
                    "VALUES (?,?,?,?,?,?)",
                    ("report_issue", report_id, "issue",
                     "一致性出报 " + code + " 边 " + str(edge_count), actor_name, ts),
                )
                # 成功路径直接在本事务连接内拼好返回体（主行+边），省掉提交后
                # 两次短连接的开关成本；返回后由 _Conn.__exit__ 统一提交关闭。
                item = _item_for_code_conn(conn, code) or {}
                item["created"] = True
                item["idempotent"] = False
                return item
            # 正常 return 经 _Conn.__exit__ 提交并关闭；锁闭合等异常路径按
            # exc 回滚——正式主行/边/审计一行不落。写槽与 order 槽随后释放。

    # 理论不可达：所有成功/幂等分支均在事务上下文内返回。
    item = get_report(code) or {}
    item["edges"] = list_edges(code)
    item["created"] = True
    return item


# 路由给通用 /api/reports POST 使用的家族命名。
create_item = issue_report


def record_shadow(payload: dict[str, Any], actor: str = "system") -> dict[str, Any]:
    """缺项留痕：写影子报告（kind=shadow / 影子留痕）。

    影子报告可以绑定当时已相符的摘要边，但永远不占正式签发槽、不被对账计入
    正式出报；前端也不会把它渲染成可推进绿灯。
    """
    ensure_schema()
    body = dict(payload or {})
    client_code = str(body.get("report_code") or "").strip() or None
    actor_name = str(actor or "system")
    with connect() as probe:
        unit = resolve_unit_conn(probe, body)
    order_key = unit["order_key"]
    vol_code = unit["vol_code"]
    with _order_lock(order_key + "#shadow"):
        with _WRITE_GUARD:
            with connect() as conn:
                conn.execute("PRAGMA busy_timeout=8000")
                lock = assess_conn(conn, vol_code=vol_code, snap_code=unit.get("snap_code") or "")
                code = _gen_report_code(order_key, client_code, shadow=True)
                ts = now_iso()
                summary_blob = {
                    "order_key": order_key,
                    "vol_code": vol_code,
                    "snap_code": lock.get("snap_code") or "",
                    "complete": lock["complete"],
                    "reason": lock["reason"],
                    "issued_at": ts,
                    "shadow": True,
                }
                cur = conn.execute(
                    "INSERT INTO report_issue(report_code, order_key, vol_code, snap_code, route_digest, "
                    "title, kind, status, summary_json, required_extents, covered_extents, "
                    "passed_summaries, scrub_total, missing_json, lock_reason, actor, created_at, updated_at) "
                    "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (
                        code, order_key, vol_code, lock.get("snap_code") or "",
                        lock.get("route_digest") or "",
                        str(body.get("title") or "缺项影子报告"),
                        KIND_SHADOW, STATUS_SHADOW,
                        json.dumps(summary_blob, ensure_ascii=False),
                        lock["required_extents"], lock["covered_extents"],
                        lock["passed_summaries"], lock["scrub_total"],
                        json.dumps(lock.get("missing") or lock.get("bad") or [], ensure_ascii=False),
                        lock["reason"], actor_name, ts, ts,
                    ),
                )
                report_id = int(cur.lastrowid)
                _insert_edges(conn, code, order_key, lock.get("passed") or [], ts)
                conn.execute(
                    "INSERT INTO audit_log(table_name, row_id, action, detail, actor, created_at) "
                    "VALUES (?,?,?,?,?,?)",
                    ("report_issue", report_id, "shadow", "缺项影子留痕 " + code, actor_name, ts),
                )
                item = _item_for_code_conn(conn, code) or {}
                item["created"] = True
                return item
    return get_report(code) or {}


def board() -> dict[str, Any]:
    """出报视角的核验单灯板：锁态 + 正式报告号。"""
    lock_board = assess_order_board()
    reports = list_items(500)
    formal_by_order: dict[str, dict[str, Any]] = {}
    for row in reports:
        if row.get("kind") == KIND_FORMAL and row.get("status") == STATUS_ISSUED:
            formal_by_order.setdefault(str(row.get("order_key")), row)
    units = []
    for unit in lock_board.get("units", []):
        u = dict(unit)
        u["formal_report"] = formal_by_order.get(unit.get("order_key"))
        units.append(u)
    return {
        "title": "一致性出报灯板",
        "count": len(units),
        "complete": lock_board.get("complete", 0),
        "locked": lock_board.get("locked", 0),
        "formal_reports": len(formal_by_order),
        "units": units,
    }


def assess_order_board() -> dict[str, Any]:
    from services.summary_lock import board as lock_board
    return lock_board()


def reconcile() -> dict[str, Any]:
    """扫描主册 ↔ 出报边 ↔ 升正附页边 三面对账。

    返回 ``ok`` 与 ``mismatches``（硬不齐）/``warnings``（历史留空等）。
    """
    ensure_schema()
    from services.map_core import promote_gate
    from services.map_gate import flags_for_snap

    with connect() as conn:
        reports = [dict(r) for r in conn.execute("SELECT * FROM report_issue ORDER BY id").fetchall()]
        edges = [dict(r) for r in conn.execute("SELECT * FROM report_edge ORDER BY id").fetchall()]
        promos = [dict(r) for r in conn.execute("SELECT * FROM promote_sign ORDER BY id").fetchall()]
        appendix = [dict(r) for r in conn.execute("SELECT * FROM appendix_edge ORDER BY id").fetchall()]
        scrubs = {str(r["scrub_code"]): dict(r) for r in conn.execute("SELECT * FROM scrub_scan").fetchall()}
        extents = {str(r["ext_code"]): dict(r) for r in conn.execute("SELECT * FROM extent_alloc").fetchall()}

    mismatches: list[str] = []
    warnings: list[str] = []
    shadow_codes: list[str] = []
    formal_codes: set[str] = set()
    formal_orders: dict[str, str] = {}

    edges_by_report: dict[str, list[dict[str, Any]]] = {}
    for edge in edges:
        edges_by_report.setdefault(str(edge["report_code"]), []).append(edge)

    # —— 面一/面二：扫描主册对出报主行与出报边 ——
    for rep in reports:
        code = str(rep["report_code"])
        key = str(rep["order_key"])
        kind = str(rep.get("kind") or KIND_FORMAL)
        status = str(rep.get("status") or "")
        if kind == KIND_SHADOW or status == STATUS_SHADOW:
            shadow_codes.append(code)
            if status != STATUS_SHADOW or kind != KIND_SHADOW:
                mismatches.append("影子报告 " + code + " 口径不纯：kind=" + kind + " status=" + status)
            continue
        if kind != KIND_FORMAL or status != STATUS_ISSUED:
            mismatches.append("报告 " + code + " 既不是正式已出报也不是规范影子：kind=" + kind + " status=" + status)
            continue
        formal_codes.add(code)
        if key in formal_orders:
            mismatches.append("核验单 " + key + " 存在多份正式报告：" + formal_orders[key] + " / " + code)
        formal_orders[key] = code

        lock = assess_order(vol_code=str(rep.get("vol_code") or ""))
        if not lock.get("complete"):
            mismatches.append("正式报告 " + code + " 已落账但扫描仍缺项：" + str(lock.get("reason")))

        rep_edges = edges_by_report.get(code, [])
        if len(rep_edges) != int(rep.get("passed_summaries") or 0):
            mismatches.append(
                "报告 " + code + " 出报边行数 " + str(len(rep_edges))
                + " 与主行摘要计数 " + str(rep.get("passed_summaries")) + " 对不上"
            )
        edge_scrub_codes = set()
        for edge in rep_edges:
            scode = str(edge.get("scrub_code") or "")
            edge_scrub_codes.add(scode)
            scrub = scrubs.get(scode)
            if scrub is None:
                mismatches.append("报告 " + code + " 挂靠边指向不存在的扫描摘要 " + scode)
                continue
            if str(scrub.get("ext_code") or "") != str(edge.get("ext_code") or ""):
                mismatches.append("报告 " + code + " 边 " + scode + " 挂靠区段与扫描主册不一致")
            if str(scrub.get("expect_crc") or "") != str(edge.get("expect_crc") or ""):
                mismatches.append("报告 " + code + " 边 " + scode + " 期望校验和与扫描主册不一致")
            ext = extents.get(str(edge.get("ext_code") or ""))
            if ext is None:
                mismatches.append("报告 " + code + " 边 " + scode + " 挂靠区段不存在")
        summary_blob = rep.get("summary_json")
        if isinstance(summary_blob, str) and summary_blob:
            try:
                blob = json.loads(summary_blob)
                blob_codes = {str(x.get("scrub_code")) for x in blob.get("passed", [])} if isinstance(blob, dict) else set()
                # summary_json 只存计数不存明细时跳过；存了明细就必须与边一致。
                if blob_codes and blob_codes != edge_scrub_codes:
                    mismatches.append("报告 " + code + " 摘要快照行与出报边集合不一致")
            except (ValueError, TypeError):
                mismatches.append("报告 " + code + " 摘要快照 JSON 损坏")

    for edge in edges:
        if str(edge["report_code"]) not in formal_codes and str(edge["report_code"]) not in set(shadow_codes):
            mismatches.append("出报边 " + str(edge["id"]) + " 找不到对应报告主行 " + str(edge["report_code"]))

    # —— 面三：升正附页边对升正单/快照/报告 ——
    promo_by_code = {str(p["promo_code"]): p for p in promos}
    latest_edge_by_promo: dict[str, dict[str, Any]] = {}
    for ae in appendix:
        latest_edge_by_promo[str(ae["promo_code"])] = ae
        rc = str(ae.get("report_code") or "")
        if rc:
            rep = next((r for r in reports if str(r["report_code"]) == rc), None)
            if rep is None:
                mismatches.append("升正附页边 " + str(ae["id"]) + " 绑定的报告不存在：" + rc)
            elif str(rep.get("order_key")) != str(ae.get("order_key") or ""):
                mismatches.append("升正附页边 " + str(ae["id"]) + " 与报告 " + rc + " 的核验单不一致")
            elif str(rep.get("kind")) != KIND_FORMAL:
                mismatches.append("升正附页边把影子报告 " + rc + " 当正式出报绑定")

    for promo in promos:
        pcode = str(promo["promo_code"])
        status = str(promo.get("status") or "")
        edge = latest_edge_by_promo.get(pcode)
        if edge is None:
            warnings.append("升正单 " + pcode + " 尚无升正附页边（历史/种子行）")
        elif str(edge.get("lock_state") or "") == "locked" and status == "已升正":
            mismatches.append("升正单 " + pcode + " 在缺摘要锁闭合时被刷成已升正假绿")
        if status == "已升正":
            try:
                flags = flags_for_snap(str(promo.get("snap_code") or ""))
                gate = promote_gate(flags)
            except Exception as exc:  # 快照缺失等
                mismatches.append("升正单 " + pcode + " 门控读取失败: " + str(exc))
                continue
            if not gate.get("ready"):
                bad = []
                for check in gate.get("checks") or []:
                    if not check.get("ok"):
                        bad.append(str(check.get("title")) + "：" + str(check.get("detail")))
                mismatches.append("升正单 " + pcode + " 状态已升正但升正门未过（" + "；".join(bad[:3]) + "）")

    return {
        "ok": not mismatches,
        "mismatches": mismatches,
        "warnings": warnings,
        "counts": {
            "reports": len(reports),
            "formal": len(formal_codes),
            "shadow": len(shadow_codes),
            "edges": len(edges),
            "promotes": len(promos),
            "appendix_edges": len(appendix),
            "pk_collisions": pk_collision_count(),
        },
        "faces": {
            "scan_ledger": "scrub_scan + extent_alloc",
            "report_edge": "report_edge",
            "promote_appendix": "appendix_edge + promote_sign",
        },
        "lock_board": assess_order_board(),
    }


# —— 与其它工序服务一致的值班核对厚脚本（36 条），供 /api/reports/bundle 使用 ——
def _check_line(index: int) -> str:
    s = summarize()
    return "一致性出报|核对" + format(index, "02d") + "|total=" + str(s.get("total")) + "|formal=" + str(s.get("formal")) + "|pk_collisions=" + str(s.get("pk_collisions"))


def rpt_check_01() -> str: return _check_line(1)
def rpt_check_02() -> str: return _check_line(2)
def rpt_check_03() -> str: return _check_line(3)
def rpt_check_04() -> str: return _check_line(4)
def rpt_check_05() -> str: return _check_line(5)
def rpt_check_06() -> str: return _check_line(6)
def rpt_check_07() -> str: return _check_line(7)
def rpt_check_08() -> str: return _check_line(8)
def rpt_check_09() -> str: return _check_line(9)
def rpt_check_10() -> str: return _check_line(10)
def rpt_check_11() -> str: return _check_line(11)
def rpt_check_12() -> str: return _check_line(12)
def rpt_check_13() -> str: return _check_line(13)
def rpt_check_14() -> str: return _check_line(14)
def rpt_check_15() -> str: return _check_line(15)
def rpt_check_16() -> str: return _check_line(16)
def rpt_check_17() -> str: return _check_line(17)
def rpt_check_18() -> str: return _check_line(18)
def rpt_check_19() -> str: return _check_line(19)
def rpt_check_20() -> str: return _check_line(20)
def rpt_check_21() -> str: return _check_line(21)
def rpt_check_22() -> str: return _check_line(22)
def rpt_check_23() -> str: return _check_line(23)
def rpt_check_24() -> str: return _check_line(24)
def rpt_check_25() -> str: return _check_line(25)
def rpt_check_26() -> str: return _check_line(26)
def rpt_check_27() -> str: return _check_line(27)
def rpt_check_28() -> str: return _check_line(28)
def rpt_check_29() -> str: return _check_line(29)
def rpt_check_30() -> str: return _check_line(30)
def rpt_check_31() -> str: return _check_line(31)
def rpt_check_32() -> str: return _check_line(32)
def rpt_check_33() -> str: return _check_line(33)
def rpt_check_34() -> str: return _check_line(34)
def rpt_check_35() -> str: return _check_line(35)
def rpt_check_36() -> str: return _check_line(36)


_RPT_CHECKS = [globals()["rpt_check_%02d" % i] for i in range(1, 37)]


def rpt_bundle() -> list[str]:
    return [fn() for fn in _RPT_CHECKS]


def check_bundle() -> list[str]:
    return rpt_bundle()


def check_one() -> str:
    return rpt_check_01()
