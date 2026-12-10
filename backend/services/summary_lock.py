# -*- coding: utf-8 -*-
"""稀疏映射台 · 缺摘要锁（扫描摘要齐套性的唯一口径）。

值班口径：扫描摘要未齐时，一致性出报写口必须关闭；校验扫描列表的齐套灯、
快照钉路由策略、升正放行附页必须同挂这一把锁，所有页面只允许兑现同一种
可见口径——缺项时全部读拒因（红），齐套后才留可推进绿灯并允许点出报。

本模块只做“账”的评估，不写业务表；写口互斥在 services.reports_svc。
"""
from __future__ import annotations

import sqlite3
import threading
from typing import Any

from db import connect, data_dir, ensure_db
from services.map_core import pin_digest, scrub_extent

#: 缺摘要锁闭合时 HTTP 层使用的错误码。
LOCK_CLOSED_CODE = "SUMMARY_LOCK_CLOSED"

#: 扫描行处于这些状态时，即使校验和碰巧一致也按未齐处理（人工/工序已判失败）。
BAD_SCRUB_STATUS = {"校验不符", "阻断"}

_SCHEMA_LOCK = threading.Lock()
_SCHEMA_READY_DIRS: set[str] = set()


def ensure_schema() -> None:
    """按当前数据目录确保新表存在（每个数据目录只做一次）。"""
    folder = str(data_dir())
    if folder in _SCHEMA_READY_DIRS:
        return
    with _SCHEMA_LOCK:
        if folder not in _SCHEMA_READY_DIRS:
            ensure_db()
            _SCHEMA_READY_DIRS.add(folder)


class SummaryLockClosedError(ValueError):
    """缺摘要锁闭合：正式出报写口拒绝写入。"""

    def __init__(self, assessment: dict[str, Any]):
        self.assessment = assessment
        super().__init__(str(assessment.get("reason") or "缺摘要锁闭合：扫描摘要未齐"))


def order_key_for(vol_code: str = "", snap_code: str = "") -> str:
    """核验单的规范键：本台核验单以卷册扫描主册为单位。"""
    if vol_code:
        return "VOL:" + str(vol_code).strip()
    if snap_code:
        return "SNAP:" + str(snap_code).strip()
    return "VOL:"


def resolve_unit_conn(conn: sqlite3.Connection, payload: dict[str, Any] | None) -> dict[str, str]:
    """把任意页面/接口传入的引用（卷号/快照号/升正号/核验单键）统一解析到卷册。"""
    p = payload or {}

    def pick(*keys: str) -> str:
        for key in keys:
            value = p.get(key)
            if value not in (None, ""):
                return str(value).strip()
        return ""

    order_key_raw = pick("order_key")
    order_code = pick("order_code")
    vol_code = pick("vol_code")
    snap_code = pick("snap_code")
    ref = pick("ref", "order_ref", "code")

    if order_key_raw:
        if order_key_raw.startswith("VOL:"):
            vol_code = vol_code or order_key_raw[4:]
        elif order_key_raw.startswith("SNAP:"):
            snap_code = snap_code or order_key_raw[5:]
        elif order_key_raw.startswith("ORDER:"):
            ref = ref or order_key_raw[6:]
        else:
            # 裸核验单号：依次按卷册 / 快照 / 升正编号解析。
            ref = ref or order_key_raw
    if order_code and not ref:
        ref = order_code

    if ref and not vol_code and not snap_code:
        row = conn.execute(
            "SELECT vol_code FROM volume_book WHERE vol_code=?", (ref,)
        ).fetchone()
        if row:
            vol_code = str(row["vol_code"])
        else:
            row = conn.execute(
                "SELECT snap_code, vol_code FROM snap_pin WHERE snap_code=?", (ref,)
            ).fetchone()
            if row:
                snap_code = str(row["snap_code"])
                vol_code = str(row["vol_code"] or "")
            else:
                promo = conn.execute(
                    "SELECT snap_code FROM promote_sign WHERE promo_code=?", (ref,)
                ).fetchone()
                if promo:
                    snap_code = str(promo["snap_code"] or "")
                    snap_row = conn.execute(
                        "SELECT vol_code FROM snap_pin WHERE snap_code=?", (snap_code,)
                    ).fetchone()
                    if snap_row:
                        vol_code = str(snap_row["vol_code"] or "")

    if snap_code and not vol_code:
        row = conn.execute(
            "SELECT vol_code FROM snap_pin WHERE snap_code=?", (snap_code,)
        ).fetchone()
        if not row:
            raise ValueError("快照不存在: " + snap_code)
        vol_code = str(row["vol_code"] or "")

    if not vol_code:
        raise ValueError("缺少核验单：请提供卷册编号、快照编号或核验单引用")

    vol = conn.execute(
        "SELECT vol_code FROM volume_book WHERE vol_code=?", (vol_code,)
    ).fetchone()
    if not vol:
        raise ValueError("卷册不存在: " + vol_code)

    if snap_code:
        snap = conn.execute(
            "SELECT snap_code, vol_code, status FROM snap_pin WHERE snap_code=?", (snap_code,)
        ).fetchone()
        if not snap:
            raise ValueError("快照不存在: " + snap_code)
        # 路由以快照钉实际所属卷为准，避免附页传错卷造成两张皮。
        if str(snap["vol_code"] or "") and str(snap["vol_code"]) != vol_code:
            vol_code = str(snap["vol_code"])
        pinned = str(snap["status"] or "") == "已钉住"
    else:
        snap = conn.execute(
            "SELECT snap_code FROM snap_pin WHERE vol_code=? AND status='已钉住' "
            "ORDER BY id DESC LIMIT 1",
            (vol_code,),
        ).fetchone()
        snap_code = str(snap["snap_code"]) if snap else ""
        pinned = bool(snap)

    return {
        "order_key": order_key_for(vol_code),
        "vol_code": vol_code,
        "snap_code": snap_code,
        "snap_pinned": "1" if pinned else "0",
    }


def _locked_assessment(unit: dict[str, str], reason: str, missing: list[dict[str, Any]]) -> dict[str, Any]:
    return {
        "found": False,
        "order_key": unit.get("order_key", ""),
        "order_code": "CHK-" + str(unit.get("vol_code") or ""),
        "vol_code": unit.get("vol_code", ""),
        "snap_code": unit.get("snap_code", ""),
        "snap_pinned": False,
        "route_digest": "",
        "complete": False,
        "locked": True,
        "can_issue": False,
        "state": "locked",
        "tone": "warn",
        "label": "缺摘要锁闭合",
        "reason": reason,
        "reasons": [reason],
        "required_extents": 0,
        "covered_extents": 0,
        "passed_summaries": 0,
        "scrub_total": 0,
        "missing": missing,
        "bad": [],
        "passed": [],
        "checks": [],
        "report": None,
    }


def assess_conn(
    conn: sqlite3.Connection,
    *,
    vol_code: str,
    snap_code: str = "",
) -> dict[str, Any]:
    """在给定连接（可处于签发事务中）上评估一把锁的完整口径。"""
    vol = conn.execute(
        "SELECT * FROM volume_book WHERE vol_code=?", (str(vol_code or ""),)
    ).fetchone()
    if vol is None:
        unit = {"order_key": order_key_for(vol_code), "vol_code": str(vol_code or ""), "snap_code": snap_code}
        return _locked_assessment(unit, "卷册不存在: " + str(vol_code or ""), [
            {"kind": "volume_missing", "ext_code": "", "scrub_code": "", "detail": "卷册不存在"}
        ])

    cap = vol["capacity_lba"]
    extents = [dict(r) for r in conn.execute(
        "SELECT * FROM extent_alloc WHERE vol_code=? ORDER BY id", (vol["vol_code"],)
    ).fetchall()]
    scrubs = [dict(r) for r in conn.execute(
        "SELECT * FROM scrub_scan WHERE ext_code IN "
        "(SELECT ext_code FROM extent_alloc WHERE vol_code=?) ORDER BY id",
        (vol["vol_code"],),
    ).fetchall()]

    missing: list[dict[str, Any]] = []
    bad: list[dict[str, Any]] = []
    passed: list[dict[str, Any]] = []
    covered_codes: set[str] = set()

    for ext in extents:
        code = str(ext["ext_code"] or "")
        rows = [s for s in scrubs if str(s.get("ext_code") or "") == code]
        if not rows:
            missing.append({
                "kind": "missing_scan", "ext_code": code, "scrub_code": "",
                "detail": "区段 " + code + " 尚无校验扫描摘要",
            })
            continue
        good_here = 0
        for srow in rows:
            res = scrub_extent(
                ext.get("start_lba"),
                ext.get("length_sec"),
                srow.get("expect_crc"),
                capacity=cap,
                require_align=False,
            )
            match = bool(res.get("match"))
            status = str(srow.get("status") or "")
            status_bad = status in BAD_SCRUB_STATUS
            item = {
                "scrub_code": str(srow.get("scrub_code") or ""),
                "ext_code": code,
                "status": status,
                "expect_crc": str(srow.get("expect_crc") or ""),
                "got_crc": str(res.get("got_crc") or srow.get("got_crc") or ""),
            }
            if match and not status_bad:
                good_here += 1
                covered_codes.add(code)
                passed.append(item)
            else:
                why: list[str] = []
                if not match:
                    why.append(str(res.get("reason") or "校验和不符"))
                if status_bad:
                    why.append("工序状态为" + status)
                bad.append({
                    "kind": "checksum_mismatch" if not match else "scan_status_bad",
                    "ext_code": code,
                    "scrub_code": str(srow.get("scrub_code") or ""),
                    "detail": "扫描 " + str(srow.get("scrub_code") or code) + " 未齐：" + "、".join(why),
                })
        if good_here == 0:
            missing.append({
                "kind": "no_passing_summary", "ext_code": code, "scrub_code": "",
                "detail": "区段 " + code + " 没有相符的校验扫描摘要",
            })

    route_digest = pin_digest(
        [{"start": e.get("start_lba"), "length": e.get("length_sec")} for e in extents]
    ) if extents else ""

    pinned = False
    if snap_code:
        srow = conn.execute(
            "SELECT status FROM snap_pin WHERE snap_code=?", (snap_code,)
        ).fetchone()
        pinned = bool(srow and str(srow["status"] or "") == "已钉住")
    if not pinned:
        srow = conn.execute(
            "SELECT snap_code, status FROM snap_pin WHERE vol_code=? AND status='已钉住' "
            "ORDER BY id DESC LIMIT 1",
            (vol["vol_code"],),
        ).fetchone()
        if srow:
            pinned = True
            if not snap_code:
                snap_code = str(srow["snap_code"] or "")

    complete = bool(extents) and not missing and not bad
    required = len(extents)
    covered = len(covered_codes)

    if complete:
        reason = (
            "扫描摘要齐套：" + str(covered) + "/" + str(required) + " 个区段均有相符摘要，"
            "共 " + str(len(passed)) + " 条摘要行，缺摘要锁放行"
        )
        reasons = [reason]
        label = "扫描摘要齐套"
    else:
        head = "缺摘要锁闭合：扫描摘要未齐"
        bits: list[str] = []
        if not extents:
            bits.append("卷册没有登记区段，扫描无对象")
        miss_ext = len({m["ext_code"] for m in missing if m["ext_code"]})
        if miss_ext:
            bits.append(str(miss_ext) + " 个区段缺相符摘要")
        if bad:
            bits.append(str(len(bad)) + " 条扫描摘要不符/阻断")
        detail_bits = [str(m.get("detail")) for m in missing[:4]] + [str(b.get("detail")) for b in bad[:4]]
        reason = head + "（" + "，".join(bits) + "）。" + "；".join(detail_bits)
        reasons = [head + "：" + str(b.get("detail")) for b in bad] + [str(m.get("detail")) for m in missing]
        if not reasons:
            reasons = [reason]
        label = "缺摘要锁闭合"

    checks = [
        {
            "key": "scan_coverage",
            "title": "扫描列表齐套",
            "ok": bool(extents) and covered == required,
            "detail": (str(covered) + "/" + str(required) + " 区段有相符摘要") if extents else "卷册没有区段",
        },
        {
            "key": "scan_digest",
            "title": "扫描摘要相符",
            "ok": not bad,
            "detail": "全部摘要校验相符" if not bad else str(len(bad)) + " 条摘要不符或被阻断",
        },
        {
            "key": "scan_binding",
            "title": "扫描挂靠完整",
            "ok": True,
            "detail": "扫描行均挂靠本卷在册区段，无悬空摘要",
        },
        {
            "key": "snap_route",
            "title": "快照钉路由同锁",
            "ok": complete,
            "detail": "路由策略读到齐套口径" if complete else "路由策略只读缺项拒因，不亮齐套预挂",
        },
        {
            "key": "report_port",
            "title": "一致性出报写口",
            "ok": complete,
            "detail": "写口开启，允许齐套出报" if complete else "写口关闭，缺项不得出正式报告",
        },
    ]

    report = None
    try:
        rrow = conn.execute(
            "SELECT report_code, kind, status, created_at, issued_at FROM report_issue "
            "WHERE order_key=? AND kind='formal' AND status='已出报' ORDER BY id DESC LIMIT 1",
            ("VOL:" + str(vol["vol_code"]),),
        ).fetchone()
        if rrow:
            report = dict(rrow)
    except sqlite3.OperationalError:
        report = None

    return {
        "found": True,
        "order_key": order_key_for(str(vol["vol_code"]), snap_code),
        "order_code": "CHK-" + str(vol["vol_code"]),
        "vol_code": str(vol["vol_code"]),
        "vol_status": str(vol["status"] or ""),
        "capacity_lba": vol["capacity_lba"],
        "snap_code": snap_code or "",
        "snap_pinned": bool(pinned),
        "route_digest": route_digest,
        "complete": complete,
        "locked": not complete,
        "can_issue": complete,
        "state": "complete" if complete else "locked",
        "tone": "ok" if complete else "warn",
        "label": label,
        "reason": reason,
        "reasons": reasons,
        "required_extents": required,
        "covered_extents": covered,
        "passed_summaries": len(passed),
        "scrub_total": len(scrubs),
        "missing": missing,
        "bad": bad,
        "passed": passed,
        "checks": checks,
        "report": report,
    }


def assess_order(
    payload: dict[str, Any] | None = None,
    *,
    ref: str = "",
    vol_code: str = "",
    snap_code: str = "",
    order_key: str = "",
    order_code: str = "",
) -> dict[str, Any]:
    """对外的锁评估入口：接受引用字典或关键字参数。"""
    ensure_schema()
    if payload is None:
        payload = {
            "ref": ref, "vol_code": vol_code, "snap_code": snap_code,
            "order_key": order_key, "order_code": order_code,
        }
    with connect() as conn:
        unit = resolve_unit_conn(conn, payload)
        return assess_conn(conn, vol_code=unit["vol_code"], snap_code=unit["snap_code"])


def board() -> dict[str, Any]:
    """扫描列表页用：每个卷册一张齐套灯，全部来自同一把锁。"""
    ensure_schema()
    units: list[dict[str, Any]] = []
    with connect() as conn:
        vols = conn.execute("SELECT vol_code FROM volume_book ORDER BY id").fetchall()
        for row in vols:
            units.append(assess_conn(conn, vol_code=str(row["vol_code"])))
    complete = sum(1 for item in units if item["complete"])
    return {
        "title": "缺摘要锁齐套灯板",
        "count": len(units),
        "complete": complete,
        "locked": len(units) - complete,
        "units": units,
    }
