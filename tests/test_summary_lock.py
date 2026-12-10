# -*- coding: utf-8 -*-
"""sparsemap-06 · 缺摘要锁 / 一致性出报 / 争用互斥 / 三面对账 验收测试。

覆盖任务口径：
- 失败测甲：扫描缺项时正式出报写口关闭，主行/边一行不落；HTTP 409 带同一把锁。
- 失败测乙：校验扫描灯、快照钉路由策略、升正放行附页三个读路径同源，缺项全红、
  不得亮齐套预挂、不得把缺项单刷成已升正。
- 争用测：同核验单 16 线程（同进程双台）与 4 进程（跨进程双台）抢出，
  恰好一份正式报告、后到幂等、无撞车、边数对齐。
- 吞吐测：120 个齐套单元 16 线程写入稳态，编号全异、零异常、零主键指标增长。
- 账实测：影子报告不冒充正式；主行/边篡改被 reconcile 抓出。
"""
from __future__ import annotations

import json
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import pytest

from auth import login
from db import connect, now_iso
from http_core import handle
from seed import seed_data
from services import map_gate, promotes_svc, reports_svc, scrubs_svc, snaps_svc
from services.map_core import scrub_checksum
from services.summary_lock import SummaryLockClosedError, assess_order, board as lock_board


# ---------------------------------------------------------------------------
# 夹具与构造助手
# ---------------------------------------------------------------------------

@pytest.fixture()
def lab(tmp_path, monkeypatch):
    """每个用例独立数据目录 + 种子主数据 + 清零进程内撞车指标。"""
    monkeypatch.setenv("SPARSEMAP_DATA", str(tmp_path))
    monkeypatch.setattr(reports_svc, "PK_COLLISIONS", 0)
    seed_data()
    return tmp_path


def make_unit(vol: str, *, with_scan: bool = True, start: int = 0, length: int = 4096,
              cap: int = 8192, vol_status: str = "已登记", ext_code: str | None = None,
              scrub_code: str | None = None, scan_status: str = "校验通过") -> dict:
    """直插一个迷你核验单（卷 + 一条对齐区段 + 可选一条重算相符摘要）。"""
    ts = now_iso()
    ext_code = ext_code or ("EXT-" + vol)
    scrub_code = scrub_code or ("SCR-" + vol)
    crc = scrub_checksum(start, length)
    with connect() as conn:
        conn.execute(
            "INSERT INTO volume_book(vol_code,label,sector_bytes,capacity_lba,status,note,"
            "actor,created_at,updated_at) VALUES (?,?,?,?,?,?,?,?,?)",
            (vol, vol + "迷你卷", 512, cap, vol_status, "验收构造", "tester", ts, ts),
        )
        conn.execute(
            "INSERT INTO extent_alloc(ext_code,vol_code,start_lba,length_sec,status,note,"
            "actor,created_at,updated_at) VALUES (?,?,?,?,?,?,?,?,?)",
            (ext_code, vol, start, length, "已分配", "验收构造", "tester", ts, ts),
        )
        if with_scan:
            conn.execute(
                "INSERT INTO scrub_scan(scrub_code,ext_code,expect_crc,got_crc,status,note,"
                "actor,created_at,updated_at) VALUES (?,?,?,?,?,?,?,?,?)",
                (scrub_code, ext_code, crc, crc, scan_status, "验收构造", "tester", ts, ts),
            )
    return {"vol": vol, "ext": ext_code, "scrub": scrub_code, "crc": crc,
            "start": start, "length": length}


def counts_for_order(order_key: str) -> dict:
    with connect() as conn:
        formal = conn.execute(
            "SELECT COUNT(*) AS c FROM report_issue WHERE order_key=? "
            "AND kind='formal' AND status='已出报'", (order_key,)
        ).fetchone()["c"]
        all_reports = conn.execute(
            "SELECT COUNT(*) AS c FROM report_issue WHERE order_key=?", (order_key,)
        ).fetchone()["c"]
        edges = conn.execute(
            "SELECT COUNT(*) AS c FROM report_edge WHERE order_key=?", (order_key,)
        ).fetchone()["c"]
        appendix = conn.execute(
            "SELECT COUNT(*) AS c FROM appendix_edge WHERE order_key=?", (order_key,)
        ).fetchone()["c"]
    return {"formal": formal, "all_reports": all_reports, "edges": edges, "appendix": appendix}


def http_json(method: str, path: str, body: dict | None = None, token: str | None = None):
    cookies = {"sparsemap_session": token} if token else {}
    headers = {"X-Sparsemap-Token": token} if token else {}
    st, raw, _ct, _setc, _delc, _redir = handle(method, path, body or {}, cookies, headers)
    return st, json.loads(raw.decode("utf-8"))


# ---------------------------------------------------------------------------
# 失败测甲：缺项时出报写口关闭，主行/边不落；补齐后放行
# ---------------------------------------------------------------------------

def test_failure_a_port_closed_when_scan_missing_then_opens(lab):
    make_unit("VOL-T", with_scan=False)

    lock = assess_order(vol_code="VOL-T")
    assert lock["complete"] is False and lock["locked"] is True
    assert lock["can_issue"] is False
    assert lock["required_extents"] == 1 and lock["covered_extents"] == 0
    assert any(m["ext_code"] == "EXT-VOL-T" for m in lock["missing"])
    board = lock_board()
    assert any(u["vol_code"] == "VOL-T" and u["locked"] for u in board["units"])

    # 服务写口：抛锁闭合，事务回滚，正式主行/出报边/附页边一行都不落。
    with pytest.raises(SummaryLockClosedError) as ei:
        reports_svc.issue_report({"vol_code": "VOL-T", "title": "甲面测"}, "tester")
    assert ei.value.assessment["complete"] is False
    assert counts_for_order("VOL:VOL-T") == {
        "formal": 0, "all_reports": 0, "edges": 0, "appendix": 0}

    # HTTP 层：409 + 错误码 + 同一份锁载荷（前端据此重绘红面板）。
    token = login("admin", "admin123")
    st, data = http_json("POST", "/api/reports/issue",
                         {"vol_code": "VOL-T", "title": "甲面测"}, token)
    assert st == 409
    assert data["code"] == "SUMMARY_LOCK_CLOSED"
    assert data["lock"]["complete"] is False
    assert "缺摘要锁闭合" in data["error"]

    # 只读账号即使绕到 HTTP 写口也被角色门挡住（403）。
    obs = login("observer", "admin123")
    st_obs, data_obs = http_json("POST", "/api/reports/issue",
                                 {"vol_code": "VOL-T"}, obs)
    assert st_obs == 403

    # 补齐唯一区段的相符摘要（走扫描服务，待扫描 + 正确期望会自动判通过）。
    crc = scrub_checksum(0, 4096)
    scrubs_svc.create_item({
        "scrub_code": "SCR-T1", "ext_code": "EXT-VOL-T",
        "expect_crc": crc, "status": "待扫描", "note": "甲面补扫",
    }, "tester")

    lock2 = assess_order(vol_code="VOL-T")
    assert lock2["complete"] is True, lock2["reason"]
    assert lock2["passed_summaries"] == 1

    item = reports_svc.issue_report({"vol_code": "VOL-T", "title": "甲面补齐出报"}, "tester")
    assert item["created"] is True
    assert item["report_code"].startswith("RPT-") and "SHD" not in item["report_code"]
    assert len(item["edges"]) == 1 and item["edges"][0]["scrub_code"] == "SCR-T1"
    assert counts_for_order("VOL:VOL-T")["formal"] == 1
    assert counts_for_order("VOL:VOL-T")["edges"] == 1

    # HTTP 重复抢出：幂等取回同一报告，不新增主行。
    st2, data2 = http_json("POST", "/api/reports/issue", {"vol_code": "VOL-T"}, token)
    assert st2 == 200 and data2["created"] is False
    assert data2["item"]["report_code"] == item["report_code"]
    assert counts_for_order("VOL:VOL-T")["formal"] == 1

    rec = reports_svc.reconcile()
    assert rec["ok"] is True, rec["mismatches"]


def test_failure_a_thickened_main_row_with_edges_still_rejected(lab):
    """加厚面甲：即使有人试图先落主行并绑边，正常写口在缺项时也绝不产生这些行；
    而直接伪造的“主行已落 + 边已绑”会被对账判为硬不齐。"""
    make_unit("VOL-X", with_scan=False)
    with pytest.raises(SummaryLockClosedError):
        reports_svc.issue_report({"vol_code": "VOL-X"}, "tester")
    assert counts_for_order("VOL:VOL-X")["formal"] == 0

    ts = now_iso()
    fake_code = "RPT-FAKE-X"
    with connect() as conn:
        conn.execute(
            "INSERT INTO report_issue(report_code,order_key,vol_code,snap_code,route_digest,"
            "title,kind,status,summary_json,required_extents,covered_extents,passed_summaries,"
            "scrub_total,missing_json,lock_reason,actor,created_at,updated_at,issued_at) "
            "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (fake_code, "VOL:VOL-X", "VOL-X", "", "", "伪造甲面", "formal", "已出报",
             "{}", 1, 0, 0, 0, "[]", "缺项", "bad", ts, ts, ts),
        )
        conn.execute(
            "INSERT INTO report_edge(report_code,order_key,scrub_code,ext_code,expect_crc,"
            "got_crc,edge_digest,created_at) VALUES (?,?,?,?,?,?,?,?)",
            (fake_code, "VOL:VOL-X", "SCR-GHOST", "EXT-VOL-X", "00000000", "00000000",
             "x", ts),
        )
    rec = reports_svc.reconcile()
    assert rec["ok"] is False
    joined = "\n".join(rec["mismatches"])
    assert "已落账但扫描仍缺项" in joined
    assert "不存在的扫描摘要" in joined or "挂靠区段" in joined


# ---------------------------------------------------------------------------
# 失败测乙：三处读路径同挂一把锁，无假绿 / 无齐套预挂
# ---------------------------------------------------------------------------

def test_failure_b_three_read_paths_share_one_lock(lab):
    # 新卷：有区段、已钉快照，但完全没有扫描摘要（编号避开种子 VOL-A..E）。
    make_unit("VOL-TB", with_scan=False)
    snap = snaps_svc.create_item({
        "snap_code": "SNP-TB", "vol_code": "VOL-TB", "status": "已钉住", "note": "乙面",
    }, "tester")
    assert snap["status"] == "已钉住"

    # 读路径 1：扫描齐套锁本身。
    lock = assess_order(snap_code="SNP-TB")
    assert lock["complete"] is False and lock["locked"] is True
    assert any(m["ext_code"] == "EXT-VOL-TB" for m in lock["missing"])

    # 读路径 2：快照钉路由策略不得就绪、不得预挂齐套。
    policy = snaps_svc.route_policy("SNP-TB")
    assert policy["route_ready"] is False
    assert policy["pinned"] is True
    assert policy["pre_green"] is False
    assert policy["lock"]["complete"] is False
    assert "缺摘要锁闭合" in policy["reason"]

    # 读路径 3a：跨页门快照的 readiness 与 summary_lock 同口径。
    snap_view = map_gate.snapshot("SNP-TB")
    assert snap_view["readiness"]["ready"] is False
    assert snap_view["summary_lock"]["complete"] is False
    scrub_check = next(c for c in snap_view["readiness"]["checks"]
                       if c["title"] == "扫描相符")
    assert scrub_check["ok"] is False and "缺少校验扫描摘要" in scrub_check["detail"]

    # 读路径 3b：升正附页不得给出可升正口径；强写“已升正”被门挡住且不落单/边。
    view = promotes_svc.appendix_view("SNP-TB")
    assert view["can_promote"] is False
    assert view["lock"]["locked"] is True
    with pytest.raises(ValueError, match="挡住"):
        promotes_svc.create_item({
            "promo_code": "PRM-TB", "snap_code": "SNP-TB",
            "signer": "值班员", "gate_note": "乙面假绿尝试", "status": "已升正",
        }, "tester")
    with connect() as conn:
        assert conn.execute(
            "SELECT COUNT(*) c FROM promote_sign WHERE promo_code='PRM-TB'"
        ).fetchone()["c"] == 0
        assert conn.execute(
            "SELECT COUNT(*) c FROM appendix_edge WHERE promo_code='PRM-TB'"
        ).fetchone()["c"] == 0

    # 种子里的 VOL-C / SNP-C / PRM-C 同样是缺项面：三个读口一律红。
    assert assess_order(snap_code="SNP-C")["complete"] is False
    assert snaps_svc.route_policy("SNP-C")["route_ready"] is False
    assert snaps_svc.route_policy("SNP-C")["pre_green"] is False
    assert map_gate.snapshot("PRM-C")["readiness"]["ready"] is False
    assert promotes_svc.appendix_view("PRM-C")["can_promote"] is False

    # 只堵出报写口不可能修好假绿：这里根本没走出报，三个读口依然全部读拒因
    # （上面的断言本身即证明）。补齐扫描后，锁与路由立即转绿。
    crc = scrub_checksum(0, 4096)
    scrubs_svc.create_item({
        "scrub_code": "SCR-TB1", "ext_code": "EXT-VOL-TB",
        "expect_crc": crc, "status": "待扫描",
    }, "tester")
    lock_ok = assess_order(snap_code="SNP-TB")
    assert lock_ok["complete"] is True, lock_ok["reason"]
    assert snaps_svc.route_policy("SNP-TB")["route_ready"] is True
    assert promotes_svc.appendix_view("SNP-TB")["can_promote"] is True


def test_failure_b_green_chain_allows_promote_and_appendix_complete(lab):
    """齐套后只留可推进绿灯：种子 VOL-A 全链齐，新升正单可落且附页边记 complete。"""
    item = promotes_svc.create_item({
        "promo_code": "PRM-A2", "snap_code": "SNP-A",
        "signer": "值班员", "gate_note": "齐套放行", "status": "已升正",
    }, "tester")
    assert item["status"] == "已升正"
    view = promotes_svc.appendix_view("PRM-A2")
    assert view["can_promote"] is True
    edge = view["appendix_edges"][-1]
    assert edge["lock_state"] == "complete"
    assert edge["order_key"] == "VOL:VOL-A"

    # 齐套单元出报后，附页联读能读到一锤定音的正式报告。
    rep = reports_svc.issue_report({"vol_code": "VOL-A"}, "tester")
    view2 = promotes_svc.appendix_view("SNP-A")
    assert view2["formal_report"] is not None
    assert view2["formal_report"]["report_code"] == rep["report_code"]
    rec = reports_svc.reconcile()
    assert rec["ok"] is True, rec["mismatches"]


# ---------------------------------------------------------------------------
# 争用测：同核验单并发抢出，恰好一份正式报告、后到幂等
# ---------------------------------------------------------------------------

def test_contention_same_order_16_threads_single_formal(lab):
    barrier = threading.Barrier(16)

    def race(_i):
        barrier.wait()
        try:
            item = reports_svc.issue_report(
                {"vol_code": "VOL-A", "title": "双台同戳抢出"}, "race")
            return {"ok": True, "code": item["report_code"],
                    "created": bool(item.get("created")), "err": ""}
        except Exception as exc:  # 并发中任何异常都算争用失败
            return {"ok": False, "code": "", "created": False, "err": repr(exc)}

    with ThreadPoolExecutor(max_workers=16) as pool:
        outcomes = list(pool.map(race, range(16)))

    assert all(o["ok"] for o in outcomes), [o["err"] for o in outcomes if not o["ok"]]
    codes = {o["code"] for o in outcomes}
    assert len(codes) == 1, codes
    winner_code = next(iter(codes))
    assert sum(1 for o in outcomes if o["created"] is True) == 1
    assert reports_svc.pk_collision_count() == 0

    c = counts_for_order("VOL:VOL-A")
    assert c["formal"] == 1 and c["all_reports"] == 1 and c["edges"] == 2, c

    # 32 路突发再抢：全部幂等取回同一行，无异常、无新增。
    with ThreadPoolExecutor(max_workers=32) as pool:
        again = list(pool.map(
            lambda _i: reports_svc.issue_report({"vol_code": "VOL-A"}, "race"),
            range(32),
        ))
    assert all(item["report_code"] == winner_code for item in again)
    assert all(item.get("created") is False for item in again)
    assert counts_for_order("VOL:VOL-A")["formal"] == 1
    assert reports_svc.pk_collision_count() == 0

    rec = reports_svc.reconcile()
    assert rec["ok"] is True, rec["mismatches"]
    assert rec["counts"]["formal"] == 1 and rec["counts"]["edges"] == 2


def _mp_issue(vol: str) -> dict:
    """跨进程争用 worker（fork 继承测试环境变量与已种子的库）。"""
    try:
        item = reports_svc.issue_report({"vol_code": vol}, "mp-race")
        return {"ok": True, "code": item.get("report_code"),
                "created": bool(item.get("created")), "err": ""}
    except Exception as exc:
        return {"ok": False, "code": "", "created": False, "err": repr(exc)}


def test_contention_cross_process_single_formal(lab):
    import multiprocessing as mp

    make_unit("VOL-MP")
    ctx = mp.get_context("fork")
    with ctx.Pool(processes=4) as pool:
        outcomes = pool.map(_mp_issue, ["VOL-MP"] * 8)

    assert all(o["ok"] for o in outcomes), [o["err"] for o in outcomes if not o["ok"]]
    assert len({o["code"] for o in outcomes}) == 1
    c = counts_for_order("VOL:VOL-MP")
    assert c["formal"] == 1 and c["edges"] == 1, c
    rec = reports_svc.reconcile()
    assert rec["ok"] is True, rec["mismatches"]


# ---------------------------------------------------------------------------
# 吞吐压测：120 个齐套单元并发写入，编号全异、零异常、零撞车指标
# ---------------------------------------------------------------------------

def test_throughput_write_path_stable(lab, capsys):
    n_units = 120
    for i in range(n_units):
        make_unit(f"VOL-TH{i:03d}")

    start = time.perf_counter()
    with ThreadPoolExecutor(max_workers=16) as pool:
        items = list(pool.map(
            lambda i: reports_svc.issue_report({"vol_code": f"VOL-TH{i:03d}"}, "吞吐"),
            range(n_units),
        ))
    elapsed = time.perf_counter() - start
    rate = n_units / elapsed

    codes = [it["report_code"] for it in items]
    assert len(set(codes)) == n_units  # 无编号撞车
    assert all(it.get("created") is True for it in items)
    assert reports_svc.pk_collision_count() == 0
    for i in range(n_units):
        assert counts_for_order(f"VOL:VOL-TH{i:03d}")["formal"] == 1

    rec = reports_svc.reconcile()
    assert rec["ok"] is True, rec["mismatches"][:5]
    assert rec["counts"]["formal"] == n_units
    assert rec["counts"]["edges"] == n_units

    # 同一已出报单 32 线程突发幂等。
    with ThreadPoolExecutor(max_workers=32) as pool:
        burst = list(pool.map(
            lambda _i: reports_svc.issue_report({"vol_code": "VOL-TH000"}, "吞吐突发"),
            range(32),
        ))
    assert len({it["report_code"] for it in burst}) == 1
    assert all(it.get("created") is False for it in burst)

    print(f"\n[吞吐自检] units={n_units} workers=16 elapsed={elapsed:.3f}s "
          f"rate={rate:.1f} reports/s pk_collisions={reports_svc.pk_collision_count()} "
          f"reconcile_ok={rec['ok']}")
    # 保守稳态线：本机/容器内远高于此；真正的压测脚本另跑 HTTP 链路给数字。
    assert rate >= 10.0, f"写入吞吐过低: {rate:.1f} reports/s"


# ---------------------------------------------------------------------------
# 账实一致：影子报告不冒充正式；篡改被对账捕获
# ---------------------------------------------------------------------------

def test_shadow_not_formal_and_reconcile_catches_corruption(lab):
    shadow = reports_svc.record_shadow({"vol_code": "VOL-C", "title": "缺项影子留痕"}, "tester")
    assert shadow["kind"] == "shadow"
    assert shadow["status"] == reports_svc.STATUS_SHADOW
    assert shadow["report_code"].startswith("RPT-SHD-")

    rec = reports_svc.reconcile()
    assert rec["ok"] is True, rec["mismatches"]
    assert rec["counts"]["shadow"] >= 1
    assert rec["counts"]["formal"] == 0

    # 伪造失败测甲的“主行已落而扫描仍缺”：对账必须硬不齐。
    ts = now_iso()
    with connect() as conn:
        conn.execute(
            "INSERT INTO report_issue(report_code,order_key,vol_code,kind,status,title,"
            "summary_json,required_extents,covered_extents,passed_summaries,scrub_total,"
            "missing_json,lock_reason,actor,created_at,updated_at,issued_at) "
            "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            ("RPT-BAD-C", "VOL:VOL-C", "VOL-C", "formal", "已出报", "伪造",
             "{}", 1, 0, 0, 1, "[]", "缺项", "bad", ts, ts, ts),
        )
    rec_bad = reports_svc.reconcile()
    assert rec_bad["ok"] is False
    assert any("已落账但扫描仍缺项" in m for m in rec_bad["mismatches"])

    # 清掉伪造行，正常出报 VOL-A，再篡改出报边校验和 / 删边，对账都要抓。
    with connect() as conn:
        conn.execute("DELETE FROM report_issue WHERE report_code='RPT-BAD-C'")
    rep = reports_svc.issue_report({"vol_code": "VOL-A"}, "tester")
    code = rep["report_code"]

    with connect() as conn:
        conn.execute("UPDATE report_edge SET expect_crc='deadbeef' WHERE report_code=?", (code,))
    rec_tamper = reports_svc.reconcile()
    assert rec_tamper["ok"] is False
    assert any("期望校验和与扫描主册不一致" in m for m in rec_tamper["mismatches"])

    with connect() as conn:
        conn.execute(
            "DELETE FROM report_edge WHERE id=(SELECT id FROM report_edge "
            "WHERE report_code=? ORDER BY id LIMIT 1)", (code,),
        )
    rec_missing_edge = reports_svc.reconcile()
    assert rec_missing_edge["ok"] is False
    assert any("出报边行数" in m and "对不上" in m for m in rec_missing_edge["mismatches"])
