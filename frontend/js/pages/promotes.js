(function () {
  const api = "/api/promotes";
  const title = "升正放行";

  async function refresh() {
    const rows = await SM.get(api);
    SM.renderTable(document.getElementById("data-table"), rows.items || [], ["id", "status", "promo_code"]);
    const sum = await SM.get(api + "/summary");
    const bundle = await SM.get(api + "/bundle");
    const page = await SM.get(api + "/page");
    document.getElementById("summary-box").textContent = JSON.stringify({
      summary: sum,
      page: page,
      bundle_head: (bundle.lines || []).slice(0, 2)
    }, null, 2);
    await loadLock();
    await refreshIssue();
  }

  // —— 缺摘要锁：升正附页与出报写口同一份拒因 ——
  function lockRefValue() {
    const input = document.getElementById("lock-ref");
    return ((input && input.value) || "VOL-A").trim() || "VOL-A";
  }

  async function loadLock(ref) {
    const useRef = (ref || lockRefValue()).trim() || "VOL-A";
    const input = document.getElementById("lock-ref");
    if (input) input.value = useRef;
    const panel = document.getElementById("lock-panel");
    try {
      const lock = await SM.get("/api/reports/lock?ref=" + encodeURIComponent(useRef));
      SM.renderLockPanel(panel, lock, { onIssue: issueReport });
      return lock;
    } catch (ex) {
      if (panel) {
        panel.innerHTML = "<div class='lock-banner locked'><div class='lock-title'>"
          + "<span class='light-dot red'></span><strong>锁态读取失败</strong>"
          + "<span class='chip warn'>读拒因</span></div>"
          + "<p class='lock-reason'>" + SM.escapeHtml(ex.message || String(ex)) + "</p></div>";
      }
      throw ex;
    }
  }

  async function issueReport(lock) {
    const panel = document.getElementById("lock-panel");
    const body = {
      ref: lock.vol_code,
      vol_code: lock.vol_code,
      snap_code: lock.snap_code || "",
      title: "一致性报告-" + lock.vol_code
    };
    try {
      const res = await SM.post("/api/reports/issue", body);
      const item = res.item || {};
      SM.flash(
        (res.created === false || item.idempotent
          ? "同单重复抢出 · 幂等取回正式报告 "
          : "齐套出报成功 · 正式报告 ") + (item.report_code || ""),
        false
      );
      await Promise.all([loadLock(lock.vol_code), refreshIssue(), runReconcile(true)]);
    } catch (ex) {
      // 后端 409 带同一把锁的完整拒因：立即用服务端口径重绘红面板，不允许前端假绿。
      if (ex.data && ex.data.lock) {
        SM.renderLockPanel(panel, ex.data.lock, { onIssue: issueReport });
      }
      SM.flash(ex.message || "出报被缺摘要锁拒绝", true);
    }
  }

  async function refreshIssue() {
    const rows = await SM.get("/api/reports");
    // 只映射扁平列，避免 summary/missing 嵌套对象被通用表格渲染成 [object Object]。
    const items = (rows.items || []).map((r) => ({
      report_code: r.report_code,
      order_key: r.order_key,
      kind: r.kind,
      status: r.status,
      vol_code: r.vol_code,
      snap_code: r.snap_code,
      passed_summaries: r.passed_summaries,
      created_at: r.created_at
    }));
    SM.renderTable(
      document.getElementById("issue-table"),
      items,
      ["report_code", "order_key", "kind", "status", "vol_code", "snap_code", "passed_summaries", "created_at"]
    );
  }

  async function runReconcile(silent) {
    const badge = document.getElementById("reconcile-badge");
    const out = document.getElementById("reconcile-out");
    try {
      const r = await SM.get("/api/reports/reconcile");
      if (out) {
        out.classList.remove("hidden");
        out.textContent = JSON.stringify(r, null, 2);
      }
      if (badge) {
        badge.className = "chip " + (r.ok ? "ok" : "warn");
        badge.textContent = r.ok
          ? "三面对账一致 · formal=" + r.counts.formal + " / edges=" + r.counts.edges
            + " / appendix=" + r.counts.appendix_edges + " / pk=" + r.counts.pk_collisions
          : "三面对账不齐 · " + (r.mismatches || []).length + " 项硬差异";
      }
      return r;
    } catch (ex) {
      if (badge) { badge.className = "chip warn"; badge.textContent = "对账读取失败"; }
      if (!silent) SM.flash(ex, true);
    }
  }

  function bind() {
    SM.wireChrome();
    document.getElementById("btn-refresh").onclick = () => refresh().catch((e) => SM.flash(e, true));
    document.getElementById("action-form").onsubmit = async (e) => {
      e.preventDefault();
      try {
        const fd = new FormData(e.target);
        const body = {};
        fd.forEach((v, k) => { body[k] = v; });
        await SM.post(api, body);
        SM.flash(title + "已写入", false);
        e.target.reset();
        await refresh();
      } catch (ex) { SM.flash(ex, true); }
    };
    document.getElementById("btn-cross").onclick = async () => {
      try {
        const ref = document.getElementById("cross-ref").value.trim();
        const out = await SM.get("/api/gate/snapshot?ref=" + encodeURIComponent(ref));
        document.getElementById("cross-out").textContent = JSON.stringify(out, null, 2);
        SM.renderReadiness(document.getElementById("readiness-box"), out.readiness);
        // 跨页联读内嵌同一把锁：升正页看到的页态必须与附页卡完全一致。
        if (out.summary_lock) {
          SM.renderLockPanel(document.getElementById("cross-lock"), out.summary_lock, { showIssue: false });
        }
      } catch (ex) { SM.flash(ex, true); }
    };

    const btnLock = document.getElementById("btn-lock-load");
    if (btnLock) btnLock.onclick = () => loadLock().catch((e) => SM.flash(e, true));
    const lockInput = document.getElementById("lock-ref");
    if (lockInput) lockInput.addEventListener("keydown", (e) => {
      if (e.key === "Enter") { e.preventDefault(); loadLock().catch((err) => SM.flash(err, true)); }
    });
    const btnRecon = document.getElementById("btn-reconcile");
    if (btnRecon) btnRecon.onclick = () => runReconcile(false);
  }

  function start() {
    bind();
    setTimeout(async () => {
      try {
        await SM.boot(title);
        await refresh();
        runReconcile(true);
      } catch (e) { SM.flash(e, true); }
    }, 50);
  }
  if (document.readyState === "loading") document.addEventListener("DOMContentLoaded", start);
  else start();
})();
