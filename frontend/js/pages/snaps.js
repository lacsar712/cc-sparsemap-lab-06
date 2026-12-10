(function () {
  const api = "/api/snaps";
  const title = "快照钉";

  async function refresh() {
    const rows = await SM.get(api);
    SM.renderTable(document.getElementById("data-table"), rows.items || [], ["id", "status", "snap_code"]);
    const sum = await SM.get(api + "/summary");
    const bundle = await SM.get(api + "/bundle");
    const page = await SM.get(api + "/page");
    document.getElementById("summary-box").textContent = JSON.stringify({
      summary: sum,
      page: page,
      bundle_head: (bundle.lines || []).slice(0, 2)
    }, null, 2);
    await loadRoute();
  }

  // —— 快照钉路由策略：元信息归路由，灯色与拒因只来自缺摘要锁 ——
  async function loadRoute(ref) {
    const input = document.getElementById("route-ref");
    const useRef = (ref || ((input && input.value) || "SNP-A")).trim() || "SNP-A";
    if (input) input.value = useRef;
    const meta = document.getElementById("route-meta");
    const panel = document.getElementById("route-panel");
    try {
      const p = await SM.get("/api/snaps/route?ref=" + encodeURIComponent(useRef));
      const snap = p.snap || {};
      const readyChip = p.route_ready
        ? "<span class='chip ok'>route_ready · 可路由推进</span>"
        : "<span class='chip warn'>route_ready · 不就绪</span>";
      const pinChip = p.pinned
        ? "<span class='chip ok'>快照已钉住</span>"
        : "<span class='chip warn'>快照未钉住</span>";
      // pre_green 后端硬编码 false：路由策略永远不自行预挂齐套绿灯。
      meta.innerHTML =
        "<div class='route-chips'>"
        + readyChip + pinChip
        + "<span class='chip'>预挂齐套 pre_green=" + (p.pre_green ? "true" : "false") + "</span>"
        + "<span class='chip'>快照 " + SM.escapeHtml(p.snap_code || "—") + "</span>"
        + "<span class='chip'>卷册 " + SM.escapeHtml(p.vol_code || "—") + "</span>"
        + (snap.status ? "<span class='chip'>钉状态 " + SM.escapeHtml(snap.status) + "</span>" : "")
        + "</div>"
        + "<div class='route-digest muted'>路由钉印 digest：<code>" + SM.escapeHtml(p.route_digest || "（无区段布局）") + "</code></div>";
      SM.renderLockPanel(panel, p.lock, { showIssue: false });
      return p;
    } catch (ex) {
      if (meta) meta.innerHTML = "";
      if (panel) panel.innerHTML = "<div class='lock-banner locked'><div class='lock-title'>"
        + "<span class='light-dot red'></span><strong>路由策略读取失败</strong>"
        + "<span class='chip warn'>读拒因</span></div>"
        + "<p class='lock-reason'>" + SM.escapeHtml(ex.message || String(ex)) + "</p></div>";
      throw ex;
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
      } catch (ex) { SM.flash(ex, true); }
    };

    const btnRoute = document.getElementById("btn-route-load");
    if (btnRoute) btnRoute.onclick = () => loadRoute().catch((e) => SM.flash(e, true));
    const routeInput = document.getElementById("route-ref");
    if (routeInput) routeInput.addEventListener("keydown", (e) => {
      if (e.key === "Enter") { e.preventDefault(); loadRoute().catch((err) => SM.flash(err, true)); }
    });
  }

  function start() {
    bind();
    setTimeout(async () => {
      try { await SM.boot(title); await refresh(); }
      catch (e) { SM.flash(e, true); }
    }, 50);
  }
  if (document.readyState === "loading") document.addEventListener("DOMContentLoaded", start);
  else start();
})();
