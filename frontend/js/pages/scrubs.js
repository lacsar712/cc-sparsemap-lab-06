(function () {
  const api = "/api/scrubs";
  const title = "校验扫描";

  async function refresh() {
    const rows = await SM.get(api);
    SM.renderTable(document.getElementById("data-table"), rows.items || [], ["id", "status", "scrub_code"]);
    const sum = await SM.get(api + "/summary");
    const bundle = await SM.get(api + "/bundle");
    const page = await SM.get(api + "/page");
    document.getElementById("summary-box").textContent = JSON.stringify({
      summary: sum,
      page: page,
      bundle_head: (bundle.lines || []).slice(0, 2)
    }, null, 2);
    await loadScanLock();
    await loadLockBoard();
  }

  // —— 校验扫描列表的齐套灯：直接读缺摘要锁的唯一口径，不自行判断“有条好扫描即齐” ——
  async function loadScanLock(ref) {
    const input = document.getElementById("scan-lock-ref");
    const useRef = (ref || ((input && input.value) || "VOL-A")).trim() || "VOL-A";
    if (input) input.value = useRef;
    const panel = document.getElementById("scan-lock-panel");
    try {
      const lock = await SM.get("/api/reports/lock?ref=" + encodeURIComponent(useRef));
      // 扫描页只兑现灯态与拒因，不出报按钮（出报入口只在升正附页卡）。
      SM.renderLockPanel(panel, lock, { showIssue: false });
      return lock;
    } catch (ex) {
      if (panel) panel.innerHTML = "<div class='lock-banner locked'><div class='lock-title'>"
        + "<span class='light-dot red'></span><strong>齐套灯读取失败</strong>"
        + "<span class='chip warn'>锁闭</span></div>"
        + "<p class='lock-reason'>" + SM.escapeHtml(ex.message || String(ex)) + "</p></div>";
      throw ex;
    }
  }

  async function loadLockBoard() {
    const boardEl = document.getElementById("scan-lock-board");
    try {
      const board = await SM.get("/api/summary-lock/board");
      SM.renderLockBoard(boardEl, board, (vol) => {
        loadScanLock(vol).catch((e) => SM.flash(e, true));
      });
    } catch (ex) {
      if (boardEl) boardEl.innerHTML = "<p class='muted'>灯板读取失败：" + SM.escapeHtml(ex.message || String(ex)) + "</p>";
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

    const btnLock = document.getElementById("btn-scan-lock");
    if (btnLock) btnLock.onclick = () => loadScanLock().catch((e) => SM.flash(e, true));
    const lockInput = document.getElementById("scan-lock-ref");
    if (lockInput) lockInput.addEventListener("keydown", (e) => {
      if (e.key === "Enter") { e.preventDefault(); loadScanLock().catch((err) => SM.flash(err, true)); }
    });
    const btnBoard = document.getElementById("btn-scan-board");
    if (btnBoard) btnBoard.onclick = () => loadLockBoard().catch((e) => SM.flash(e, true));

    const bp = document.getElementById("btn-probe");
    if (bp) bp.onclick = async () => {
      try {
        const out = await SM.post("/api/map/scrub", {
          start: document.getElementById("scrub-start").value,
          length: document.getElementById("scrub-len").value,
          expect: document.getElementById("scrub-expect").value
        });
        document.getElementById("probe-out").textContent = JSON.stringify(out, null, 2);
      } catch (ex) { SM.flash(ex, true); }
    };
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
