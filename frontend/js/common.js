window.SM = {
  tokenKey: "sparsemap_token",
  sectorKeys: { capacity_lba: 1, start_lba: 1, length_sec: 1, hole_lba: 1, hole_len: 1, pin_lba: 1 },
  getToken() { try { return sessionStorage.getItem(this.tokenKey) || ""; } catch (e) { return ""; } },
  setToken(token) {
    try {
      if (token) sessionStorage.setItem(this.tokenKey, token);
      else sessionStorage.removeItem(this.tokenKey);
    } catch (e) {}
  },
  headers(extra) {
    const h = Object.assign({}, extra || {});
    const token = this.getToken();
    if (token) h["X-Sparsemap-Token"] = token;
    return h;
  },
  wireChrome() {
    const btn = document.getElementById("btn-logout");
    if (btn && !btn.dataset.bound) {
      btn.dataset.bound = "1";
      btn.onclick = async () => {
        try { await this.post("/api/logout", {}); } catch (e) {}
        this.setToken("");
        location.href = "/login";
      };
    }
    document.querySelectorAll("nav.sm-rail a").forEach((a) => {
      const href = a.getAttribute("href") || "";
      if (location.pathname.endsWith(href)) a.classList.add("active");
    });
  },
  chipForStatus(st) {
    const s = String(st || "");
    const bad = ["未对齐", "越界", "重叠", "校验不符", "阻断", "失败"];
    const good = ["已登记", "已分配", "已打洞", "已提交", "校验通过", "已钉住", "已升正"];
    if (bad.some((x) => s.indexOf(x) >= 0)) return "<span class='chip warn'>" + s + "</span>";
    if (good.some((x) => s.indexOf(x) >= 0)) return "<span class='chip ok'>" + s + "</span>";
    return "<span class='chip'>" + s + "</span>";
  },
  cell(key, value) {
    if (key === "status") return this.chipForStatus(value);
    if (this.sectorKeys[key] && value !== "" && value !== null && value !== undefined && !isNaN(Number(value))) {
      const n = Number(value);
      return n + " 扇区（" + (n * 512) + " 字节）";
    }
    if (value === null || value === undefined) return "";
    return String(value);
  },
  async boot(title) {
    this.wireChrome();
    let me = null;
    try { me = await this.get("/api/me"); } catch (e) { me = null; }
    if (!me || !me.user) { location.href = "/login"; return; }
    this.user = me.user;
    const banner = document.getElementById("session-banner");
    if (banner) banner.textContent = me.user.username + " · " + me.user.role + (title ? " · " + title : "");
    if (me.user.role !== "mapper") {
      document.querySelectorAll("[data-write-only]").forEach((el) => {
        el.style.opacity = "0.55";
        el.querySelectorAll("input,button,select,textarea").forEach((node) => { node.disabled = true; });
      });
    }
    this.renderChainHint();
  },
  renderChainHint() {
    const box = document.getElementById("triage-hint");
    if (!box) return;
    this.get("/api/gate/triage").then((data) => {
      if (!data.items || !data.items.length) {
        box.innerHTML = "<span class='chip ok'>当前没有阻断</span>";
        return;
      }
      box.innerHTML = "<p class='muted'>共 " + data.count + " 条</p><ul>" +
        data.items.slice(0, 12).map((item) => "<li>" + this.chipForStatus(item.kind) + " " + item.ref + " · " + item.text + "</li>").join("") +
        "</ul>";
    }).catch((e) => { box.textContent = e.message || String(e); });
  },
  renderReadiness(el, readiness) {
    if (!el || !readiness) return;
    const checks = readiness.checks || [];
    el.innerHTML = "<p>" + (readiness.summary_zh || "") + "</p>" + checks.map((c) =>
      "<div class='chip " + (c.ok ? "ok" : "warn") + "'>" + c.title + "：" + (c.ok ? "可继续" : "挡住") + "</div> <span class='muted'>" + c.detail + "</span><br/>"
    ).join("");
  },
  async get(url) {
    const r = await fetch(url, { credentials: "same-origin", headers: this.headers() });
    if (r.status === 401) { this.setToken(""); location.href = "/login"; throw new Error("未登录"); }
    return r.json();
  },
  async post(url, body) {
    const r = await fetch(url, {
      method: "POST",
      credentials: "same-origin",
      headers: this.headers({ "Content-Type": "application/json" }),
      body: JSON.stringify(body || {})
    });
    const data = await r.json().catch(() => ({}));
    if (!r.ok) {
      const err = new Error(data.error || data.reason || ("HTTP " + r.status));
      err.status = r.status;
      err.data = data;
      throw err;
    }
    return data;
  },
  async api(method, url, body) {
    const data = await this.post(url, body);
    if (data.token) this.setToken(data.token);
    return data;
  },
  renderTable(el, rows, prefer) {
    if (!el) return;
    if (!rows || !rows.length) { el.innerHTML = "<p class='muted'>暂无数据</p>"; return; }
    const keys = prefer && prefer.length ? Array.from(new Set(prefer.concat(Object.keys(rows[0])))) : Object.keys(rows[0]);
    el.innerHTML = "<table><thead><tr>" + keys.map((k) => "<th>" + k + "</th>").join("") + "</tr></thead><tbody>" +
      rows.map((row) => "<tr>" + keys.map((k) => "<td>" + SM.cell(k, row[k]) + "</td>").join("") + "</tr>").join("") +
      "</tbody></table>";
  },
  flash(msg, isErr) {
    const bar = document.getElementById("flash-bar");
    const text = String(msg && msg.message ? msg.message : msg);
    if (!bar) { alert(text); return; }
    bar.classList.remove("hidden");
    bar.classList.toggle("err", !!isErr);
    bar.textContent = text;
  },
  escapeHtml(s) {
    return String(s == null ? "" : s)
      .replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;").replace(/'/g, "&#39;");
  },
  // 三页共用的“缺摘要锁”唯一页态渲染：
  // 锁闭只渲染红色拒因 + 禁用出报；齐套且未出报只渲染绿色可推进 + 可用出报；
  // 已正式出报则只留一锤定音的最终行。缺项灯与出报灯永不同屏并写。
  renderLockPanel(el, lock, opts) {
    if (!el) return;
    opts = opts || {};
    if (!lock) { el.innerHTML = "<p class='muted'>锁态暂不可用</p>"; return; }
    const locked = !!lock.locked;
    const role = (this.user && this.user.role) || "";
    const writable = role === "mapper";
    const existing = lock.report || opts.report || null;
    let html = "<div class='lock-banner " + (locked ? "locked" : "complete") + "'>"
      + "<div class='lock-title'>"
      + "<span class='light-dot " + (locked ? "red" : "green") + "'></span>"
      + "<strong>" + this.escapeHtml(lock.label || (locked ? "缺摘要锁闭合" : "扫描摘要齐套")) + "</strong>"
      + "<span class='chip " + (locked ? "warn" : "ok") + "'>" + (locked ? "缺项锁 · 读拒因" : "齐套 · 可推进") + "</span>"
      + "</div>"
      + "<p class='lock-reason'>" + this.escapeHtml(lock.reason || "") + "</p>"
      + "<div class='lock-meter'>区段覆盖 " + Number(lock.covered_extents || 0) + "/" + Number(lock.required_extents || 0)
      + "　相符摘要行 " + Number(lock.passed_summaries || 0) + "/" + Number(lock.scrub_total || 0)
      + (lock.snap_code ? "　路由快照 " + this.escapeHtml(lock.snap_code) : "")
      + (lock.route_digest ? "　钉印 " + this.escapeHtml(lock.route_digest) : "")
      + "</div>";
    if (locked && (lock.missing || []).length) {
      html += "<ul class='lock-missing'>" + (lock.missing || []).slice(0, 12).map((m) =>
        "<li><span class='chip warn'>" + this.escapeHtml(m.kind || "缺项") + "</span> "
        + this.escapeHtml(m.ext_code || "") + " " + this.escapeHtml(m.detail || "") + "</li>"
      ).join("") + "</ul>";
    }
    if (locked && (lock.bad || []).length) {
      html += "<ul class='lock-missing'>" + (lock.bad || []).slice(0, 12).map((b) =>
        "<li><span class='chip warn'>不符</span> " + this.escapeHtml(b.scrub_code || "") + " " + this.escapeHtml(b.detail || "") + "</li>"
      ).join("") + "</ul>";
    }
    html += "</div>";

    if (existing && existing.status === "已出报" && existing.kind !== "shadow") {
      html += "<div class='lock-final'><span class='chip ok'>已正式出报 · 一锤定音</span>"
        + "报告号 <b>" + this.escapeHtml(existing.report_code) + "</b>"
        + (existing.issued_at || existing.created_at ? " · " + this.escapeHtml(existing.issued_at || existing.created_at) : "")
        + "<div class='muted'>同核验单重复抢出将幂等取回本行，页态不再改口。</div></div>";
    } else if (opts.showIssue !== false) {
      const disabled = locked || !writable;
      const label = opts.issueLabel || (locked ? "缺项未清 · 出报钮锁定" : "齐套 · 点击出报");
      html += "<div class='lock-actions'>"
        + "<button type='button' class='btn-issue' id='btn-issue-report'" + (disabled ? " disabled" : "") + ">"
        + this.escapeHtml(label) + "</button>"
        + (writable ? "" : "<span class='muted'>当前为只读账号，出报钮不可用</span>")
        + "</div>";
    }
    el.innerHTML = html;
    const btn = document.getElementById("btn-issue-report");
    if (btn && opts.onIssue) {
      btn.onclick = () => { if (!btn.disabled) opts.onIssue(lock); };
    }
  },
  renderLockBoard(el, board, onPick) {
    if (!el) return;
    const units = (board && board.units) || [];
    if (!units.length) { el.innerHTML = "<p class='muted'>没有卷册核验单</p>"; return; }
    el.innerHTML = "<div class='lock-board'>" + units.map((u) => {
      const locked = !!u.locked;
      const report = u.report || null;
      return "<button type='button' class='lock-row " + (locked ? "is-locked" : "is-complete") + "' data-vol='" + this.escapeHtml(u.vol_code) + "'>"
        + "<span class='light-dot " + (locked ? "red" : "green") + "'></span>"
        + "<span class='lock-row-name'>" + this.escapeHtml(u.vol_code) + "</span>"
        + "<span class='chip " + (locked ? "warn" : "ok") + "'>" + (locked ? "未齐" : "齐套") + "</span>"
        + "<span class='muted'>" + Number(u.covered_extents || 0) + "/" + Number(u.required_extents || 0) + " 区段"
        + (report ? " · 已出报 " + this.escapeHtml(report.report_code) : "") + "</span>"
        + "</button>";
    }).join("") + "</div>";
    el.querySelectorAll(".lock-row").forEach((row) => {
      row.onclick = () => { if (onPick) onPick(row.getAttribute("data-vol")); };
    });
  }
};
SM.wireChrome();
