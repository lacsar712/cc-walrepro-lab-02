window.WR = {
  tokenKey: "walrepro_token",
  getToken() { try { return sessionStorage.getItem(this.tokenKey) || ""; } catch (err) { return ""; } },
  setToken(token) {
    try {
      if (token) sessionStorage.setItem(this.tokenKey, token);
      else sessionStorage.removeItem(this.tokenKey);
    } catch (err) { /* 会话存储不可用时仍依赖登录接口返回 */ }
  },
  headers(extra) {
    const h = Object.assign({}, extra || {});
    const token = this.getToken();
    if (token) h["X-Walrepro-Token"] = token;
    return h;
  },
  wireChrome() {
    const btn = document.getElementById("btn-logout");
    if (btn && !btn.dataset.bound) {
      btn.dataset.bound = "1";
      btn.onclick = async () => {
        try { await this.post("/api/logout", {}); } catch (err) { /* 退出失败也回登录页 */ }
        this.setToken("");
        location.href = "/login";
      };
    }
    document.querySelectorAll("aside.wr-drawer a").forEach((a) => {
      const href = a.getAttribute("href") || "";
      if (href && location.pathname.endsWith(href)) a.classList.add("active");
    });
  },
  chipForStatus(st) {
    const s = String(st || "");
    const bad = ["撕裂", "截断", "校验坏", "缺口", "未过", "阻塞", "失败", "越界", "影子重放", "内存红线"];
    const good = ["通过", "已升正", "完好", "已重放", "已钉", "已装载", "在册"];
    if (bad.some((x) => s.indexOf(x) >= 0)) return '<span class="chip warn">' + s + "</span>";
    if (good.some((x) => s.indexOf(x) >= 0)) return '<span class="chip ok">' + s + "</span>";
    return '<span class="chip">' + s + "</span>";
  },
  async boot(title) {
    this.wireChrome();
    let me = null;
    try { me = await this.get("/api/me"); } catch (err) { me = null; }
    if (!me || !me.user) { location.href = "/login"; return; }
    const banner = document.getElementById("session-banner");
    if (banner) banner.textContent = me.user.username + " · " + me.user.role + (title ? " · " + title : "");
    if (me.user.role !== "dispatcher") {
      document.querySelectorAll("[data-write-only]").forEach((el) => {
        el.style.opacity = 0.55;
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
        box.innerHTML = '<span class="chip ok">当前没有阻断提示</span>';
        return;
      }
      box.innerHTML = "<p class=\"muted\">共 " + data.count + " 条</p><ul>" +
        data.items.slice(0, 12).map((item) => "<li>" + this.chipForStatus(item.kind) + " " + item.ref + " · " + item.text + "</li>").join("") +
        "</ul>";
    }).catch((err) => { box.textContent = err.message || String(err); });
  },
  renderReadiness(el, readiness) {
    if (!el || !readiness) return;
    el.innerHTML = "<p>" + (readiness.summary_zh || "") + "</p>" + (readiness.checks || []).map((c) =>
      '<div class="chip ' + (c.ok ? "ok" : "warn") + '">' + c.title + "：" + (c.ok ? "可继续" : "阻断") + '</div> <span class="muted">' + c.detail + "</span><br/>"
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
    if (!r.ok) throw new Error(data.error || data.reason || ("HTTP " + r.status));
    return data;
  },
  async api(method, url, body) {
    if (method === "GET") return this.get(url);
    const data = await this.post(url, body);
    if (data.token) this.setToken(data.token);
    return data;
  },
  renderTable(el, rows, prefer) {
    if (!el) return;
    if (!rows || !rows.length) { el.innerHTML = "<p class=\"muted\">暂无数据</p>"; return; }
    const keys = prefer && prefer.length ? [...new Set(prefer.concat(Object.keys(rows[0])))] : Object.keys(rows[0]);
    el.innerHTML = "<table><thead><tr>" + keys.map((k) => "<th>" + k + "</th>").join("") + "</tr></thead><tbody>" +
      rows.map((row) => "<tr>" + keys.map((k) => {
        if (k === "status") return "<td>" + WR.chipForStatus(row[k]) + "</td>";
        const val = row[k];
        return "<td>" + (val === undefined || val === null ? "" : val) + "</td>";
      }).join("") + "</tr>").join("") + "</tbody></table>";
  },
  flash(msg, err) {
    const bar = document.getElementById("flash-bar");
    const text = String(msg && msg.message ? msg.message : msg);
    if (!bar) { alert(text); return; }
    bar.classList.remove("hidden");
    bar.classList.toggle("err", !!err);
    bar.textContent = text;
  },
  // 越界守护面板：三页共用同一份对账，越界灯与可开跑灯永不并亮
  renderGuardPanel(el, guard, focus) {
    if (!el || !guard) return;
    const lampChip = (row) => {
      if (row.lamp === "越界") return '<span class="chip warn guard-lamp-oob">越界锁</span>';
      if (row.lamp === "可开跑") return '<span class="chip ok guard-lamp-run">可开跑</span>';
      return '<span class="chip guard-lamp-pending">待核</span>';
    };
    const blocks = [];
    blocks.push('<div class="guard-head"><strong>越界锁对账</strong>'
      + '<span class="muted"> 越界 ' + guard.counts.out_of_bounds + ' / 可开跑 ' + guard.counts.runnable
      + ' / 灯冲突 ' + guard.counts.lamp_conflicts + '</span></div>');

    if (focus === "checkpoints" || !focus) {
      blocks.push('<div class="guard-sub">检查点钉详情</div>');
      blocks.push('<table class="guard-table"><thead><tr><th>检查点</th><th>段</th><th>重做起点</th><th>段内最大</th><th>灯</th><th>拒因</th></tr></thead><tbody>'
        + guard.checkpoints.map((c) => "<tr><td>" + c.ckpt_no + "</td><td>" + c.seg_no + "</td><td>"
          + c.redo_lsn + "</td><td>" + (c.max_lsn === null ? "—" : c.max_lsn) + "</td><td>" + lampChip(c)
          + "</td><td class=\"muted\">" + (c.reason || "—") + "</td></tr>").join("")
        + "</tbody></table>");
    }

    if (focus === "replays" || !focus) {
      blocks.push('<div class="guard-sub">崩溃重放队列</div>');
      blocks.push('<table class="guard-table"><thead><tr><th>重放</th><th>检查点</th><th>安装</th><th>状态</th><th>灯</th><th>越界拒因</th></tr></thead><tbody>'
        + guard.replays.map((r) => {
          const lamp = r.out_of_bounds ? '<span class="chip warn">越界拒开跑</span>'
            : (r.runnable ? '<span class="chip ok">可开跑</span>' : '<span class="chip">待核</span>');
          return "<tr" + (r.shadow_install ? ' class="shadow-row"' : "") + "><td>" + r.replay_no + "</td><td>"
            + r.ckpt_no + "</td><td>" + r.applied + "</td><td>" + r.status + "</td><td>" + lamp
            + "</td><td class=\"muted\">" + (r.reject_reason || "—") + "</td></tr>";
        }).join("")
        + "</tbody></table>");
    }

    if (focus === "segments" || !focus) {
      blocks.push('<div class="guard-sub">WAL段装载策略 · 下一次重放槽</div>');
      blocks.push('<table class="guard-table"><thead><tr><th>段</th><th>段状态</th><th>占槽重放</th><th>重放槽</th><th>策略拒因</th></tr></thead><tbody>'
        + guard.segments.map((s) => {
          const slot = s.slot === "越界锁" ? '<span class="chip warn">越界锁·槽冻结</span>'
            : (s.slot === "已占槽" ? '<span class="chip">已占槽</span>' : '<span class="chip ok">待开跑</span>');
          return "<tr><td>" + s.seg_no + "</td><td>" + s.status + "</td><td>" + s.replay_count
            + "</td><td>" + slot + "</td><td class=\"muted\">" + s.reason + "</td></tr>";
        }).join("")
        + "</tbody></table>");
    }

    const mem = guard.memory || {};
    const memCls = mem.over_redline ? "chip warn" : "chip ok";
    blocks.push('<div class="guard-sub">值班内存水位</div><div class="guard-mem">'
      + '<span class="' + memCls + '">峰值 ' + (mem.peak_bytes || 0) + " / 红线 " + (mem.redline_bytes || 0) + "</span>"
      + ' <span class="muted">在册活段 ' + (mem.live_segment_count || 0) + " 段，当前 " + (mem.live_bytes || 0) + " 字节</span></div>");
    if (guard.shadow_installs) {
      blocks.push('<div class="chip warn guard-shadow">影子重放 ' + guard.shadow_installs + " 条：越界安装不得当成已安装</div>");
    }
    el.innerHTML = blocks.join("");
  }
};
WR.wireChrome();
