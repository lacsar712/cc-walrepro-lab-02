/* 预写重放台 · 检查点钉 */
(function () {
  const api = "/api/checkpoints";
  const title = "检查点钉";
  async function refresh() {
    const rows = await WR.get(api);
    WR.renderTable(document.getElementById("data-table"), rows.items || [], ['id', 'status', 'ckpt_no', 'brief']);
    const sum = await WR.get(api + "/summary");
    document.getElementById("summary-box").textContent = JSON.stringify(sum, null, 2);
    const guard = await WR.get("/api/redo-guard/view");
    WR.renderGuardPanel(document.getElementById("guard-box"), guard, "checkpoints");
  }
  function bind() {
    WR.wireChrome();
    document.getElementById("btn-refresh").onclick = () => refresh().catch((e) => WR.flash(e, true));
    document.getElementById("action-form").onsubmit = async (e) => {
      e.preventDefault();
      try {
        const fd = new FormData(e.target);
        const body = {};
        fd.forEach((v, k) => { body[k] = v; });
        await WR.post(api, body);
        WR.flash(title + "已写入", false);
        e.target.reset();
        await refresh();
      } catch (ex) { WR.flash(ex, true); }
    };
    document.getElementById("btn-cross").onclick = async () => {
      try {
        const ref = document.getElementById("cross-ref").value.trim();
        const out = await WR.get("/api/gate/snapshot?ref=" + encodeURIComponent(ref));
        document.getElementById("cross-out").textContent = JSON.stringify(out, null, 2);
        WR.renderReadiness(document.getElementById("readiness-box"), out.readiness);
      } catch (ex) { WR.flash(ex, true); }
    };

    const bp = document.getElementById("btn-probe");
    if (bp) bp.onclick = async () => {
      try {
        const body = { hex: document.getElementById("probe-hex").value.trim() };

        const out = await WR.post("/api/wal/checkpoint", body);
        document.getElementById("probe-out").textContent = JSON.stringify(out, null, 2);
      } catch (ex) { WR.flash(ex, true); }
    };

    const gf = document.getElementById("guard-form");
    if (gf) gf.onsubmit = async (e) => {
      e.preventDefault();
      const outBox = document.getElementById("guard-out");
      try {
        const fd = new FormData(e.target);
        const body = {};
        fd.forEach((v, k) => { body[k] = v; });
        const out = await WR.post("/api/redo-guard/recover", body);
        outBox.textContent = JSON.stringify(out.item, null, 2);
        WR.flash("重做起点已拉回，越界锁解除", false);
        await refresh();
      } catch (ex) {
        outBox.textContent = "拒因：" + (ex.message || String(ex));
        WR.flash(ex, true);
        await refresh();
      }
    };

  }
  function start() {
    bind();
    setTimeout(async () => {
      try { await WR.boot(title); await refresh(); }
      catch (e) { WR.flash(e, true); }
    }, 50);
  }
  if (document.readyState === "loading") document.addEventListener("DOMContentLoaded", start);
  else start();
})();
