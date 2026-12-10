/* 预写重放台 · 崩溃重放 */
(function () {
  const api = "/api/replays";
  const title = "崩溃重放";
  let guardCache = null;
  function syncFreezeNote() {
    const input = document.getElementById("guard-ckpt");
    const btn = document.getElementById("guard-start-btn");
    const note = document.getElementById("guard-freeze-note");
    if (!input || !btn || !note || !guardCache) return;
    const key = input.value.trim();
    if (!key) {
      btn.disabled = false;
      note.textContent = "输入检查点号后按越界锁对账判定能否开跑。";
      return;
    }
    const row = (guardCache.checkpoints || []).find((c) => c.ckpt_no === key);
    if (!row) {
      btn.disabled = true;
      note.textContent = "检查点 " + key + " 不在册，写口拒收。";
      return;
    }
    if (row.out_of_bounds) {
      // 开跑钮冻住：越界灯与可重放灯禁并写
      btn.disabled = true;
      note.textContent = "开跑钮已冻住 · 越界拒因：" + row.reason;
      return;
    }
    btn.disabled = false;
    note.textContent = "只挂可开跑灯：重做起点 " + row.redo_lsn + " 在段内最大日志号 " + row.max_lsn + " 之内。";
  }
  async function refresh() {
    const rows = await WR.get(api);
    WR.renderTable(document.getElementById("data-table"), rows.items || [], ['id', 'status', 'replay_no', 'brief']);
    const sum = await WR.get(api + "/summary");
    document.getElementById("summary-box").textContent = JSON.stringify(sum, null, 2);
    guardCache = await WR.get("/api/redo-guard/view");
    WR.renderGuardPanel(document.getElementById("guard-box"), guardCache, "replays");
    syncFreezeNote();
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

        const out = await WR.post("/api/wal/replay", body);
        document.getElementById("probe-out").textContent = JSON.stringify(out, null, 2);
      } catch (ex) { WR.flash(ex, true); }
    };

    const ckptInput = document.getElementById("guard-ckpt");
    if (ckptInput) ckptInput.addEventListener("input", syncFreezeNote);

    const gf = document.getElementById("guard-form");
    if (gf) gf.onsubmit = async (e) => {
      e.preventDefault();
      const outBox = document.getElementById("guard-out");
      try {
        const fd = new FormData(e.target);
        const body = {};
        fd.forEach((v, k) => { body[k] = v; });
        const out = await WR.post("/api/redo-guard/start", body);
        outBox.textContent = JSON.stringify(out.item, null, 2);
        WR.flash("守护开跑已落账：" + out.item.replay_no, false);
        await refresh();
      } catch (ex) {
        outBox.textContent = "拒因：" + (ex.message || String(ex));
        WR.flash(ex, true);
        await refresh();
      }
    };

    const bf = document.getElementById("batch-form");
    if (bf) bf.onsubmit = async (e) => {
      e.preventDefault();
      const outBox = document.getElementById("batch-out");
      try {
        const text = document.getElementById("batch-pairs").value || "";
        const pairs = text.split("\n").map((line) => line.trim()).filter(Boolean).map((line) => {
          const parts = line.split(",").map((x) => x.trim());
          return { replay_no: parts[0] || "", ckpt_no: parts[1] || "" };
        });
        const out = await WR.post("/api/redo-guard/start-batch", { pairs });
        outBox.textContent = JSON.stringify(out.item, null, 2);
        WR.flash("整批 " + out.item.count + " 条开跑完成", false);
        await refresh();
      } catch (ex) {
        outBox.textContent = "整批退回拒因：" + (ex.message || String(ex));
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
