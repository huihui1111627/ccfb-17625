/* Tunnel sync dashboard. Plain ES2020, no build step, no dependencies. */

const S = {
  status: null,
  view: "sync",
  diff: null,
  bench: null,
  slow: { robot: "", filter: "", sort: "elapsed" },
  reports: [],
  cfg: null,
  rounds: [],
  tooltip: null,
};

const $ = (sel, root = document) => root.querySelector(sel);
const $$ = (sel, root = document) => [...root.querySelectorAll(sel)];

function fmtBytes(n) {
  if (n === null || n === undefined) return "—";
  const u = ["B", "KiB", "MiB", "GiB", "TiB"];
  let i = 0, v = Number(n);
  if (v < 0) return "-" + fmtBytes(-v);
  while (v >= 1024 && i < u.length - 1) { v /= 1024; i++; }
  return (i === 0 ? v.toFixed(0) : v.toFixed(v < 10 ? 2 : 1)) + " " + u[i];
}
function fmtSpeed(n) {
  if (n === null || n === undefined) return "—";
  if (n < 1) return "0 B/s";
  return fmtBytes(Math.round(n)) + "/s";
}
function pct(x) { return (100 * x).toFixed(1) + "%"; }
function esc(s) {
  return String(s).replace(/[&<>"']/g, c => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
}
function fmtMs(ms) {
  if (ms === null || ms === undefined) return "—";
  if (ms < 1000) return ms.toFixed(1);
  return (ms / 1000).toFixed(2) + "s";
}
function shortHash(h) { return h ? h.slice(0, 12) : "—"; }

async function getJSON(url, opts) {
  const r = await fetch(url, Object.assign({ headers: { "Content-Type": "application/json" } }, opts));
  if (!r.ok) {
    let msg = r.statusText;
    try { const j = await r.json(); msg = j.error || msg; } catch (_) {}
    throw new Error(msg);
  }
  return r.json();
}

/* ---------- tabs ---------- */
function setTab(name) {
  S.view = name;
  $$(".tab").forEach(t => t.classList.toggle("active", t.dataset.tab === name));
  $$(".tabpane").forEach(p => p.classList.toggle("active", p.id === "tab-" + name));
  if (name === "diff") renderDiff();
  if (name === "bench") renderBench();
  if (name === "slow") renderSlow();
  if (name === "report") renderReport();
  if (name === "rules") loadConfig();
}
$$(".tab").forEach(t => t.addEventListener("click", () => setTab(t.dataset.tab)));

/* ---------- live status ---------- */
function robotCard(r) {
  const walk = r.walk || {};
  const down = r.online ? "" : "down";
  const state = down || "online";
  const cur = r.current ? `<span class="status busy">${esc(r.current)}</span>` : "";
  const files = (r.files || []).map(f => fileRow(f, r)).join("");
  return `
  <div class="robot-card" data-robot="${esc(r.robot)}">
    <div class="robot-head">
      <span class="robot-name">${esc(r.robot)}</span>
      <span class="robot-state ${state}">${r.online ? "在线" : "断网"}</span>
      ${cur}
      <div class="robot-metrics">
        <span>↓ <b>${fmtSpeed(r.down_bps)}</b></span>
        <span>↑ <b>${fmtSpeed(r.up_bps)}</b></span>
        <span>已传 <b>${fmtBytes(r.bytes_sent)}</b></span>
        <span>复用 <b>${pct(r.reused_ratio || 0)}</b></span>
        <span>${walk.done || 0}/${walk.total || 0}</span>
      </div>
    </div>
    ${files || `<div class="empty">尚无同步记录</div>`}
  </div>`;
}

function fileRow(f, r) {
  const segs = f.segments || [];
  const size = Math.max(1, f.after_size || f.size || 1);
  const bars = segs.map(s => {
    const w = Math.max(0, (100 * s.len) / size);
    let kind = "reuse";
    if (s.kind === "new") kind = "new";
    else if (s.kind === "skip") kind = "skip";
    else if ((s.level || 0) !== 1 && (s.level || 0) !== 0) kind = "coarse";
    return `<span class="seg ${kind}" style="width:${w}%" data-seg='${esc(JSON.stringify(s))}'></span>`;
  }).join("");
  const busy = f.status === "busy";
  const row = `
  <div class="file-row ${busy ? "busy" : ""}">
    <div class="file-line">
      <span class="path" title="${esc(f.path)}">${esc(f.path)}</span>
      <span class="status ${statusClass(f.status)}">${esc(f.status_label || f.status)}</span>
      <span class="bytes">${fmtBytes(f.new_bytes)} 新传 · ${fmtBytes(f.reused_bytes)} 复用</span>
    </div>
    <div class="bar-wrap">
      <div class="bar">${bars}</div>
    </div>
  </div>`;
  return row;
}

function statusClass(s) {
  switch (s) {
    case "up-to-date": case "synced": case "done": return "ok";
    case "busy": case "planning": case "sending": case "verifying": return "busy";
    case "failed": case "error": return "bad";
    case "pending": return "warn";
    default: return "";
  }
}

function renderStatus(st) {
  S.status = st;
  const totals = st.totals || {};
  $("#hsTransfer").textContent = fmtBytes(totals.transfer_bytes);
  $("#hsFull").textContent = fmtBytes(totals.full_bytes);
  $("#hsSave").textContent = totals.full_bytes > 0
    ? pct(1 - totals.transfer_bytes / totals.full_bytes) : "—";
  const aggDown = (st.robots || []).reduce((a, r) => a + (r.down_bps || 0), 0);
  const aggUp = (st.robots || []).reduce((a, r) => a + (r.up_bps || 0), 0);
  $("#hsBw").textContent = "↓" + fmtSpeed(aggDown) + " ↑" + fmtSpeed(aggUp);
  $("#btnStart").disabled = st.running;
  $("#btnPause").textContent = st.paused ? "继续" : "暂停";
  $("#robotGrid").innerHTML = (st.robots || []).map(robotCard).join("");
  if (S.view === "report") renderReport();
}

function tooltipFor(el, ev) {
  let tip = S.tooltip;
  if (!tip) {
    tip = S.tooltip = document.createElement("div");
    tip.className = "bar-tooltip";
    document.body.appendChild(tip);
  }
  const seg = el.dataset.seg ? JSON.parse(el.dataset.seg) : null;
  if (!seg) return;
  let html = `${seg.kind === "new" ? "新传" : "复用"} ${fmtBytes(seg.len)}`;
  html += ` @ ${fmtBytes(seg.start)}`;
  if (seg.src_off !== undefined && seg.kind !== "new") {
    html += `<br>来源 ${esc(seg.src_path || "本文件")} @ ${fmtBytes(seg.src_off)} (L${seg.level})`;
  }
  tip.innerHTML = html;
  tip.style.display = "block";
  tip.style.left = ev.pageX + 12 + "px";
  tip.style.top = ev.pageY - 34 + "px";
  tip.style.position = "fixed";
  tip.style.left = ev.clientX + 12 + "px";
  tip.style.top = ev.clientY - 34 + "px";
}
document.addEventListener("mousemove", ev => {
  const el = ev.target.closest && ev.target.closest(".seg");
  if (el) tooltipFor(el, ev); else if (S.tooltip) S.tooltip.style.display = "none";
});

/* ---------- diff ---------- */
function renderDiff() {
  const d = S.diff;
  const tbody = $("#diffTable tbody");
  if (!d) {
    $("#diffSummary").textContent = "尚未比对";
    tbody.innerHTML = `<tr><td colspan="8" class="empty">尚未运行只比对</td></tr>`;
    return;
  }
  const rows = d.rows || [];
  const changed = rows.filter(r => !r.same && r.exists).length;
  const missing = rows.filter(r => !r.exists).length;
  const sumDiff = rows.reduce((a, r) => a + (r.new_bytes || 0), 0);
  $("#diffSummary").textContent =
    `${rows.length} 个文件，${changed} 个不同，${missing} 个机器人上没有；需新传 ${fmtBytes(sumDiff)}` +
    (d.elapsed_ms ? `，比对耗时 ${fmtMs(d.elapsed_ms)}` : "");
  tbody.innerHTML = rows.map(r => {
    const st = r.exists ? (r.same ? "一致" : "不同") : "缺失";
    const cls = r.same ? "ok" : (r.exists ? "warn" : "bad");
    const ratio = r.total_size > 0 ? pct(r.new_bytes / r.total_size) : "—";
    return `<tr>
      <td>${esc(r.robot)}</td>
      <td class="mono" title="${esc(r.path)}">${esc(r.path)}</td>
      <td><span class="status ${cls}">${st}</span></td>
      <td class="mono">${fmtBytes(r.total_size)}</td>
      <td class="mono">${fmtBytes(r.new_bytes)}</td>
      <td class="mono">${fmtBytes(r.reused_bytes)}</td>
      <td class="mono">${fmtBytes(r.new_bytes)}</td>
      <td class="mono">${ratio}</td>
    </tr>`;
  }).join("") || `<tr><td colspan="8" class="empty">没有文件</td></tr>`;
}

/* ---------- bench ---------- */
function renderBench() {
  const b = S.bench;
  const tbody = $("#benchTable tbody");
  const chart = $("#benchChart");
  if (!b) {
    tbody.innerHTML = `<tr><td colspan="10" class="empty">尚未运行对比</td></tr>`;
    chart.innerHTML = "";
    return;
  }
  const cases = b.cases || [];
  const maxNew = Math.max(1, ...cases.map(c => c.new_bytes));
  const maxPlan = Math.max(1, ...cases.map(c => c.plan_ms + c.chunk_ms));
  chart.innerHTML = cases.map(c => {
    const hn = 100 * c.new_bytes / maxNew;
    const hp = 100 * (c.plan_ms + c.chunk_ms) / maxPlan;
    return `<div class="col">
      <div class="bars">
        <div class="b1" style="height:${hn}%" title="新传 ${fmtBytes(c.new_bytes)}"></div>
        <div class="b2" style="height:${hp}%" title="耗时 ${fmtMs(c.plan_ms + c.chunk_ms)}"></div>
      </div>
      <span class="lbl">${esc(c.label)}</span>
    </div>`;
  }).join("");
  tbody.innerHTML = cases.map(c => `<tr>
    <td class="mono">${esc(c.label)}</td>
    <td>${c.files}</td>
    <td class="mono">${fmtBytes(c.total_size)}</td>
    <td class="mono">${fmtBytes(c.new_bytes)}</td>
    <td class="mono">${fmtBytes(c.reused_bytes)}</td>
    <td class="mono">${pct(c.ratio)}</td>
    <td class="mono">${fmtMs(c.plan_ms)}</td>
    <td class="mono">${fmtMs(c.chunk_ms)}</td>
    <td>${c.levels}</td>
    <td class="mono">${c.ids_queried.toLocaleString()}</td>
  </tr>`).join("");
}

/* ---------- slow files ---------- */
function wildmatch(pat, path) {
  // Mirrors the server's semantics closely enough for client-side filtering:
  // * excludes '/', ** includes it, ? one char, a bare pattern also tests the
  // final path element.
  const toRe = p => {
    let s = "^";
    for (let i = 0; i < p.length; i++) {
      const c = p[i];
      if (c === "*" && p[i + 1] === "*") { i++; s += ".*"; }
      else if (c === "*") s += "[^/]*";
      else if (c === "?") s += "[^/]";
      else s += c.replace(/[.+^${}()|[\]\\]/g, "\\$&");
    }
    return new RegExp(s + "$");
  };
  try {
    if (toRe(pat).test(path)) return true;
    if (!pat.includes("/")) {
      const base = path.split("/").pop();
      return toRe(pat).test(base);
    }
  } catch (_) { return false; }
  return false;
}

function slowRows() {
  const rows = [];
  for (const r of (S.status && S.status.robots) || []) {
    for (const f of r.files || []) {
      if (!f.timing) continue;
      rows.push({ robot: r.robot, f });
    }
  }
  let out = rows;
  if (S.slow.robot) out = out.filter(x => x.robot === S.slow.robot);
  if (S.slow.filter) out = out.filter(x => wildmatch(S.slow.filter, x.f.path));
  const key = S.slow.sort;
  out.sort((a, b) => {
    if (key === "bytes") return (b.f.bytes_sent || 0) - (a.f.bytes_sent || 0);
    if (key === "size") return (b.f.after_size || 0) - (a.f.after_size || 0);
    return (b.f.timing.total_ms || 0) - (a.f.timing.total_ms || 0);
  });
  return out;
}

function renderSlow() {
  const rows = slowRows();
  const tbody = $("#slowTable tbody");
  const sel = $("#slowRobot");
  if (sel.options.length <= 1 && S.status) {
    for (const r of S.status.robots || []) {
      const o = document.createElement("option");
      o.value = o.textContent = r.robot;
      sel.appendChild(o);
    }
  }
  $("#slowHint").textContent = `${rows.length} 条记录`;
  tbody.innerHTML = rows.map(({ robot, f }) => {
    const t = f.timing || {};
    const slow = t.total_ms > (f.after_size || 0) / 1024 / 8;
    return `<tr class="${slow ? "slow" : ""}">
      <td>${esc(robot)}</td>
      <td class="mono" title="${esc(f.path)}">${esc(f.path)}</td>
      <td class="mono">${fmtMs(t.total_ms)}</td>
      <td class="mono">${fmtMs(t.plan_ms)}</td>
      <td class="mono">${fmtMs(t.transfer_ms)}</td>
      <td class="mono">${fmtMs(t.verify_ms)}</td>
      <td class="mono">${fmtBytes(f.bytes_sent)}</td>
      <td class="mono">${fmtBytes(f.new_bytes)}</td>
      <td class="mono">${fmtBytes(f.reused_bytes)}</td>
      <td class="mono">${fmtBytes(f.after_size)}</td>
    </tr>`;
  }).join("") || `<tr><td colspan="10" class="empty">没有匹配的记录</td></tr>`;
}
$("#slowRobot").addEventListener("change", e => { S.slow.robot = e.target.value; renderSlow(); });
$("#slowFilter").addEventListener("input", e => { S.slow.filter = e.target.value; renderSlow(); });
$("#slowSort").addEventListener("change", e => { S.slow.sort = e.target.value; renderSlow(); });

/* ---------- report ---------- */
function renderReport() {
  const rows = [];
  for (const r of (S.status && S.status.robots) || []) {
    for (const f of r.files || []) if (f.finished) rows.push({ robot: r.robot, f });
  }
  const sum = $("#reportSummary");
  const tbody = $("#reportTable tbody");
  if (!rows.length) {
    sum.innerHTML = `<div class="empty">本次运行还没有完成的文件</div>`;
    tbody.innerHTML = "";
    return;
  }
  let sent = 0, full = 0, reused = 0;
  for (const { f } of rows) {
    sent += f.bytes_sent || 0;
    reused += f.reused_bytes || 0;
    if (f.action !== "up-to-date") full += f.after_size || 0;
  }
  sum.innerHTML = `
    <div><div class="k">文件</div><div class="v">${rows.length}</div></div>
    <div><div class="k">实际传输</div><div class="v">${fmtBytes(sent)}</div></div>
    <div><div class="k">整份重传</div><div class="v">${fmtBytes(full)}</div></div>
    <div><div class="k">节省</div><div class="v">${full ? pct(1 - sent / full) : "—"}</div></div>
    <div><div class="k">本地复用</div><div class="v">${fmtBytes(reused)}</div></div>`;
  tbody.innerHTML = rows.map(({ robot, f }) => `<tr>
    <td>${esc(robot)}</td>
    <td class="mono" title="${esc(f.path)}">${esc(f.path)}</td>
    <td>${esc(f.action_label || f.action)}</td>
    <td class="mono">${fmtBytes(f.before_size)}</td>
    <td class="mono">${fmtBytes(f.after_size)}</td>
    <td class="mono" title="${esc(f.before_hash || "")}">${shortHash(f.before_hash)}</td>
    <td class="mono" title="${esc(f.after_hash || "")}">${shortHash(f.after_hash)}</td>
    <td class="mono">${fmtBytes(f.bytes_sent)}</td>
    <td class="mono">${fmtBytes(f.reused_bytes)}</td>
    <td><span class="status ${statusClass(f.status)}">${esc(f.status)}</span></td>
  </tr>`).join("");
}

/* ---------- config ---------- */
async function loadConfig() {
  try {
    const cfg = await getJSON("/api/config");
    S.cfg = cfg;
    $("#cfgExcludes").value = (cfg.excludes || []).join("\n");
    $("#cfgDeletable").value = (cfg.deletable_globs || []).join("\n");
    $("#cfgAuto").checked = !!cfg.chunk.auto;
    $("#cfgSpec").value = cfg.chunk.spec || "cdc:16384";
    $("#cfgUp").value = cfg.bandwidth.up_bps;
    $("#cfgDown").value = cfg.bandwidth.down_bps;
    $("#cfgRTT").value = cfg.bandwidth.rtt_ms;
    $("#cfgOutageEvery").value = cfg.faults.outage_every_sec || 0;
    $("#cfgOutageMin").value = cfg.faults.outage_min_ms || 0;
    $("#cfgOutageMax").value = cfg.faults.outage_max_ms || 0;
    $("#cfgLoss").value = cfg.faults.packet_loss_every || 0;
    $("#cfgSrcEdit").value = cfg.faults.source_edit_every_sec || 0;
    $("#cfgFaults").checked = !!cfg.faults.enabled;
    const pol = cfg.delete_policy || "keep";
    for (const r of $$("input[name=delpol]")) r.checked = r.value === pol;
    $("#cfgStatus").textContent = "已加载";
  } catch (e) {
    $("#cfgStatus").textContent = "加载失败: " + e.message;
  }
}

$("#btnSaveCfg").addEventListener("click", async () => {
  const excludes = $("#cfgExcludes").value.split("\n").map(s => s.trim()).filter(Boolean);
  const deletable = $("#cfgDeletable").value.split("\n").map(s => s.trim()).filter(Boolean);
  let policy = "keep";
  for (const r of $$("input[name=delpol]")) if (r.checked) policy = r.value;
  const body = {
    excludes, deletable_globs: deletable, delete_policy: policy,
    chunk: { auto: $("#cfgAuto").checked, spec: $("#cfgSpec").value },
    bandwidth: {
      up_bps: Number($("#cfgUp").value), down_bps: Number($("#cfgDown").value),
      rtt_ms: Number($("#cfgRTT").value), chunk: S.cfg ? S.cfg.bandwidth.chunk : 65536,
    },
    faults: {
      enabled: $("#cfgFaults").checked,
      outage_every_sec: Number($("#cfgOutageEvery").value),
      outage_min_ms: Number($("#cfgOutageMin").value),
      outage_max_ms: Number($("#cfgOutageMax").value),
      packet_loss_every: Number($("#cfgLoss").value),
      source_edit_every_sec: Number($("#cfgSrcEdit").value),
      seed: S.cfg ? S.cfg.faults.seed : 0,
    },
  };
  try {
    await getJSON("/api/config", { method: "POST", body: JSON.stringify(body) });
    $("#cfgStatus").textContent = "已保存，下次同步生效";
  } catch (e) {
    $("#cfgStatus").textContent = "保存失败: " + e.message;
  }
});

/* ---------- actions ---------- */
$("#btnStart").addEventListener("click", async () => {
  await getJSON("/api/start", { method: "POST" }).catch(e => alert(e.message));
});
$("#btnPause").addEventListener("click", async () => {
  const paused = S.status && S.status.paused;
  await getJSON(paused ? "/api/resume" : "/api/pause", { method: "POST" }).catch(e => alert(e.message));
});
$("#btnFault").addEventListener("click", async () => {
  await getJSON("/api/fault/outage", { method: "POST", body: JSON.stringify({ seconds: 5 }) }).catch(e => alert(e.message));
});
$("#btnDiff").addEventListener("click", () => setTab("diff"));
$("#btnDiffRun").addEventListener("click", async () => {
  $("#diffSummary").textContent = "比对中…";
  try {
    S.diff = await getJSON("/api/diff", { method: "POST" });
    renderDiff();
  } catch (e) {
    $("#diffSummary").textContent = "比对失败: " + e.message;
  }
});
$("#btnBench").addEventListener("click", async () => {
  $("#benchStatus").textContent = "运行中…（每档切块都要重新计算，几百 MB 语料需要几十秒）";
  $("#btnBench").disabled = true;
  try {
    S.bench = await getJSON("/api/bench", { method: "POST" });
    renderBench();
    const allZero = (S.bench.cases || []).every(c => c.new_bytes === 0);
    $("#benchStatus").textContent = allZero
      ? "完成：机器人当前已是最新，所有配置都不需要传字节。先点「制造变化」再跑一次，才能看出不同块大小的差别。"
      : "完成";
  } catch (e) {
    $("#benchStatus").textContent = "失败: " + e.message;
  } finally {
    $("#btnBench").disabled = false;
  }
});

async function loadRounds() {
  try {
    const r = await getJSON("/api/demo/rounds");
    S.rounds = r.rounds || [];
    const sel = $("#demoRound");
    sel.innerHTML = S.rounds.map(x => `<option value="${x.index}">第 ${x.index} 轮 · ${esc(x.summary || "")}</option>`).join("");
    if (r.corpus) {
      sel.title = `语料 ${fmtBytes(r.corpus.total_bytes)}，种子 ${r.corpus.seed}`;
    }
  } catch (_) {}
}
$("#btnMutate").addEventListener("click", async () => {
  const idx = Number($("#demoRound").value || 0);
  $("#btnMutate").disabled = true;
  try {
    const res = await getJSON("/api/demo/mutate", { method: "POST", body: JSON.stringify({ round: idx + 1 }) });
    $("#btnMutate").textContent = "已制造变化";
    await loadRounds();
    setTimeout(() => ($("#btnMutate").textContent = "制造变化"), 1200);
    if (res.ops) console.log("本轮变化:", res.ops.join("; "));
  } catch (e) {
    alert(e.message);
  } finally {
    $("#btnMutate").disabled = false;
  }
});

/* ---------- polling ---------- */
async function poll() {
  try {
    const st = await getJSON("/api/status");
    renderStatus(st);
    if (S.view === "slow") renderSlow();
  } catch (e) {
    console.error(e);
  }
}
setInterval(poll, 500);
poll();
loadRounds();
