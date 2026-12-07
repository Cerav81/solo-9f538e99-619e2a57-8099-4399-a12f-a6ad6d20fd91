/* Redis 7 AOF 备份恢复台前端（原生 JS，无外部依赖） */
"use strict";

const $ = (sel, root = document) => root.querySelector(sel);
const $$ = (sel, root = document) => Array.from(root.querySelectorAll(sel));

const PHASE_TEXT = {
  queued: "排队中", sample: "取样截点", capture: "捕获 AOF", retry: "碰撞重试",
  stage: "独立加载", align: "截点对齐", rewrite: "隔离重写", artifact: "归档成品",
  verify: "独立校验", promote: "原子提升", done: "完成", failed: "失败",
};

let sealPollTimer = null;
let recoveryPollTimer = null;
let rewriteStartedAt = null;

/* ---------------- 工具 ---------------- */

function esc(value) {
  return String(value ?? "").replace(/[&<>"']/g, (ch) => ({
    "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;",
  }[ch]));
}

function fmtTime(iso) {
  if (!iso) return "—";
  const d = new Date(iso);
  if (isNaN(d.getTime())) return esc(iso);
  const pad = (n) => String(n).padStart(2, "0");
  return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())} ` +
    `${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}`;
}

function fmtMs(ms) {
  return `${Number(ms).toFixed(1)} ms`;
}

function waitClass(ms) {
  if (ms < 200) return "wait-good";
  if (ms < 800) return "wait-mid";
  return "wait-bad";
}

/* ---------------- 数据卷账套 ---------------- */

const LEGACY_VOLUME_ID = "legacy";

function volumeShort(vid) {
  if (!vid) return "—";
  if (vid === LEGACY_VOLUME_ID) return "原卷";
  // vol-20261207-033206-41481e -> 新卷 41481e
  const parts = String(vid).split("-");
  return parts.length >= 3 ? `新卷 ${parts[parts.length - 1]}` : String(vid).slice(-10);
}

function volumeTagHtml(vid) {
  const id = vid || LEGACY_VOLUME_ID;
  const cls = id === LEGACY_VOLUME_ID ? "vol-tag vol-legacy" : "vol-tag vol-new";
  return `<span class="${cls}" title="账套 volume_id=${esc(id)}">${esc(volumeShort(id))}</span>`;
}

let volumeState = null;
let volumeWritable = false;
let sealBusy = false;  // 有封存任务在跑（含轮询跟踪）时封存按钮保持禁用

function syncGateButtons() {
  // 未接管空卷时锁定写入/封存/演练入口；忙态按钮由 setBusy / sealBusy 管理
  const appendBtn = $("#appendBtn");
  const sealBtn = $("#sealBtn");
  const drillBtn = $("#drillBtn");
  if (appendBtn && !appendBtn.dataset.busy) appendBtn.disabled = !volumeWritable;
  if (sealBtn) sealBtn.disabled = !volumeWritable || sealBusy;
  if (drillBtn && !drillBtn.dataset.busy) drillBtn.disabled = !volumeWritable;
}

function renderVolume(v) {
  volumeState = v || null;
  const banner = $("#volumeBanner");
  const title = $("#volumeTitle");
  const detail = $("#volumeDetail");
  const tag = $("#volumeStateTag");
  const btn = $("#takeoverBtn");
  const confirmLabel = $("#takeoverConfirmLabel");
  if (!v) {
    banner.className = "volume-banner volume-loading";
    title.textContent = "数据卷账套状态未知";
    detail.textContent = "未能获取卷状态，请确认后端在线。";
    tag.className = "tag tag-idle";
    tag.textContent = "未知";
    btn.hidden = true;
    confirmLabel.classList.add("hidden");
    volumeWritable = false;
    syncGateButtons();
    return;
  }

  const state = v.state || "unknown";
  const vid = v.live_volume_id || v.active_volume_id || "";
  const marker = v.marker || {};
  const oldVid = v.active_volume_id || "";

  if (state === "active") {
    volumeWritable = true;
    banner.className = "volume-banner volume-ok";
    tag.className = "tag tag-ok";
    tag.textContent = vid === LEGACY_VOLUME_ID ? "原卷账套正常" : "接管新卷正常";
    title.textContent = vid === LEGACY_VOLUME_ID
      ? "当前数据卷：原始账套（升级前旧备份所属卷）"
      : `当前数据卷：接管账套 ${volumeShort(vid)}`;
    const bootNote = v.bootstrapped
      ? "已自动把在线原卷登记为原始账套，并写入卷标记；升级前无卷标记的旧备份仍按该卷回执校验。"
      : v.marker_restored
        ? "卷标记文件曾缺失，已按 Redis 卷身份键自动修复。"
        : "卷标记与 Redis 身份一致；普通重启继续本账，序号连续。";
    detail.innerHTML =
      `<div class="vol-detail-line"><span class="k">卷 ID</span><span class="mono">${esc(vid)}</span>` +
      (marker.created_at ? `<span class="muted">标记时间 ${fmtTime(marker.created_at)}</span>` : "") +
      (v.live_sample_seq != null ? `<span class="chip">Redis 当前序号 ${v.live_sample_seq}</span>` : "") +
      `<span class="chip">台账账套 ${(v.volumes || []).length} 个</span></div>` +
      `<div class="muted" style="margin-top:4px">${esc(bootNote)}</div>`;
    btn.hidden = true;
    confirmLabel.classList.add("hidden");
  } else if (state === "awaiting_takeover" || state === "unclaimed_nonempty") {
    volumeWritable = false;
    const nonEmpty = state === "unclaimed_nonempty";
    banner.className = `volume-banner volume-warn${nonEmpty ? " volume-danger" : ""}`;
    tag.className = "tag tag-danger";
    tag.textContent = nonEmpty ? "未标记且含数据" : "空卷待接管";
    title.textContent = nonEmpty
      ? "线上卷没有接管标记且检测到数据：请确认卷身份后接管"
      : "检测到线上 Redis 已换为空卷：接管前禁止追加与封存";
    detail.innerHTML =
      `<div class="vol-detail-line"><span class="k">控制台原账套</span><span class="mono">${esc(oldVid || "（无）")}</span>` +
      `<span class="chip">当前卷标记：无</span>` +
      `<span class="chip">Redis 序号：${v.live_sample_seq ?? "—"}</span></div>` +
      `<div class="muted" style="margin-top:4px">` +
      (nonEmpty
        ? "该卷目录存在 AOF/数据。若确为丢盘后换上的替换卷，请勾选下方确认后接管；否则请勿接管，以免串号。"
        : "旧卷的回执台账与恢复点原样保留；接管后新开一套账，序号从 1 重新发号，新旧卷同序号回执各自留存。") +
      `</div>`;
    btn.hidden = false;
    btn.textContent = nonEmpty ? "确认接管该卷 · 从 1 重新发号" : "接管空卷 · 从 1 重新发号";
    confirmLabel.classList.toggle("hidden", !nonEmpty);
  } else {
    volumeWritable = false;
    banner.className = "volume-banner volume-loading";
    tag.className = "tag tag-warn";
    tag.textContent = "卷状态未知";
    title.textContent = "无法确认当前数据卷身份";
    detail.textContent = v.error || "Redis 或卷目录暂不可读；追加与封存已保守锁定。";
    btn.hidden = true;
    confirmLabel.classList.add("hidden");
  }
  syncGateButtons();
}

async function submitTakeover() {
  const v = volumeState || {};
  const nonEmpty = v.state === "unclaimed_nonempty";
  const oldVid = v.active_volume_id || "（无）";
  const confirmed = window.confirm(
    `确认接管当前${nonEmpty ? "（疑似含数据的）" : "空"}卷？\n\n` +
    `• 新账套将从序号 1 重新发号；\n` +
    `• 原账套 ${oldVid} 的回执与全部恢复点原样保留，新旧卷同一序号的记录各自保留回执；\n` +
    `• 同一空卷被并发提交、或接管途中 Web 重启后再试，都只会建立一套新账。\n` +
    (nonEmpty ? `\n该卷检测到 AOF/数据，请确认它就是丢盘后换上的替换空卷。\n` : "")
  );
  if (!confirmed) return;
  const body = nonEmpty && $("#takeoverConfirmNonempty").checked
    ? { confirm_nonempty: true }
    : {};
  const btn = $("#takeoverBtn");
  setBusy(btn, true, "接管中…");
  try {
    const data = await api("/api/volumes/takeover", { method: "POST", body });
    const t = data.takeover || {};
    toast(
      t.already
        ? `该空卷已由账套 ${t.volume_id} 接管，并发/重试已收敛为同一套账`
        : `空卷接管完成：新账套 ${t.volume_id}，序号从 1 重新发号`,
      "ok", 6500
    );
    const cb = $("#takeoverConfirmNonempty");
    if (cb) cb.checked = false;
    await Promise.all([refreshStatus(), refreshReceipts(), refreshBackups()]);
  } catch (err) {
    if (err.data && err.data.code === "TAKEOVER_INTERRUPTED") {
      toast("接管中途中断：持久化意向已保留，请再次点击“接管空卷”重试，将复用同一账套", "warn", 9000);
    } else if (err.data && err.data.code === "VOLUME_NONEMPTY_CONFIRM_REQUIRED") {
      toast("该卷非空：请勾选“确认该卷为替换卷”后再次接管", "error", 7000);
      $("#takeoverConfirmLabel").classList.remove("hidden");
    } else {
      toast(`接管失败：${err.message}`, "error", 7000);
    }
    await refreshStatus();
  } finally {
    setBusy(btn, false);
  }
}

$("#takeoverBtn").addEventListener("click", submitTakeover);

function gateErrorMessage(err) {
  return err && err.data && typeof err.data.code === "string" && err.data.code.startsWith("VOLUME");
}

function toast(message, level = "info", timeout = 4200) {
  const host = $("#toastHost");
  const el = document.createElement("div");
  el.className = `toast ${level}`;
  el.textContent = message;
  host.appendChild(el);
  setTimeout(() => {
    el.style.opacity = "0";
    el.style.transition = "opacity .3s";
    setTimeout(() => el.remove(), 320);
  }, timeout);
}

async function api(path, options = {}) {
  const opts = { headers: {}, ...options };
  if (opts.body && typeof opts.body !== "string") {
    opts.headers["Content-Type"] = "application/json";
    opts.body = JSON.stringify(opts.body);
  }
  let res;
  try {
    res = await fetch(path, opts);
  } catch (err) {
    throw new Error(`网络请求失败 ${path}: ${err.message}`);
  }
  let data = null;
  const text = await res.text();
  if (text) {
    try { data = JSON.parse(text); } catch { data = { raw: text }; }
  }
  if (!res.ok) {
    const msg = (data && (data.error || data.message)) || `HTTP ${res.status}`;
    const err = new Error(msg);
    err.status = res.status;
    err.data = data;
    throw err;
  }
  return data;
}

function setBusy(btn, busy, busyText) {
  if (!btn) return;
  if (busy) {
    // 轮询会重复进入忙态，只在首次记录原始文案，避免被忙态文案覆盖
    if (!btn.dataset.origin) btn.dataset.origin = btn.textContent;
    btn.dataset.busy = "1";
    btn.disabled = true;
    if (busyText) btn.textContent = busyText;
  } else {
    delete btn.dataset.busy;
    btn.disabled = false;
    if (btn.dataset.origin) {
      btn.textContent = btn.dataset.origin;
      delete btn.dataset.origin;
    }
  }
}

/* ---------------- 健康 / 总览状态 ---------------- */

async function refreshHealth() {
  try {
    const h = await api("/api/health");
    $("#healthDot").className = "dot dot-ok";
    $("#healthText").textContent = `后端在线 · v${h.version}`;
    $("#versionBadge").textContent = `Flask ${h.version} · Redis 7`;
    return true;
  } catch {
    $("#healthDot").className = "dot dot-bad";
    $("#healthText").textContent = "后端不可达";
    return false;
  }
}

function renderRedisStatus(s) {
  const dot = $("#redisDot");
  const box = $("#redisStatus");
  if (!s || !s.reachable) {
    dot.className = "dot dot-bad";
    box.innerHTML = `<div class="stat-line"><span class="k">连接</span><span class="tag tag-danger">不可达</span></div>
      <div class="muted" style="margin-top:6px">请确认 docker compose 中 redis 服务已 healthy。</div>`;
    return;
  }
  const rewriting = s.aof_rewrite_in_progress || s.aof_rewrite_scheduled;
  dot.className = `dot ${rewriting ? "dot-warn dot-pulse" : "dot-ok"}`;

  const rewriteLine = rewriting
    ? `<span class="tag tag-warn">重写中 ${s.aof_current_rewrite_time_sec != null ? s.aof_current_rewrite_time_sec + "s" : ""}</span>`
    : `<span class="tag tag-ok">空闲</span>`;
  const lastStatus = s.aof_last_bgrewrite_status
    ? `<span class="tag ${s.aof_last_bgrewrite_status === "ok" ? "tag-ok" : "tag-danger"}">上次重写：${esc(s.aof_last_bgrewrite_status)}</span>`
    : `<span class="tag tag-idle">尚未重写</span>`;

  box.innerHTML = `
    <div class="stat-line"><span class="k">版本</span><b>Redis ${esc(s.redis_version)}</b>
      <span class="chip">${esc(s.redis_mode || "standalone")}</span></div>
    <div class="stat-line"><span class="k">AOF</span>
      <span class="tag ${s.aof_enabled ? "tag-ok" : "tag-danger"}">${s.aof_enabled ? "已开启（MP-AOF）" : "未开启"}</span>
      <span class="chip">aof_current_size=${s.aof_current_size}</span></div>
    <div class="stat-line"><span class="k">后台重写</span>${rewriteLine}${lastStatus}</div>
    <div class="stat-line"><span class="k">样例序号</span><span class="stat-big" style="font-size:20px">${currentSampleSeq ?? "—"}</span>
      <span class="muted">条 ${currentSampleCount ?? "—"}</span></div>`;

  renderRewritePanel(s);
}

let currentSampleSeq = null;
let currentSampleCount = null;

function renderCurrentBackup(cur) {
  const box = $("#currentBackup");
  if (!cur) {
    box.innerHTML = `<div class="muted">还没有通过校验的恢复点。</div>
      <div class="hint" style="margin-top:6px">先追加记录，再点击“封存并校验”。</div>`;
    return;
  }
  box.innerHTML = `
    <div class="stat-line"><span class="k">恢复点</span><span class="mono" style="font-weight:700;color:var(--brand-dark)">${esc(cur.backup_id)}</span></div>
    <div class="stat-line"><span class="k">所属卷</span>${volumeTagHtml(cur.volume_id || LEGACY_VOLUME_ID)}</div>
    <div class="stat-line"><span class="k">截点 N</span><span class="stat-big">${cur.cutoff_seq ?? 0}</span><small>条记录</small></div>
    <div class="stat-line"><span class="k">封存时间</span><span class="time-cell">${fmtTime(cur.created_at)}</span></div>
    <div class="stat-line"><span class="k">文件</span>${(cur.files || []).map((f) => `<span class="chip">${esc(f)}</span>`).join("")}</div>
    ${cur.retry_count ? `<div class="stat-line"><span class="k">碰撞重试</span><span class="tag tag-warn">重试 ${cur.retry_count} 次后成功</span></div>` : ""}`;
}

function renderSealMini(job) {
  const tag = $("#sealPhaseTag");
  const box = $("#sealMini");
  if (!job) {
    tag.className = "tag tag-idle";
    tag.textContent = "空闲";
    box.innerHTML = `<div class="muted">没有运行中的封存任务</div>`;
    return;
  }
  const terminal = job.status === "succeeded" || job.status === "failed";
  tag.className = `tag ${job.status === "succeeded" ? "tag-ok" : job.status === "failed" ? "tag-danger" : "tag-running"}`;
  tag.textContent = job.status === "succeeded" ? "成功" : job.status === "failed" ? "失败" : (PHASE_TEXT[job.phase] || job.phase);
  const level = job.status === "failed" ? "tag-danger" : job.status === "succeeded" ? "tag-ok" : "tag-blue";
  box.innerHTML = `
    <div class="stat-line"><span class="k">任务</span><span class="mono">${esc(job.seal_id)}</span></div>
    <div class="stat-line"><span class="k">阶段</span><span class="tag ${level}">${esc(PHASE_TEXT[job.phase] || job.phase)}</span>
      ${job.attempt ? `<span class="chip">尝试 ${job.attempt}/${job.attempts_total}</span>` : ""}</div>
    <div class="stat-line"><span class="k">截点</span><b>N=${job.cutoff ?? "—"}</b></div>
    ${job.error ? `<div class="stat-line"><span class="tag tag-danger">${esc(job.error.slice(0, 120))}</span></div>` : ""}
    ${job.result ? `<div class="stat-line"><span class="tag tag-ok">已替换 current · ${job.result.record_count} 条</span></div>` : ""}`;
}

function renderRewritePanel(s) {
  const box = $("#rewriteStatus");
  const btn = $("#rewriteBtn");
  const rewriting = s && (s.aof_rewrite_in_progress || s.aof_rewrite_scheduled);
  if (rewriting) {
    if (!rewriteStartedAt) rewriteStartedAt = Date.now();
    const secs = s.aof_current_rewrite_time_sec != null
      ? s.aof_current_rewrite_time_sec
      : Math.round((Date.now() - rewriteStartedAt) / 1000);
    box.className = "rewrite-status running";
    box.innerHTML = `⏳ BGREWRITEAOF 后台重写进行中… 已运行约 <b>${secs}s</b>（AOF 清单切换瞬间与封存复制可能相撞，封存会自动重试）`;
    setBusy(btn, true, "重写中…");
  } else {
    rewriteStartedAt = null;
    setBusy(btn, false);
    if (s && s.aof_last_bgrewrite_status) {
      const ok = s.aof_last_bgrewrite_status === "ok";
      box.className = `rewrite-status ${ok ? "ok" : "err"}`;
      box.textContent = ok
        ? `✓ 最近一次后台重写完成（status=ok，耗时 ${s.aof_last_rewrite_time_sec ?? "?"}s），MP-AOF 清单已换代。`
        : `✗ 最近一次重写状态：${s.aof_last_bgrewrite_status}`;
    } else {
      box.className = "rewrite-status muted";
      box.textContent = "尚未触发重写（自动重写已在 redis.conf 中关闭）。";
    }
  }
}

async function refreshStatus() {
  let data;
  try {
    data = await api("/api/status");
  } catch {
    await refreshHealth();
    return;
  }
  await refreshHealth();
  currentSampleSeq = data.sample_seq;
  currentSampleCount = data.sample_record_count;
  renderVolume(data.volume);
  renderRedisStatus(data.redis);
  renderCurrentBackup(data.current_backup);
  renderSealMini(data.active_seal);
  renderFaults(data.faults);
  renderRecoveryStatus(data.recovery);
  if (!volumeWritable) {
    $("#writeModeTag").textContent = "空卷待接管：追加/封存已锁定";
    $("#writeModeTag").className = "tag tag-danger";
  } else {
    $("#writeModeTag").textContent = data.active_seal ? "封存中：写入正常受理" : "封存期间仍可写入";
    $("#writeModeTag").className = "tag tag-blue";
  }
  if (data.active_seal) {
    if (!sealPollTimer) startSealPolling(data.active_seal.seal_id);
    renderSealLog(data.active_seal);
  }
}

function renderFaults(f) {
  if (!f) return;
  const tag = $("#faultStateTag");
  const takeoverLeft = f.takeover_interrupt_remaining || 0;
  tag.textContent = `捕获注入待触发：${f.capture_fail_remaining}${takeoverLeft ? ` · 接管中断：${takeoverLeft}` : ""}`;
  tag.className = `tag ${(f.capture_fail_remaining > 0 || takeoverLeft > 0) ? "tag-danger" : "tag-idle"}`;
}

/* ---------------- 回执 / 记录 ---------------- */

async function refreshReceipts() {
  try {
    const data = await api("/api/receipts?limit=30");
    const body = $("#receiptsBody");
    if (!data.receipts.length) {
      body.innerHTML = `<tr><td colspan="5" class="muted center">暂无记录</td></tr>`;
      return;
    }
    body.innerHTML = data.receipts.map((r) => `
      <tr>
        <td><span class="seq-badge">${r.seq}</span></td>
        <td>${volumeTagHtml(r.volume_id)}</td>
        <td><div class="msg-cell" title="${esc(r.message)}">${esc(r.message)}</div></td>
        <td class="time-cell">${fmtTime(r.created_at)}</td>
        <td><span class="${waitClass(r.wait_ms)}">${fmtMs(r.wait_ms)}</span></td>
      </tr>`).join("");
  } catch (err) { /* 轮询静默 */ }
}

function renderLastReceipt(receipt, clientMs) {
  const box = $("#lastReceipt");
  box.classList.remove("muted");
  box.innerHTML = `
    <div><span class="r-seq">回执 #${receipt.seq}</span>
      ${volumeTagHtml(receipt.volume_id || LEGACY_VOLUME_ID)}
      <span class="tag tag-ok" style="margin-left:8px">已确认写入</span>
      <span class="tag tag-blue" style="margin-left:6px">服务端等候 ${fmtMs(receipt.wait_ms)}</span>
      ${clientMs != null ? `<span class="tag tag-teal" style="margin-left:6px">页面往返 ${fmtMs(clientMs)}</span>` : ""}
    </div>
    <div style="margin-top:6px"><b>内容：</b>${esc(receipt.message)}</div>
    <div class="muted" style="margin-top:4px;font-size:12px">${fmtTime(receipt.created_at)} · 账套 ${esc(receipt.volume_id || LEGACY_VOLUME_ID)} · sha256: ${esc((receipt.payload_sha256 || "").slice(0, 16))}…</div>`;
}

$("#appendForm").addEventListener("submit", async (ev) => {
  ev.preventDefault();
  const input = $("#messageInput");
  const btn = $("#appendBtn");
  const message = input.value.trim();
  setBusy(btn, true, "写入中…");
  const t0 = performance.now();
  try {
    const data = await api("/api/records", { method: "POST", body: { message } });
    const clientMs = performance.now() - t0;
    renderLastReceipt(data.receipt, clientMs);
    toast(`记录 #${data.receipt.seq} 已写入，等候 ${data.receipt.wait_ms}ms`, "ok");
    input.value = "";
    await Promise.all([refreshReceipts(), refreshStatus()]);
  } catch (err) {
    toast(`写入失败：${err.message}`, "error", 6000);
    if (gateErrorMessage(err)) await refreshStatus();
  } finally {
    setBusy(btn, false);
    syncGateButtons();
  }
});

$("#refreshReceiptsBtn").addEventListener("click", refreshReceipts);

/* ---------------- 重写 ---------------- */

$("#rewriteBtn").addEventListener("click", async () => {
  const btn = $("#rewriteBtn");
  setBusy(btn, true, "触发中…");
  try {
    const data = await api("/api/rewrite", { method: "POST" });
    if (data.rewrite.started) {
      rewriteStartedAt = Date.now();
      toast("已触发线上 Redis BGREWRITEAOF", "ok");
    } else {
      toast(`重写未启动：${data.rewrite.reason || "已有重写在进行"}`, "warn");
    }
    await refreshStatus();
  } catch (err) {
    toast(`触发重写失败：${err.message}`, "error");
    setBusy(btn, false);
  }
});

/* ---------------- 封存任务 / 事件流 ---------------- */

function renderSealLog(job) {
  const log = $("#sealLog");
  if (!job || !job.events || !job.events.length) {
    log.innerHTML = `<div class="muted event-empty">点击“封存并校验”开始；事件流会实时显示每次捕获、重试与校验结果。</div>`;
    return;
  }
  const nearBottom = log.scrollHeight - log.scrollTop - log.clientHeight < 60;
  log.innerHTML = job.events.map((e) => `
    <div class="event level-${esc(e.level || "info")}">
      <span class="e-ts">${esc((e.ts || "").slice(11, 23))}</span>
      <span class="e-phase">${esc(PHASE_TEXT[e.phase] || e.phase)}</span>
      <span class="e-msg">${esc(e.message)}</span>
    </div>`).join("");
  if (nearBottom) log.scrollTop = log.scrollHeight;

  const progress = $("#sealProgress");
  const bar = $("#sealProgressBar");
  const terminal = job.status === "succeeded" || job.status === "failed";
  progress.classList.remove("hidden");
  progress.classList.toggle("indeterminate", !terminal);
  if (job.status === "succeeded") bar.style.width = "100%";
  else if (job.status === "failed") bar.style.width = "100%";
  else {
    const phaseOrder = ["sample", "capture", "retry", "stage", "align", "rewrite", "artifact", "verify", "promote"];
    const idx = phaseOrder.indexOf(job.phase);
    bar.style.width = `${Math.max(12, ((idx + 1) / (phaseOrder.length + 1)) * 100)}%`;
  }
}

function startSealPolling(sealId) {
  stopSealPolling();
  sealBusy = true;
  syncGateButtons();
  sealPollTimer = setInterval(() => pollSealOnce(sealId), 900);
  pollSealOnce(sealId);
}

function stopSealPolling() {
  if (sealPollTimer) { clearInterval(sealPollTimer); sealPollTimer = null; }
}

async function pollSealOnce(sealId) {
  let data;
  try {
    data = await api(`/api/seals/${encodeURIComponent(sealId)}`);
  } catch {
    return;
  }
  const job = data.job;
  if (!job) return;
  renderSealMini(job);
  renderSealLog(job);
  if (job.status === "succeeded") {
    stopSealPolling();
    sealBusy = false;
    syncGateButtons();
    toast(`恢复点 ${job.seal_id} 校验通过，已替换 current（截点 ${job.cutoff}）`, "ok", 6000);
    await Promise.all([refreshBackups(), refreshStatus()]);
  } else if (job.status === "failed") {
    stopSealPolling();
    sealBusy = false;
    syncGateButtons();
    toast(`封存失败且保留原恢复点：${job.error || "未知错误"}`, "error", 8000);
    await Promise.all([refreshBackups(), refreshStatus()]);
  }
}

async function startSeal() {
  const btn = $("#sealBtn");
  sealBusy = true;
  btn.disabled = true;
  try {
    const data = await api("/api/seals", { method: "POST" });
    $("#sealLog").innerHTML = "";
    $("#sealProgress").classList.remove("hidden");
    startSealPolling(data.seal_id);
    toast("封存任务已启动，封存期间写入不受影响", "info");
  } catch (err) {
    sealBusy = false;
    btn.disabled = false;
    if (err.status === 409 && err.data && err.data.seal_id) {
      toast("已有封存任务在运行，正在跟踪其进度", "warn");
      startSealPolling(err.data.seal_id);
    } else {
      toast(`启动封存失败：${err.message}`, "error");
      if (gateErrorMessage(err)) refreshStatus();
    }
  } finally {
    syncGateButtons();
  }
}

$("#sealBtn").addEventListener("click", startSeal);

$("#drillBtn").addEventListener("click", async () => {
  const btn = $("#drillBtn");
  setBusy(btn, true, "演练启动中…");
  try {
    const data = await api("/api/drill/concurrent", { method: "POST" });
    if (data.rewrite && !data.rewrite.started) {
      toast(`重写已在进行：${data.rewrite.reason}；封存仍将撞上切换窗口`, "warn");
    } else {
      rewriteStartedAt = Date.now();
      toast("已同时触发重写与封存（重写期间封存演练）", "ok");
    }
    $("#sealLog").innerHTML = "";
    startSealPolling(data.seal_id);
    await refreshStatus();
  } catch (err) {
    if (err.status === 409 && err.data && err.data.conflict_seal_id) {
      startSealPolling(err.data.conflict_seal_id);
      toast("已有封存任务在运行，改为跟踪当前任务", "warn");
    } else {
      toast(`演练启动失败：${err.message}`, "error");
      if (gateErrorMessage(err)) await refreshStatus();
    }
  } finally {
    setBusy(btn, false);
    syncGateButtons();
  }
});

/* ---------------- 故障注入 ---------------- */

async function setFaultTimes(n) {
  const data = await api("/api/admin/fault", { method: "POST", body: { capture_fail_times: n } });
  renderFaults(data.faults);
  return data.faults;
}

$("#faultSetBtn").addEventListener("click", async () => {
  const n = Math.max(0, parseInt($("#faultTimes").value, 10) || 0);
  try {
    const f = await setFaultTimes(n);
    toast(`已设置：接下来 ${f.capture_fail_remaining} 次捕获尝试将注入碰撞失败`, "warn");
  } catch (err) { toast(`故障注入设置失败：${err.message}`, "error"); }
});

$("#faultResetBtn").addEventListener("click", async () => {
  try {
    const data = await api("/api/admin/fault", { method: "POST", body: { reset: true } });
    renderFaults(data.faults);
    toast("故障注入已清除", "ok");
  } catch (err) { toast(err.message, "error"); }
});

$("#faultRetryDrillBtn").addEventListener("click", async () => {
  try {
    await setFaultTimes(2);
    toast("演练 A：注入 2 次碰撞失败，封存将在第 3 次尝试成功", "warn", 5000);
    await startSeal();
  } catch (err) { toast(err.message, "error"); }
});

$("#faultFailDrillBtn").addEventListener("click", async () => {
  try {
    await setFaultTimes(10);
    toast("演练 B：注入 10 次失败，3 次尝试耗尽后应失败且 current 不变", "error", 6000);
    await startSeal();
  } catch (err) { toast(err.message, "error"); }
});

/* ---------------- 恢复点清单 + 校验 + 恢复 ---------------- */

async function refreshBackups() {
  let data;
  try {
    data = await api("/api/backups");
  } catch { return; }
  const body = $("#backupsBody");
  const select = $("#backupSelect");
  if (!data.backups.length) {
    body.innerHTML = `<tr><td colspan="7" class="muted center">尚无恢复点</td></tr>`;
    select.innerHTML = `<option value="">（无可用恢复点）</option>`;
    return;
  }
  const current = data.current;
  select.innerHTML = data.backups.map((b) =>
    `<option value="${esc(b.backup_id)}" ${b.backup_id === current ? "selected" : ""}>
      ${esc(b.backup_id)} · ${volumeShort(b.volume_id || LEGACY_VOLUME_ID)} · 截点 ${b.cutoff_seq ?? 0}${b.backup_id === current ? "（当前）" : ""}
    </option>`).join("");

  body.innerHTML = data.backups.map((b) => `
    <tr>
      <td><span class="mono" style="font-weight:700">${esc(b.backup_id)}</span>
        ${b.backup_id === current ? `<span class="tag tag-current" style="margin-left:6px">current</span>` : ""}
      </td>
      <td>${volumeTagHtml(b.volume_id || LEGACY_VOLUME_ID)}</td>
      <td><span class="seq-badge">${b.cutoff_seq ?? 0}</span></td>
      <td class="time-cell">${fmtTime(b.created_at)}</td>
      <td>${(b.files || []).map((f) => `<span class="chip">${esc(f)}</span>`).join("")}</td>
      <td>${b.retry_count ? `<span class="tag tag-warn">${b.retry_count}</span>` : `<span class="muted">0</span>`}</td>
      <td>
        <button class="btn btn-ghost btn-sm" data-verify="${esc(b.backup_id)}">校验</button>
        <button class="btn btn-primary btn-sm" data-restore="${esc(b.backup_id)}">恢复</button>
      </td>
    </tr>`).join("");
}

$("#backupsBody").addEventListener("click", async (ev) => {
  const verifyId = ev.target.getAttribute && ev.target.getAttribute("data-verify");
  const restoreId = ev.target.getAttribute && ev.target.getAttribute("data-restore");
  if (verifyId) await verifyBackup(verifyId, ev.target);
  if (restoreId) {
    $("#backupSelect").value = restoreId;
    await startRecovery(restoreId);
  }
});

async function verifyBackup(id, btn) {
  const reportBox = $("#verifyReport");
  setBusy(btn, true, "校验中…");
  reportBox.classList.remove("hidden", "ok", "bad");
  reportBox.textContent = `正在用恢复点 ${id} 启动全新独立 Redis 并逐序号比对…`;
  try {
    const data = await api(`/api/backups/${encodeURIComponent(id)}/verify`, { method: "POST" });
    const r = data.report;
    reportBox.classList.add(r.ok ? "ok" : "bad");
    reportBox.textContent =
      `恢复点 ${id} 独立校验结果：${r.ok ? "✓ 通过" : "✗ 未通过"}\n` +
      `所属卷账套：${esc(data.volume_id || r.volume_id || LEGACY_VOLUME_ID)}（按取样时所属卷回执校验）\n` +
      `截点 N=${r.cutoff}，读回记录数=${r.record_count}，计数器=${r.counter}，Redis=${r.redis_version}，实例端口=${r.port}\n` +
      `序号范围：${r.seqs.length ? `${r.seqs[0]} .. ${r.seqs[r.seqs.length - 1]}` : "（空）"}\n` +
      (r.problems.length ? `问题：\n - ${r.problems.join("\n - ")}` : "序号集合恰好为 1..N，载荷与该卷写入回执一致。");
    toast(r.ok ? `恢复点 ${id} 校验通过：恰好 ${r.record_count} 条` : `校验未通过：${r.problems[0]}`,
      r.ok ? "ok" : "error", 6000);
  } catch (err) {
    reportBox.classList.add("bad");
    reportBox.textContent = `校验请求失败：${err.message}\n${err.data ? JSON.stringify(err.data, null, 2) : ""}`;
    toast(`校验失败：${err.message}`, "error");
  } finally {
    setBusy(btn, false);
  }
}

$("#refreshBackupsBtn").addEventListener("click", refreshBackups);

/* ---------------- 受管恢复实例 ---------------- */

function renderRecoveryStatus(r) {
  const box = $("#recoveryStatus");
  if (!r || !r.running) {
    box.className = "recovery-status muted";
    box.textContent = "恢复实例未运行。恢复实例监听容器内 0.0.0.0:6390（Compose 已发布到宿主 6390）。";
    return;
  }
  box.className = "recovery-status running";
  box.innerHTML = `✓ 独立恢复 Redis 运行中：恢复点 <b class="mono">${esc(r.backup_id)}</b>
    · 账套 ${esc(volumeShort(r.volume_id || LEGACY_VOLUME_ID))}
    · Redis ${esc(r.redis_version)} · 端口 ${r.port} · 截点 N=${r.cutoff_seq ?? "?"}
    · 读回 <b>${r.record_count}</b> 条记录 · 启动于 ${fmtTime(r.started_at)}
    <br><span class="muted" style="font-size:12px">宿主直连：redis-cli -h 127.0.0.1 -p 6390（或 docker compose exec redis redis-cli -h rab-web -p 6390）</span>`;
}

async function refreshRecoveryRecords() {
  let data;
  try {
    data = await api("/api/recovery/records");
  } catch { return; }
  const body = $("#recoveryBody");
  if (!data.records.length) {
    body.innerHTML = `<tr><td colspan="3" class="muted center">恢复实例中没有记录</td></tr>`;
    return;
  }
  body.innerHTML = data.records.map((r) => `
    <tr>
      <td><span class="seq-badge">${r.seq}</span></td>
      <td><div class="msg-cell" style="max-width:560px" title="${esc(r.message || r.raw || "")}">${esc(r.message || r.raw || "")}</div></td>
      <td class="time-cell">${fmtTime(r.created_at)}</td>
    </tr>`).join("");
}

async function startRecovery(backupId) {
  const btn = $("#recoveryStartBtn");
  const bid = backupId || $("#backupSelect").value;
  if (!bid) { toast("没有可恢复的恢复点", "warn"); return; }
  setBusy(btn, true, "启动独立 Redis…");
  try {
    const data = await api("/api/recovery/start", { method: "POST", body: { backup_id: bid } });
    renderRecoveryStatus(data.recovery);
    toast(`已用 ${bid} 启动独立恢复 Redis`, "ok");
    await refreshRecoveryRecords();
    if (!recoveryPollTimer) recoveryPollTimer = setInterval(refreshRecoveryRecords, 2500);
  } catch (err) {
    toast(`恢复启动失败：${err.message}`, "error", 6000);
  } finally {
    setBusy(btn, false);
  }
}

$("#recoveryStartBtn").addEventListener("click", () => startRecovery());

$("#recoveryStopBtn").addEventListener("click", async () => {
  try {
    const data = await api("/api/recovery/stop", { method: "POST" });
    renderRecoveryStatus(data.recovery);
    $("#recoveryBody").innerHTML = `<tr><td colspan="3" class="muted center">恢复实例已停止。</td></tr>`;
    if (recoveryPollTimer) { clearInterval(recoveryPollTimer); recoveryPollTimer = null; }
    toast("恢复实例已停止", "info");
  } catch (err) { toast(err.message, "error"); }
});

/* ---------------- 初始化与轮询 ---------------- */

async function init() {
  await Promise.all([refreshHealth(), refreshStatus(), refreshReceipts(), refreshBackups()]);
  setInterval(refreshStatus, 1500);
  setInterval(refreshReceipts, 4000);
  setInterval(refreshBackups, 6000);
  // 若页面加载时恢复实例已在运行（例如刷新页面），恢复记录轮询
  try {
    const st = await api("/api/recovery/status");
    if (st.recovery && st.recovery.running) {
      renderRecoveryStatus(st.recovery);
      await refreshRecoveryRecords();
      recoveryPollTimer = setInterval(refreshRecoveryRecords, 2500);
    }
  } catch { /* ignore */ }
}

init();
