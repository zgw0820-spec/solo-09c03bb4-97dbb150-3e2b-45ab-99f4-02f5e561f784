/* GSB VolumeAttachment triage console — vanilla JS, no build step. */
(() => {
  "use strict";

  const $ = (sel, root = document) => root.querySelector(sel);
  const $$ = (sel, root = document) => Array.from(root.querySelectorAll(sel));

  let config = null;
  let state = null;
  let selectedVa = null;
  let polling = false;
  let toastSeq = 0;

  // ---------------------------------------------------------------- helpers
  function esc(value) {
    return String(value === null || value === undefined ? "" : value)
      .replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;").replace(/'/g, "&#39;");
  }

  function shortUid(value, n = 14) {
    if (!value) return "-";
    return value.length > n + 2 ? `${value.slice(0, n)}…` : value;
  }

  function hhmmss(iso) {
    if (!iso) return "";
    const d = new Date(iso);
    if (Number.isNaN(d.getTime())) return String(iso).slice(11, 19);
    return d.toLocaleTimeString("zh-CN", { hour12: false });
  }

  function badge(text, cls) {
    return `<span class="badge ${cls}">${esc(text)}</span>`;
  }

  async function api(path, options = {}) {
    const opts = { headers: { "Content-Type": "application/json" }, ...options };
    if (opts.body && typeof opts.body !== "string") opts.body = JSON.stringify(opts.body);
    let data = null;
    try {
      const res = await fetch(path, opts);
      try { data = await res.json(); } catch { data = null; }
      return { ok: res.ok, status: res.status, data };
    } catch (err) {
      return { ok: false, status: 0, data: { error: String(err) } };
    }
  }

  function toast(message, kind = "info", ttl = 5200) {
    const box = $("#toast");
    const el = document.createElement("div");
    el.className = `toast-item ${kind}`;
    el.dataset.seq = String(++toastSeq);
    el.textContent = message;
    box.appendChild(el);
    setTimeout(() => {
      el.style.opacity = "0";
      el.style.transition = "opacity .25s";
      setTimeout(() => el.remove(), 280);
    }, ttl);
  }

  // ---------------------------------------------------------------- config
  async function loadConfig() {
    const r = await api("/api/config");
    if (r.ok) {
      config = r.data;
      selectedVa = config.default_va;
      renderScenarioBar();
      renderGuide();
    } else {
      toast("无法加载 /api/config，请确认 web 服务已启动", "bad");
    }
  }

  // ---------------------------------------------------------------- render
  function renderHealth() {
    const up = (state && state.upstreams) || {};
    const labels = { web: "Web :8000", k8s: "k8s-sim :8080", csi: "csi-sim :8081" };
    $$(".health-item").forEach((el) => {
      const svc = el.dataset.svc;
      let cls = "";
      if (svc === "web") cls = state ? "up" : "";
      else cls = up[svc] ? "up" : "down";
      el.className = `health-item ${cls}`.trim();
      el.textContent = labels[svc] || svc;
      el.title = svc === "web" ? "排查网页本身" : (up[svc] ? "可达" : "不可达");
    });
  }

  function renderScenarioBar() {
    if (!config) return;
    const current = state ? state.current_scenario : config.scenarios[0]?.id;
    $("#scenario-buttons").innerHTML = config.scenarios.map((s) => `
      <button type="button"
              class="scenario-btn ${s.id === current ? "active" : ""}"
              data-action="reset-scenario" data-id="${esc(s.id)}"
              title="${esc(s.description)}">
        <span class="sb-title">${esc(s.title)}</span>
        <span class="sb-short">${esc(s.short)}</span>
      </button>`).join("");
  }

  function renderGuide() {
    if (!config || !state) return;
    const def = config.scenarios.find((s) => s.id === state.current_scenario) || config.scenarios[0];
    if (!def) return;
    $("#guide-body").innerHTML = `
      <p class="guide-desc">${esc(def.description)}</p>
      <ol>${def.guide.map((g) => `<li>${esc(g)}</li>`).join("")}</ol>`;
  }

  function renderPod() {
    const pod = state ? state.pod : null;
    const badgeEl = $("#pod-badge");
    const body = $("#pod-body");
    if (!pod) {
      badgeEl.className = "badge badge-bad";
      badgeEl.textContent = "Pod 状态不可用";
      body.innerHTML = `<div class="empty">无法从 k8s-sim 读取 Pod ${esc(config?.pod || "")}，请检查 k8s-sim 健康状态。</div>`;
      return;
    }
    const st = pod.status || {};
    const running = st.phase === "Running";
    badgeEl.className = `badge ${running ? "badge-ok" : "badge-wait pulse"}`;
    badgeEl.textContent = running ? "Running · 重试挂载成功" : "Pending · 换节点后挂载卡住";

    const conds = (st.conditions || []).map((c) =>
      `<span class="cond ${c.status === "True" ? "true" : "false"}" title="${esc(c.message || "")}">${esc(c.type)}=${esc(c.status)}</span>`
    ).join("");
    body.innerHTML = `
      <div class="kv"><div class="k">NAMESPACE / POD</div><div class="v">${esc(pod.metadata?.namespace || "-")} / ${esc(pod.metadata?.name || "-")}</div></div>
      <div class="kv"><div class="k">调度节点 spec.nodeName</div><div class="v">${esc(pod.spec?.nodeName || "-")}</div></div>
      <div class="kv"><div class="k">POD UID</div><div class="v uid-cell">${esc(shortUid(pod.metadata?.uid, 20))}</div></div>
      <div class="kv"><div class="k">PHASE</div><div class="v">${esc(st.phase || "-")}</div></div>
      <div class="kv"><div class="k">挂载卷</div><div class="v">logs → /var/log/inspection</div></div>
      <div class="kv"><div class="k">镜像</div><div class="v" style="font-size:12px">${esc(pod.spec?.containers?.[0]?.image || "-")}</div></div>
      ${st.message ? `<div class="pod-message ${running ? "good" : ""}">${running ? "✅ " : "⚠️ "}${esc(st.message)}</div>` : ""}
      <div class="cond-row">${conds}</div>`;
  }

  function renderEvents() {
    const list = $("#event-list");
    const events = state ? state.events || [] : [];
    if (!events.length) {
      list.innerHTML = `<li style="display:block;color:var(--ink-faint)">暂无事件</li>`;
      return;
    }
    list.innerHTML = events.slice(0, 25).map((ev) => `
      <li>
        <span class="ev-type ${esc(ev.type || "Normal")}">${esc(ev.type || "Normal")}</span>
        <span class="ev-reason" title="${esc(ev.reason || "")}">${esc(ev.reason || "")}</span>
        <span class="ev-msg" title="${esc(ev.message || "")}">${esc(ev.message || "")}</span>
        <span class="ev-time">${esc(hhmmss(ev.timestamp))}</span>
      </li>`).join("");
  }

  function vaBadge(va) {
    const s = va.status?.attachmentStatus;
    const labels = config?.va_state_labels || {};
    const clsMap = {
      attached: "badge-ok", attaching: "badge-start pulse", detaching: "badge-wait pulse",
      detached: "badge-neutral", failed: "badge-bad",
    };
    if (s && labels[s]) return badge(labels[s], clsMap[s] || "badge-neutral");
    return badge(`attached=${String(va.status?.attached)}`, va.status?.attached ? "badge-ok" : "badge-neutral");
  }

  function renderVaTable() {
    const wrap = $("#va-table-wrap");
    const vas = state ? state.volume_attachments || [] : [];
    if (!vas.length) {
      wrap.innerHTML = `<div class="empty" style="margin:10px">未读取到 VolumeAttachment（k8s-sim 不可达或无记录）。</div>`;
      return;
    }
    const rows = vas.map((va) => {
      const name = va.metadata?.name || "";
      const uid = va.metadata?.uid || "";
      const node = va.spec?.nodeName || "-";
      const isOld = name === config?.default_va;
      const checked = selectedVa === name ? "checked" : "";
      const selected = selectedVa === name ? "selected" : "";
      return `
        <tr class="va-row ${selected}" data-action="select-va" data-name="${esc(name)}">
          <td class="radio-cell"><input type="radio" name="va-choice" ${checked} aria-label="选择 ${esc(name)}" /></td>
          <td>
            <div class="va-name">${esc(name)}${isOld ? `<span class="tag tag-old">旧记录 · 清理目标</span>` : `<span class="tag tag-new">新节点记录</span>`}</div>
            <div class="mount-meta">driver=${esc(va.spec?.attacher || va.spec?.source?.csi?.driver || "-")}</div>
          </td>
          <td>${esc(node)}</td>
          <td class="uid-cell" title="${esc(uid)}">${esc(shortUid(uid, 18))}</td>
          <td class="uid-cell">${esc(va.metadata?.resourceVersion || "-")}</td>
          <td>${vaBadge(va)}</td>
        </tr>`;
    }).join("");
    wrap.innerHTML = `
      <table class="va-table">
        <thead><tr>
          <th></th><th>VolumeAttachment</th><th>节点</th><th>UID</th><th>RV</th><th>状态</th>
        </tr></thead>
        <tbody>${rows}</tbody>
      </table>`;
  }

  function mountBadge(phase) {
    const labels = config?.phase_labels || {};
    const clsMap = {
      Waiting: "badge-wait", Started: "badge-start pulse",
      Succeeded: "badge-ok", Failed: "badge-bad",
    };
    return badge(labels[phase] || phase, clsMap[phase] || "badge-neutral");
  }

  function renderMounts() {
    const box = $("#mount-list");
    const mrs = state ? [...(state.mount_requests || [])].reverse() : [];
    if (!mrs.length) {
      box.innerHTML = `<div class="empty">还没有挂载申请。可在上方表单提交（核查进行中也可以提交）。</div>`;
      return;
    }
    box.innerHTML = mrs.map((m) => {
      const phase = m.status?.phase || "";
      const cls = phase === "Started" ? "is-started" : phase === "Succeeded" ? "is-succeeded" : phase === "Failed" ? "is-failed" : "";
      return `
        <div class="mount-item ${cls}">
          <div class="mount-top">
            ${mountBadge(phase)}
            <span class="mount-name">${esc(m.metadata?.name || m.metadata?.uid || "-")}</span>
            <span class="mount-meta">→ ${esc(m.spec?.nodeName || "-")} · source=${esc(m.spec?.source || "-")}</span>
            <span class="mount-meta" style="margin-left:auto">${esc(hhmmss(m.metadata?.creationTimestamp))}</span>
          </div>
          <div class="mount-msg">${esc(m.status?.message || "")}</div>
        </div>`;
    }).join("");
  }

  function renderCsi() {
    const csi = state?.csi || {};
    const vol = csi.volume;
    const headBadge = $("#csi-badge");
    const body = $("#csi-body");
    const sel = $("#fault-mode");
    const faultMode = csi.fault?.mode || (state?.current_scenario === "timeout" ? "timeout" : "none");
    if (document.activeElement !== sel) sel.value = faultMode;

    if (csi.error) {
      headBadge.className = "badge badge-bad";
      headBadge.textContent = csi.error === "timeout" ? "查询超时" : "查询失败";
      body.innerHTML = `
        <div class="csi-state-row"><span class="lab">错误</span><span class="val" style="color:var(--bad)">${esc(csi.error)}</span></div>
        <div class="pod-message" style="color:var(--bad);background:var(--bad-soft);border-color:#f3c2c2">${esc(csi.detail || "CSI 不可达")}</div>`;
      return;
    }
    const st = vol?.state || "unknown";
    const labels = config?.csi_state_labels || {};
    const clsMap = { detached: "badge-ok", attaching: "badge-start pulse", attached: "badge-bad", detaching: "badge-wait pulse" };
    headBadge.className = `badge ${clsMap[st] || "badge-neutral"}`;
    headBadge.textContent = labels[st] || st;
    body.innerHTML = `
      <div class="csi-state-row"><span class="lab">卷状态 state</span><span class="val">${esc(st)}</span></div>
      <div class="csi-state-row"><span class="lab">volumeHandle</span><span class="val">${esc(vol?.volume_handle || config?.volume_handle || "-")}</span></div>
      <div class="csi-state-row"><span class="lab">持有节点 node_id</span><span class="val">${esc(vol?.node_id || "（无 / detached）")}</span></div>
      <div class="csi-state-row"><span class="lab">attach_id</span><span class="val">${esc(vol?.attach_id || "-")}</span></div>
      <div class="csi-state-row"><span class="lab">故障模式</span><span class="val">${esc(faultMode)}</span></div>`;
  }

  function guardItem(ok, icon, title, detail, kind) {
    const cls = kind || (ok === true ? "ok" : ok === false ? "bad" : "unknown");
    const glyph = ok === true ? "✓" : ok === false ? "✕" : "!";
    return `<li class="guard-item ${cls}">
      <span class="guard-dot">${glyph}</span>
      <span><span class="g-title">${esc(title)}</span><div class="g-detail">${esc(detail)}</div></span>
    </li>`;
  }

  function renderGuards() {
    const csi = state?.csi || {};
    const vol = csi.volume;
    const mrs = state?.mount_requests || [];
    const vas = state?.volume_attachments || [];
    const active = mrs.filter((m) => m.status?.phase === "Started");
    const waiting = mrs.filter((m) => m.status?.phase === "Waiting");
    const busyVas = vas.filter((v) => ["attaching", "detaching"].includes(v.status?.attachmentStatus));
    const selectedVaObj = vas.find((v) => v.metadata?.name === selectedVa);

    const items = [];

    if (csi.error === "timeout") {
      items.push(guardItem(null, "!", "CSI 确认卷已脱挂", `存储查询超时：${csi.detail || "超时"}`, "unknown"));
    } else if (csi.error) {
      items.push(guardItem(false, "✕", "CSI 确认卷已脱挂", `存储查询失败：${csi.detail || csi.error}`));
    } else if (vol?.state === "detached") {
      items.push(guardItem(true, "✓", "CSI 确认卷已脱挂", "CSI 状态 detached，没有任何节点持有该卷"));
    } else {
      items.push(guardItem(false, "✕", "CSI 确认卷已脱挂",
        `CSI 状态=${vol?.state || "?"}，节点=${vol?.node_id || "未知"}；不能清理`));
    }

    if (active.length || busyVas.length) {
      const names = [
        ...active.map((m) => `${m.metadata?.name}→${m.spec?.nodeName}`),
        ...busyVas.map((v) => `${v.metadata?.name}=${v.status?.attachmentStatus}`),
      ].join("；");
      items.push(guardItem(false, "✕", "同卷没有正在进行的挂载", `检测到进行中的操作：${names}`));
    } else {
      items.push(guardItem(true, "✓", "同卷没有正在进行的挂载",
        `无 Started 挂载 / 无 attaching VA${waiting.length ? `；${waiting.length} 个申请 Waiting 排队，清理后自动继续` : ""}`));
    }

    const insp = state?.inspection;
    const uidChanged = insp?.verdict === "blocked" && (insp.reasons || []).includes("uid_changed");
    if (!selectedVaObj) {
      items.push(guardItem(false, "✕", "目标记录 UID 稳定", `选中记录 ${selectedVa} 当前不存在`));
    } else if (uidChanged) {
      items.push(guardItem(false, "✕", "核查期间记录 UID 未变化",
        `核查捕获 UID ${shortUid(insp.captured_uid, 18)}，当前 UID ${shortUid(selectedVaObj.metadata?.uid, 18)}`));
    } else {
      items.push(guardItem(true, "✓", "目标记录 UID 稳定",
        `当前 UID=${shortUid(selectedVaObj.metadata?.uid, 18)}；核查开始时捕获并在终态/清理前比对`));
    }

    $("#guard-live").innerHTML = items.join("");
  }

  function renderInspection() {
    const box = $("#inspection-body");
    const btn = $("#btn-inspect");
    const insp = state ? state.inspection : null;

    if (!insp) {
      btn.disabled = false;
      btn.innerHTML = "开始核查";
      box.innerHTML = `<div class="empty">
        尚未核查。点击「开始核查」将依次执行：<b>读取旧记录并捕获 UID</b> →
        <b>CSI 存储端脱挂确认（${config?.csi_query_timeout_s ?? 2.5}s 超时）</b> →
        <b>盘点同卷挂载</b> → <b>并发复核窗口（${config?.inspect_window_s ?? 1.8}s，竞态在此注入）</b> →
        <b>终态复核与安全判定</b>。
      </div>`;
      return;
    }

    const running = insp.status === "running";
    btn.disabled = running;
    btn.innerHTML = running ? `<span class="spin"></span> 核查中…` : "重新核查";

    let html = `<ol class="timeline">${(insp.steps || []).map((s) => `
      <li class="tl-step ${esc(s.status || "")}">
        <span class="tl-dot">${s.status === "ok" ? "✓" : s.status === "block" ? "✕" : s.status === "warn" ? "!" : s.status === "running" ? `<span class="spin"></span>` : "·"}</span>
        <span>
          <div class="tl-title">${esc(s.title)}</div>
          <div class="tl-detail">${esc(s.detail || "")}</div>
        </span>
      </li>`).join("")}</ol>`;

    if (running) {
      const last = (insp.steps || []).at(-1);
      html += `<div class="verdict running">
        <h3>核查进行中…</h3>
        <div>${esc(last?.detail || "正在采集跨系统证据")}</div>
        <div class="progress-track"><div class="progress-bar"></div></div>
      </div>`;
    } else if (insp.status === "error") {
      html += `<div class="verdict blocked"><h3>核查流程异常</h3><div>${esc(insp.error || "未知错误")}</div>
        <div class="verdict-actions"><button class="btn btn-primary" type="button" data-action="inspect">重新核查</button></div></div>`;
    } else if (insp.verdict === "clearable") {
      const checks = (insp.report?.checks || []).map((c) => `
        <li><span class="check-icon ${c.ok ? "yes" : c.unknown ? "unknown" : "no"}">${c.ok ? "✓" : c.unknown ? "!" : "✕"}</span>
          <span><b>${esc(c.label)}</b> — ${esc(c.detail || "")}</span></li>`).join("");
      html += `<div class="verdict clear">
        <h3>✅ 核查通过：可以安全清理旧 VolumeAttachment</h3>
        <ul class="check-list">${checks}</ul>
        <div class="verdict-actions">
          <button class="btn btn-danger" type="button" data-action="cleanup" data-iid="${esc(insp.id)}">
            清理旧记录 ${esc(insp.va_name)}
          </button>
          <button class="btn" type="button" data-action="inspect">重新核查</button>
        </div>
        <div class="mount-msg" style="margin-top:8px">清理请求到达服务端时会再执行一次终态守卫（UID / CSI / 挂载），防止核查后发生变化。</div>
      </div>`;
    } else {
      const cards = (insp.report?.reason_meta || []).map((r) => `
        <div class="reason-card">
          <div class="r-title">⛔ ${esc(r.title)}</div>
          <div class="r-guide">${esc(r.guidance)}</div>
        </div>`).join("");
      const checks = (insp.report?.checks || []).filter((c) => !c.ok).map((c) => `
        <li><span class="check-icon ${c.unknown ? "unknown" : "no"}">${c.unknown ? "!" : "✕"}</span>
          <span><b>${esc(c.label)}</b> — ${esc(c.detail || "")}</span></li>`).join("");
      html += `<div class="verdict blocked">
        <h3>⛔ 安全判定：已保留记录，暂不清理</h3>
        ${checks ? `<ul class="check-list">${checks}</ul>` : ""}
        ${cards}
        <div class="verdict-actions">
          <button class="btn btn-primary" type="button" data-action="inspect">重新核查</button>
          <span class="mount-msg" style="align-self:center">目标记录 <code>${esc(insp.va_name)}</code> 未被删除。</span>
        </div>
      </div>`;
    }
    box.innerHTML = html;
  }

  function renderAudit() {
    const ul = $("#audit-list");
    const items = state?.audit || [];
    if (!items.length) {
      ul.innerHTML = `<li style="color:var(--ink-faint)">本页操作（提交挂载 / 清理 / 故障注入）会记录在这里。</li>`;
      return;
    }
    ul.innerHTML = items.map((a) => `
      <li><span class="a-time">${esc(hhmmss(a.ts))} · ${esc(a.action || "")}</span>
        <span class="a-detail">${esc(a.detail || "")}</span></li>`).join("");
  }

  function renderAll() {
    if (!state) return;
    renderHealth();
    renderScenarioBar();
    renderGuide();
    renderPod();
    renderEvents();
    renderVaTable();
    renderMounts();
    renderCsi();
    renderGuards();
    renderInspection();
    renderAudit();
  }

  async function poll() {
    if (polling) return;
    polling = true;
    try {
      const r = await api("/api/state");
      if (r.ok && r.data) {
        state = r.data;
        renderAll();
      } else if (!state) {
        $("#health-badges").classList.add("");
        toast("无法获取 /api/state，请检查 web 与模拟端", "bad");
      }
    } finally {
      polling = false;
    }
  }

  // ---------------------------------------------------------------- actions
  async function startInspection() {
    if (!selectedVa) { toast("请先在表格中选择一条 VolumeAttachment", "warn"); return; }
    const btn = $("#btn-inspect");
    btn.disabled = true;
    btn.innerHTML = `<span class="spin"></span> 核查中…`;
    const r = await api("/api/inspections", {
      method: "POST",
      body: { va_name: selectedVa },
    });
    if (!r.ok || !r.data?.ok) {
      toast(`创建核查失败：${r.data?.error || r.status}`, "bad");
      btn.disabled = false;
      btn.innerHTML = "开始核查";
      return;
    }
    toast("核查已开始：跨系统采集证据并进入并发复核窗口", "info");
    await poll();
  }

  async function cleanup(iid, btn) {
    if (!iid) return;
    if (!window.confirm(`确认清理旧 VolumeAttachment？\n\n${selectedVa}\n\n服务端将再次执行安全守卫；任一条件不满足都会拒绝并保留记录。`)) return;
    btn.disabled = true;
    btn.textContent = "终态守卫 + 清理中…";
    const r = await api(`/api/inspections/${encodeURIComponent(iid)}/cleanup`, { method: "POST" });
    if (r.ok && r.data?.ok) {
      toast(r.data.message || "旧记录已删除，等待 Pod 重试挂载结果", "ok", 7000);
    } else {
      const msg = r.data?.message || r.data?.error || `清理被拒绝（HTTP ${r.status}）`;
      toast(msg, "bad", 8000);
    }
    await poll();
  }

  async function resetScenario(id) {
    const r = await api(`/api/scenarios/${encodeURIComponent(id)}/reset`, { method: "POST" });
    if (!r.ok || !r.data || r.data.reset === undefined) {
      toast(`样例重置失败：${r.data?.error || r.status}`, "bad");
      return;
    }
    state = r.data;
    selectedVa = config?.default_va || selectedVa;
    renderAll();
    toast(`已装载样例：${r.data.reset?.title || id}`, "ok");
  }

  // Event delegation for dynamically rendered action buttons / rows.
  document.addEventListener("click", (e) => {
    const el = e.target.closest("[data-action]");
    if (!el) return;
    const action = el.dataset.action;
    if (action === "inspect") {
      e.preventDefault();
      startInspection();
    } else if (action === "cleanup") {
      e.preventDefault();
      cleanup(el.dataset.iid, el);
    } else if (action === "select-va") {
      const name = el.dataset.name;
      if (name && name !== selectedVa) {
        selectedVa = name;
        renderVaTable();
        renderGuards();
      }
    } else if (action === "reset-scenario") {
      resetScenario(el.dataset.id);
    } else if (action === "recreate-va") {
      recreateVa();
    }
  });

  async function recreateVa() {
    const r = await api("/api/admin/recreate-va", { method: "POST", body: { va_name: selectedVa } });
    if (r.ok && r.data?.ok) {
      toast(`已模拟记录重建：新 UID ${r.data.volume_attachment?.metadata?.uid}`, "warn", 7000);
    } else {
      toast(`UID 变更注入失败：${r.data?.error || r.status}`, "bad");
    }
    await poll();
  }

  $("#btn-reset").addEventListener("click", () => {
    const current = state?.current_scenario || config?.scenarios[0]?.id || "normal";
    resetScenario(current);
  });

  $("#mount-form").addEventListener("submit", async (e) => {
    e.preventDefault();
    const form = e.currentTarget;
    const node = $("#mount-node").value;
    const reason = $("#mount-reason").value.trim();
    const btn = form.querySelector('button[type="submit"]');
    btn.disabled = true;
    const r = await api("/api/mounts", {
      method: "POST",
      body: { node_name: node, reason, source: "operator-web" },
    });
    btn.disabled = false;
    if (r.ok && r.data?.ok) {
      const mr = r.data.mount_request;
      toast(`挂载申请 ${mr.metadata.name} 已提交（${node}）：当前状态「等待中」，清理旧记录后自动开始`, "ok", 6500);
      $("#mount-reason").value = "";
    } else {
      toast(`挂载申请提交失败：${r.data?.error || r.status}`, "bad");
    }
    await poll();
  });

  $("#fault-form").addEventListener("submit", async (e) => {
    e.preventDefault();
    const mode = $("#fault-mode").value;
    const btn = e.currentTarget.querySelector('button[type="submit"]');
    btn.disabled = true;
    const r = await api("/api/faults/csi", { method: "POST", body: { mode } });
    btn.disabled = false;
    if (r.ok && r.data?.ok) {
      toast(`CSI 故障模式已切换为 ${mode}`, mode === "none" ? "ok" : "warn");
    } else {
      toast(`故障注入失败：${r.data?.error || r.status}`, "bad");
    }
    await poll();
  });

  // ---------------------------------------------------------------- boot
  (async function boot() {
    await loadConfig();
    await poll();
    const interval = config?.poll_interval_ms || 1000;
    setInterval(() => { poll(); }, interval);
  })();
})();
