// Optional browser-DOM smoke test for app/static/app.js (no real browser needed;
// uses jsdom). It drives the same click-through a human would:
//   initial render -> normal inspection -> cleanup -> Pod Running
//   -> race scenario -> inspection blocked by mount_in_progress -> record kept
//
// Setup (one-time):
//   npm install            # installs jsdom from package.json (devDependency)
// Start the stack first, e.g.  docker compose up --build  (web on :8000)
// or  WEB_PORT=8000 K8S_PORT=8080 CSI_PORT=8081 bash scripts/run_local.sh
// Then:
//   node scripts/ui_smoke.mjs                 # defaults to http://127.0.0.1:8000
//   UI_BASE=http://127.0.0.1:18000 node scripts/ui_smoke.mjs
import { JSDOM, VirtualConsole } from "jsdom";

const BASE = process.env.UI_BASE || "http://127.0.0.1:8000";
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

const results = [];
function check(name, cond, detail = "") {
  results.push({ name, ok: !!cond, detail });
  console.log(`[${cond ? "PASS" : "FAIL"}] ${name}${cond ? "" : ` — ${detail}`}`);
}

async function waitFor(fn, { timeout = 15000, label = "condition", interval = 150 } = {}) {
  const deadline = Date.now() + timeout;
  let last;
  while (Date.now() < deadline) {
    try { last = fn(); } catch (e) { last = e; }
    if (last) return last;
    await sleep(interval);
  }
  throw new Error(`timeout waiting for ${label}; last=${String(last)}`);
}

const vc = new VirtualConsole();
const pageErrors = [];
vc.on("jsdomError", (e) => pageErrors.push(String(e?.stack || e)));
vc.on("error", (...a) => pageErrors.push(a.map(String).join(" ")));

const [html, appJs, cfg] = await Promise.all([
  (await fetch(`${BASE}/`)).text(),
  (await fetch(`${BASE}/static/app.js`)).text(),
  (await (await fetch(`${BASE}/api/config`)).json()),
]);

const dom = new JSDOM(html, {
  url: `${BASE}/`,
  runScripts: "outside-only",
  pretendToBeVisual: true,
  virtualConsole: vc,
});
const { window } = dom;
// The page's app.js uses the global fetch; point jsdom's window at Node's.
window.fetch = (input, init) => globalThis.fetch(new URL(String(input), BASE), init);
window.confirm = () => true;
window.alert = (msg) => console.log("ALERT:", msg);

window.eval(appJs);

try {
  await waitFor(() => window.document.querySelectorAll("#scenario-buttons .scenario-btn").length === 4,
    { label: "4 scenario buttons" });
  check("renders 4 scenario cards",
    window.document.querySelectorAll("#scenario-buttons .scenario-btn").length === 4);

  await waitFor(() => window.document.querySelectorAll(".va-row").length >= 1, { label: "VA rows" });
  const selectedRow = window.document.querySelector(".va-row.selected");
  check("default selects the stale old VA row",
    selectedRow?.dataset.name === cfg.default_va,
    `selected=${selectedRow?.dataset.name} expected=${cfg.default_va}`);

  await waitFor(() => (window.document.querySelector("#pod-badge")?.textContent || "").includes("Pending"),
    { label: "pod Pending badge" });
  check("pod card shows Pending/stuck state",
    window.document.querySelector("#pod-badge").textContent.includes("Pending"));
  check("CSI card shows detached state",
    (window.document.querySelector("#csi-badge")?.textContent || "").includes("脱挂"));
  check("health badges all up",
    [...window.document.querySelectorAll(".health-item")].every((el) => el.classList.contains("up")));
  check("live guards render 3 items",
    window.document.querySelectorAll("#guard-live .guard-item").length === 3);
  check("guide panel renders active scenario steps",
    window.document.querySelectorAll("#guide-body ol li").length >= 3);

  // ---- normal click-through ----------------------------------------------
  window.document.querySelector("#btn-inspect").click();
  await waitFor(() => window.document.querySelector(".verdict.clear"),
    { timeout: 10000, label: "clear verdict" });
  check("UI shows clearable verdict after inspection",
    window.document.querySelector(".verdict.clear")?.textContent.includes("可以安全清理"));
  check("clear verdict lists 4 checks",
    window.document.querySelectorAll(".verdict.clear .check-list li").length === 4);

  const cleanupBtn = window.document.querySelector('[data-action="cleanup"]');
  check("cleanup button present", !!cleanupBtn);
  cleanupBtn.click();

  await waitFor(() => (window.document.querySelector("#pod-badge")?.textContent || "").includes("Running"),
    { timeout: 25000, label: "pod Running badge" });
  check("after cleanup UI shows Pod Running",
    window.document.querySelector("#pod-badge").textContent.includes("Running"));
  await sleep(500);
  check("event stream includes MountedVolume",
    window.document.querySelector("#event-list")?.textContent.includes("MountedVolume"));
  check("mount list shows a Succeeded request",
    window.document.querySelector("#mount-list")?.textContent.includes("挂载成功"));

  // ---- race during inspection --------------------------------------------
  window.document.querySelector('[data-id="race"]').click();
  await waitFor(() => window.document.querySelector('.scenario-btn.active[data-id="race"]'),
    { label: "race active" });
  await waitFor(() => (window.document.querySelector("#pod-badge")?.textContent || "").includes("Pending"),
    { label: "race seed Pending" });

  window.document.querySelector("#btn-inspect").click();
  await waitFor(() => window.document.querySelector(".verdict.blocked"),
    { timeout: 12000, label: "blocked verdict in race" });
  const blockedText = window.document.querySelector(".verdict.blocked")?.textContent || "";
  check("race UI blocks with mount-in-progress guidance",
    blockedText.includes("同一卷已有挂载正在进行") && blockedText.includes("已保留记录"));
  check("blocked report offers no cleanup button",
    window.document.querySelector('.verdict.blocked [data-action="cleanup"]') === null);

  await sleep(300);
  const tableText = window.document.querySelector("#va-table-wrap")?.textContent || "";
  check("old VolumeAttachment row remains after race",
    tableText.includes(cfg.default_va.slice(0, 24)));

  check("no uncaught page errors during smoke", pageErrors.length === 0,
    pageErrors.slice(0, 3).join(" | "));
} catch (err) {
  check("smoke harness did not throw", false, err.stack || String(err));
  console.log("PAGE ERRORS:", pageErrors.slice(0, 5));
  console.log("BODY SNAPSHOT:\n", window.document.body.innerText.slice(0, 1500));
} finally {
  const failed = results.filter((r) => !r.ok);
  console.log(`\n==== ui smoke: ${results.length - failed.length}/${results.length} passed ====`);
  dom.window.close();
  process.exit(failed.length ? 1 : 0);
}
