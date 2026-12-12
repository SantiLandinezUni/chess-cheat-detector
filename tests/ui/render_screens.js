// Renders every Fair-Play Review screen in jsdom (no browser needed) and reports problems as JSON.
// Used by tests/test_product_ui.py; needs node >= 18 and jsdom (found through NODE_PATH or a local node_modules).
//
//   node tests/ui/render_screens.js <static dir> <health.json> <label>=<response.json> [...]
//
// For each response: a fresh page load (no results), then the upload flow answered with the saved response, then
// every route: upload, overview, queue, players, export, method, every game and every player. Chart.js is replaced
// by a stub that runs the tooltip callbacks and drawing plugins against a recording canvas context.
// Labels starting with "fixture" upload event.pgn through the file input; the others use "Load demo event".
// A last session ("demo-missing") answers the demo request with the server's 404 and checks the message.
// Output: { sessions: [{ label, screens, errors, bad_text, checks }] }. bad_text lists screens whose text or
// attributes contain "null", "undefined" or "NaN" (a value rendered as text by mistake).
"use strict";
const fs = require("fs");
const path = require("path");
const { JSDOM } = require("jsdom");

const [STATIC, HEALTH, ...pairs] = process.argv.slice(2);
const SCRIPTS = ["js/util.js", "js/api.js", "js/charts.js", "js/tiers.js", "js/views/upload.js", "js/views/overview.js",
  "js/views/queue.js", "js/views/game.js", "js/views/players.js", "js/views/method.js", "js/export.js", "js/app.js"];
const BAD = /\b(null|undefined|NaN)\b/;
const AREA = { left: 50, right: 450, top: 34, bottom: 250 };

const wait = () => new Promise((r) => setTimeout(r, 0));

function badSpots(w) {
  const doc = w.document;
  const spots = [];
  // each text node on its own: textContent joins neighbours without spaces ("null" + "Upload" = "nullUpload")
  const walker = doc.createTreeWalker(doc.body, w.NodeFilter.SHOW_TEXT);
  for (let n = walker.nextNode(); n; n = walker.nextNode()) {
    if (BAD.test(n.nodeValue)) {
      const where = n.parentNode ? n.parentNode.tagName.toLowerCase() + (n.parentNode.id ? `#${n.parentNode.id}` : "") : "?";
      spots.push(`text in <${where}>: "${n.nodeValue.trim().slice(0, 80)}"`);
    }
  }
  for (const node of doc.body.querySelectorAll("*")) {
    for (const a of node.attributes) {
      if (BAD.test(a.value)) spots.push(`<${node.tagName.toLowerCase()} ${a.name}="${a.value.slice(0, 80)}">`);
    }
  }
  return spots;
}

/** Recording 2D context: every method is a no-op except measureText and fillText. */
function recordingContext(drawn) {
  const state = {};
  return new Proxy(state, {
    get(target, key) {
      if (key === "measureText") return (s) => ({ width: 6 * String(s).length });
      if (key === "fillText") return (s, x, y) => drawn.push({ s: String(s), x, y });
      return key in target ? target[key] : () => {};
    },
    set(target, key, value) { target[key] = value; return true; },
  });
}

function exerciseChart(config, problems) {
  const drawn = [];
  try {
    const ds = config.data.datasets[0];
    const cb = (config.options.plugins.tooltip || {}).callbacks || {};
    if (ds.data.length) {
      const raw = ds.data[0];
      const item = { raw, label: (config.data.labels || [])[0], dataIndex: 0, dataset: ds, parsed: raw };
      if (cb.title) cb.title([item]);
      if (cb.label) cb.label(item);
    }
    const n = Math.max(1, (config.data.labels || ds.data).length);
    const step = (AREA.right - AREA.left) / n;
    const scale = { getPixelForValue: (v) => AREA.left + (v + 0.5) * step, ...AREA };
    const chart = { ctx: recordingContext(drawn), chartArea: AREA, scales: { x: scale, y: scale }, data: config.data,
      tooltip: { getActiveElements: () => [{ element: { x: AREA.left + 10 } }] },
      getDatasetMeta: () => ({ data: ds.data.map((_, i) => ({ x: AREA.left + i, y: AREA.top + i })) }) };
    for (const p of config.plugins || []) {
      if (p.beforeDatasetsDraw) p.beforeDatasetsDraw(chart);
      if (p.afterDatasetsDraw) p.afterDatasetsDraw(chart);
    }
  } catch (e) {
    problems.push(`chart ${config.type}: ${e.stack}`);
  }
  return drawn;
}

async function session(label, responseText, healthText) {
  const result = JSON.parse(responseText);
  // the health a machine would report for this demo: synthetic when only the synthetic file exists
  const health = JSON.stringify({ ...JSON.parse(healthText),
    ...(result.demo ? { demo_available: true, demo_source: result.demo.source } : {}) });
  const html = fs.readFileSync(path.join(STATIC, "index.html"), "utf8").replace(/<script[^>]*><\/script>/g, "");
  const dom = new JSDOM(html, { url: "http://127.0.0.1:8000/", runScripts: "outside-only", pretendToBeVisual: true });
  const w = dom.window;
  const doc = w.document;
  const errors = [];
  const badText = [];
  const checks = {};
  let screens = 0;
  w.addEventListener("error", (e) => errors.push(String((e.error && e.error.stack) || e.message)));
  w.console.error = (...a) => errors.push(a.join(" "));
  const charts = [];
  w.Chart = class {
    constructor(canvas, config) { this.config = config; this.drawn = exerciseChart(config, errors); charts.push(this); }
    destroy() { this.destroyed = true; }
    resize() {}
  };
  w.Chart.defaults = { font: {} };
  w.scrollTo = () => {};
  w.print = () => { w.dispatchEvent(new w.Event("beforeprint")); w.dispatchEvent(new w.Event("afterprint")); };
  w.matchMedia = () => ({ matches: false, addEventListener() {} });
  w.URL.createObjectURL = () => "blob:local";
  w.URL.revokeObjectURL = () => {};
  w.HTMLAnchorElement.prototype.click = function () {};  // downloads: jsdom cannot navigate to blob: URLs
  const requests = [];
  w.fetch = async (url, opts) => {
    if (opts && opts.body) requests.push({ url, form: Object.fromEntries([...opts.body.entries()].map(([k, v]) => [k, typeof v === "string" ? v : "<file>"])) });
    return { ok: true, status: 200, json: async () => JSON.parse(url.endsWith("/health") ? health : responseText) };
  };
  for (const f of SCRIPTS) w.eval(fs.readFileSync(path.join(STATIC, f), "utf8"));
  doc.dispatchEvent(new w.Event("DOMContentLoaded"));
  for (let i = 0; i < 5; i++) await wait();

  const main = () => doc.getElementById("main");
  async function visit(hash, name) {
    const before = errors.length;
    if (w.location.hash !== hash) {
      w.location.hash = hash;
      for (let i = 0; i < 3; i++) await wait();
    }
    screens++;
    for (const spot of badSpots(w)) badText.push(`${name || hash}: ${spot}`);
    if (!main().querySelector("h1") && !main().querySelector("p")) errors.push(`${hash}: empty screen`);
    return errors.length === before;
  }

  // 1. fresh load, no results yet: the upload screen, and "How scores work" is enabled and renders
  await visit("", "fresh upload");
  const methodLink = doc.querySelector('#nav a[data-route="method"]');
  checks.method_link_enabled_before_upload = !!methodLink && !methodLink.classList.contains("is-disabled")
    && !methodLink.hasAttribute("aria-disabled");
  checks.disabled_links_before_upload = doc.querySelectorAll("#nav a.is-disabled").length;
  checks.upload_hint = (main().querySelector(".upload-hint") || {}).textContent || null;
  checks.upload_demo_source_note = (main().querySelector(".demo-source") || {}).textContent || null;
  await visit("#/method", "method before upload");
  checks.method_before_upload_h1 = (main().querySelector("h1") || {}).textContent || null;
  await visit("#/queue", "guarded queue");

  // 2. upload flow (the saved response stands in for the server)
  await visit("#/upload");
  if (label.startsWith("fixture")) {
    const input = main().querySelector("#pgn-file");
    Object.defineProperty(input, "files", { value: [new w.File(["[Event \"x\"]"], "event.pgn")] });
    input.dispatchEvent(new w.Event("change"));
    [...main().querySelectorAll("button")].find((b) => b.textContent === "Score this file").click();
  } else {
    [...main().querySelectorAll("button")].find((b) => b.textContent === "Load demo event").click();
  }
  for (let i = 0; i < 10 && w.location.hash !== "#/overview"; i++) await wait();
  checks.after_upload = w.location.hash;
  for (let i = 0; i < 3; i++) await wait();                // the overview renders on hashchange
  // which demo was loaded, wherever the event name appears
  const tagText = (root, sel) => { const t = root.querySelector(sel); return t ? t.textContent : null; };
  checks.source_overview_h1 = tagText(main(), "h1 .source-tag");
  checks.source_overview_note = tagText(main(), ".source-note");
  checks.source_event_bar = tagText(doc.getElementById("event-bar"), ".source-tag");
  checks.source_print = tagText(main(), ".print-source");
  checks.source_tag_title = (main().querySelector("h1 .source-tag") || { getAttribute: () => null }).getAttribute("title");
  await visit(`#/game/${result.games[0].game_ref}`, "first game");
  checks.source_game_h1 = tagText(main(), "h1 .source-tag");
  await visit("#/export");
  checks.source_export = tagText(main(), ".page-head .source-tag");
  await visit("#/overview");

  // 3. every screen
  for (const route of ["#/overview", "#/queue", "#/players", "#/export", "#/method", "#/upload"]) await visit(route);
  await visit("#/overview");
  const overviewHist = charts.filter((c) => !c.destroyed && c.config.type === "bar")[0];
  if (overviewHist) {
    const bins = overviewHist.config.data.labels.length;
    checks.histogram_bins = bins;
    checks.histogram_axis_max = w.FPR.histogramMax ? w.FPR.histogramMax(result.summary.score_histogram, result.thresholds) : null;
    checks.histogram_labels = overviewHist.drawn.map((d) => ({ s: d.s, x: d.x, y: d.y }));
    checks.histogram_labels_inside_plot = overviewHist.drawn.every((d) => d.x >= AREA.left);
  }
  // event title, expected by chance, threshold explorer
  const F = w.FPR;
  const ref = JSON.parse(health).reference_shares;
  checks.overview_h1 = main().querySelector("h1").textContent;
  checks.overview_sub = main().querySelector(".page-head .sub").textContent;
  checks.event_bar = doc.getElementById("event-bar").textContent;
  checks.tile_expected = [...main().querySelectorAll(".tile .expected")].map((e) => [e.dataset.tier, e.textContent]);
  checks.reference_line = (main().querySelector(".reference-line") || {}).textContent || null;
  checks.observed_at_configured = F.tiers.observed(result, result.thresholds.elevated, result.thresholds.high_risk);
  checks.js_expected = {};
  checks.js_observed = {};
  for (const t of [0.3, 0.5, 0.75, 1.0, 1.25, 0.77]) {
    checks.js_expected[t.toFixed(2)] = F.tiers.expectedAtOrAbove(result, ref, t).value;
    checks.js_observed[t.toFixed(2)] = F.tiers.atOrAbove(result, t);
  }
  checks.mix_text = F.tiers.mixText(result, ref);
  const panel = () => main().querySelector("#explore-overview");
  const sliderSet = (id, v) => { const el = main().querySelector(id); el.value = String(v); el.dispatchEvent(new w.Event("input")); };
  const explore = () => ({ summary: panel().querySelector(".explore-summary").textContent,
    rows: [...panel().querySelectorAll("tbody tr")].map((tr) => [...tr.children].map((td) => td.textContent)),
    high: main().querySelector("#explore-overview-high").value, elevated: main().querySelector("#explore-overview-elevated").value });
  checks.explore_default = explore();
  sliderSet("#explore-overview-elevated", 0.3);
  sliderSet("#explore-overview-high", 0.5);
  checks.explore_moved = explore();
  checks.explore_moved_state = { ...F.state.explore };
  checks.event_bar_after_move = doc.getElementById("event-bar").textContent;
  checks.queue_tier_unchanged = result.games.filter((g) => g.tier === "high_risk").length;
  [...panel().querySelectorAll("button")].find((b) => b.textContent === "Reset to defaults").click();
  checks.explore_reset = explore();
  sliderSet("#explore-overview-high", 1.25);
  const before = requests.length;
  [...panel().querySelectorAll("button")].find((b) => b.textContent === "Apply to all screens").click();
  for (let i = 0; i < 10; i++) await wait();
  checks.apply_request = requests.length > before ? requests[requests.length - 1] : null;
  F.state.explore = null;
  screens++;
  for (const spot of badSpots(w)) badText.push(`explorer: ${spot}`);

  const queueRow = () => main().querySelector(".queue-table tbody tr");
  await visit("#/queue");
  checks.queue_side_tags = main().querySelectorAll(".side-tag").length;
  checks.queue_rows = main().querySelectorAll(".queue-table tbody tr").length;
  checks.queue_first_row = queueRow() ? queueRow().textContent.slice(0, 160) : null;
  checks.queue_meter_fill_widths = [...main().querySelectorAll(".meter-fill")].slice(0, 3).map((f) => f.style.width);
  checks.queue_explorer = !!main().querySelector("details.explore-toggle #explore-queue");

  let gameFailures = 0;
  let nextChecks = 0, nextLines = 0, resultLines = 0, metaWithResult = 0;
  for (const g of result.games) {
    if (!(await visit(`#/game/${g.game_ref}`, `game ${g.index}`))) gameFailures++;
    nextChecks += main().querySelectorAll(".next-checks").length;
    nextLines += main().querySelectorAll(".next-checks li").length;
    const rl = main().querySelector(".result-line");
    if (rl) resultLines++;
    if (g.index === result.games[0].index) checks.first_game_result_line = rl ? rl.textContent : null;
    if ([...main().querySelectorAll(".meta span")].some((x) => /^Result\b|^(Normal|Time forfeit|Abandoned|Rules infraction)$/.test(x.textContent))) metaWithResult++;
  }
  checks.next_check_boxes = nextChecks;
  checks.next_check_lines = nextLines;
  checks.result_lines = resultLines;
  checks.meta_with_result = metaWithResult;
  const flaggedPg = [];
  for (const g of result.games) for (const p of [g.players.white, g.players.black]) {
    if (p.tier === "high_risk" || p.tier === "elevated") flaggedPg.push(p.terms.filter((t) => t.contribution > 0).length);
  }
  checks.expected_next_check_boxes = flaggedPg.filter((n) => n > 0).length;
  checks.expected_next_check_lines = flaggedPg.reduce((a, n) => a + n, 0);
  checks.games_rendered = result.games.length;
  checks.game_failures = gameFailures;
  let playerFailures = 0;
  for (const p of result.players) if (!(await visit(`#/player/${p.player_ref}`, `player ${p.player_ref.slice(0, 6)}`))) playerFailures++;
  checks.players_rendered = result.players.length;
  checks.player_failures = playerFailures;
  await visit("#/game/not-a-game", "unknown game");

  dom.window.close();
  return { label, screens, errors, bad_text: badText, checks };
}

/** The demo file is missing on this machine: health says so, and the demo request gets the server's 404. */
async function demoMissing(health) {
  const h = JSON.parse(health);
  h.demo_available = false;
  const html = fs.readFileSync(path.join(STATIC, "index.html"), "utf8").replace(/<script[^>]*><\/script>/g, "");
  const dom = new JSDOM(html, { url: "http://127.0.0.1:8000/", runScripts: "outside-only", pretendToBeVisual: true });
  const w = dom.window;
  const errors = [];
  w.addEventListener("error", (e) => errors.push(String((e.error && e.error.stack) || e.message)));
  w.console.error = (...a) => errors.push(a.join(" "));
  w.Chart = class { destroy() {} resize() {} };
  w.Chart.defaults = { font: {} };
  w.scrollTo = () => {};
  w.matchMedia = () => ({ matches: false, addEventListener() {} });
  w.Element.prototype.scrollIntoView = function () {};
  w.fetch = async (url) => (url.endsWith("/health")
    ? { ok: true, status: 200, json: async () => h }
    : { ok: false, status: 404, json: async () => ({ detail: { message: "demo file data/demo/demo_event.pgn not found.",
      fetch: "scp rust:chess-cheat-detector/data/demo/demo_event.pgn data/demo/" } }) });
  for (const f of SCRIPTS) w.eval(fs.readFileSync(path.join(STATIC, f), "utf8"));
  w.document.dispatchEvent(new w.Event("DOMContentLoaded"));
  for (let i = 0; i < 5; i++) await wait();
  const main = w.document.getElementById("main");
  const checks = { note_before_click: (main.querySelector(".demo-missing") || {}).textContent || null };
  [...main.querySelectorAll("button")].find((b) => b.textContent === "Load demo event").click();
  for (let i = 0; i < 10; i++) await wait();
  const status = main.querySelector(".status");
  checks.status = status.textContent;
  checks.status_role = status.getAttribute("role");
  checks.status_is_error = status.classList.contains("is-error");
  checks.hash = w.location.hash;
  const bad = badSpots(w);
  dom.window.close();
  return { label: "demo-missing", screens: 1, errors, bad_text: bad, checks };
}

(async () => {
  const health = fs.readFileSync(HEALTH, "utf8");
  const sessions = [];
  for (const pair of pairs) {
    const [label, file] = pair.split("=");
    sessions.push(await session(label, fs.readFileSync(file, "utf8"), health));
  }
  sessions.push(await demoMissing(health));
  process.stdout.write(JSON.stringify({ sessions }));
})().catch((e) => { process.stderr.write(String(e.stack)); process.exit(1); });
