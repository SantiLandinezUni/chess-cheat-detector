// Renders every Fair-Play Review screen in jsdom (no browser needed) and reports problems as JSON.
// Used by tests/test_product_ui.py; needs node >= 18 and jsdom (found through NODE_PATH or a local node_modules).
//
//   node tests/ui/render_screens.js <static dir> <health.json> <label>=<response.json> [...]
//
// For each response: a fresh page load (no results), then the upload flow answered with the saved response, then
// every route: upload, overview, queue, players, export, method, every game and every player. Chart.js is replaced
// by a stub that runs the tooltip callbacks and drawing plugins against a recording canvas context.
// Output: { sessions: [{ label, screens, errors, bad_text, checks }] }. bad_text lists screens whose text or
// attributes contain "null", "undefined" or "NaN" (a value rendered as text by mistake).
"use strict";
const fs = require("fs");
const path = require("path");
const { JSDOM } = require("jsdom");

const [STATIC, HEALTH, ...pairs] = process.argv.slice(2);
const SCRIPTS = ["js/util.js", "js/api.js", "js/charts.js", "js/views/upload.js", "js/views/overview.js",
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

async function session(label, responseText, health) {
  const result = JSON.parse(responseText);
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
  w.fetch = async (url) => ({ ok: true, status: 200,
    json: async () => JSON.parse(url.endsWith("/health") ? health : responseText) });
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
  await visit("#/method", "method before upload");
  checks.method_before_upload_h1 = (main().querySelector("h1") || {}).textContent || null;
  await visit("#/queue", "guarded queue");

  // 2. upload flow (the saved response stands in for the server)
  await visit("#/upload");
  const loadDemo = [...main().querySelectorAll("button")].find((b) => b.textContent === "Load demo event");
  loadDemo.click();
  for (let i = 0; i < 10 && w.location.hash !== "#/overview"; i++) await wait();
  checks.after_upload = w.location.hash;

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
  const queueRow = () => main().querySelector(".queue-table tbody tr");
  await visit("#/queue");
  checks.queue_side_tags = main().querySelectorAll(".side-tag").length;
  checks.queue_rows = main().querySelectorAll(".queue-table tbody tr").length;
  checks.queue_first_row = queueRow() ? queueRow().textContent.slice(0, 160) : null;
  checks.queue_meter_fill_widths = [...main().querySelectorAll(".meter-fill")].slice(0, 3).map((f) => f.style.width);

  let gameFailures = 0;
  for (const g of result.games) if (!(await visit(`#/game/${g.game_ref}`, `game ${g.index}`))) gameFailures++;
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

(async () => {
  const health = fs.readFileSync(HEALTH, "utf8");
  const sessions = [];
  for (const pair of pairs) {
    const [label, file] = pair.split("=");
    sessions.push(await session(label, fs.readFileSync(file, "utf8"), health));
  }
  process.stdout.write(JSON.stringify({ sessions }));
})().catch((e) => { process.stderr.write(String(e.stack)); process.exit(1); });
