// Router and shell: hash routes, nav state, the event bar. Results stay in FPR.state (this tab's memory).
// Routes: #/upload, #/overview, #/queue, #/game/<game_ref>, #/players, #/player/<player_ref>, #/export, #/method.
// Printing any screen gives the arbiter report: css/app.css @media print plus the print-only header below.
"use strict";

(function (FPR) {
  const { el } = FPR;
  const NEEDS_RESULT = new Set(["overview", "queue", "game", "players", "player", "export"]);

  function parse(hash) {
    const parts = (hash || "").replace(/^#\/?/, "").split("/").filter(Boolean).map(decodeURIComponent);
    const name = parts[0] || "upload";
    if ((name === "game" || name === "player") && parts[1]) return { name, params: { ref: parts[1] } };
    if (FPR.views[name]) return { name, params: {} };
    return { name: "upload", params: {} };
  }

  function updateNav(name) {
    const has = !!FPR.state.result;
    for (const a of document.querySelectorAll("#nav a")) {
      const current = a.dataset.route === name || (name === "game" && a.dataset.route === "queue")
        || (name === "player" && a.dataset.route === "players");
      if (current) a.setAttribute("aria-current", "page");
      else a.removeAttribute("aria-current");
      const disabled = a.hasAttribute("data-needs-result") && !has;
      a.classList.toggle("is-disabled", disabled);
      if (disabled) a.setAttribute("aria-disabled", "true");
      else a.removeAttribute("aria-disabled");
    }
  }

  function updateEventBar() {
    const bar = document.getElementById("event-bar");
    const r = FPR.state.result;
    FPR.clear(bar);
    if (!r) { bar.hidden = true; return; }
    const s = r.summary;
    bar.hidden = false;
    FPR.add(bar, el("div", { class: "wrap event-bar-inner" },
      el("span", { class: "event-name" }, el("strong", {}, FPR.eventName(r)), FPR.afterName(r),
        FPR.eventNote(r) ? el("span", { class: "muted" }, ` · ${FPR.eventNote(r)}`) : null),
      FPR.state.source && FPR.state.source.name !== FPR.eventName(r) ? el("span", {}, FPR.state.source.name) : null,
      el("span", {}, `${FPR.int(s.games)} games, ${FPR.int(s.games_scored)} scored`),
      el("span", {}, r.pseudonymised ? "Names hidden" : "Names shown"),
      el("span", {}, `Thresholds: elevated ${FPR.score(r.thresholds.elevated)}, high risk ${FPR.score(r.thresholds.high_risk)}`
        + (customThresholds(r) ? " (custom)" : "")),
      el("a", { href: "#/export" }, "Export"),
      el("a", { href: "#/upload" }, "New upload")));
  }

  function customThresholds(r) {
    const d = FPR.state.health ? FPR.state.health.thresholds : null;
    return !!d && (d.elevated !== r.thresholds.elevated || d.high_risk !== r.thresholds.high_risk);
  }

  /** Re-score the current upload with other thresholds (threshold explorer's Apply), then redraw this screen. */
  FPR.rescore = async function rescore(thresholds) {
    const src = FPR.state.source;
    if (!src) throw new Error("Nothing to re-score: upload a file or load the demo event first.");
    const result = src.kind === "demo" ? await FPR.api.demo(thresholds)
      : await FPR.api.scoreFile(src.file, src.showNames, thresholds);
    FPR.state.result = result;
    FPR.state.explore = { ...result.thresholds };
    render();
  };

  /** Header of the printed arbiter report (hidden on screen). */
  function printHeader() {
    const r = FPR.state.result;
    const h = FPR.state.health;
    const product = h ? h.product.name : "Fair-Play Review";
    return el("div", { class: "print-only print-header" },
      el("div", { class: "print-title" }, `${product}: arbiter report`),
      r ? el("div", {}, `${FPR.eventName(r)}${FPR.eventNote(r) ? ` (${FPR.eventNote(r)})` : ""} · ${FPR.int(r.summary.games)} games · scored ${r.generated_at.replace("T", " ").replace("Z", " UTC")}`
        + ` · thresholds: elevated ${FPR.score(r.thresholds.elevated)}, high risk ${FPR.score(r.thresholds.high_risk)}`
        + ` · rule ${r.rule_version}, baselines ${r.baselines.months.join(", ")}` + (r.pseudonymised ? " · names hidden" : "")) : null,
      r && FPR.demoSource(r) ? el("div", { class: "print-source" }, FPR.demoSource(r).label) : null,
      el("div", { class: "print-note" }, "Decision support only: a high score is a reason to review a game, never proof that a "
        + "player cheated. The arbiter decides (GDPR Art. 22)."));
  }

  function render() {
    const { name, params } = parse(location.hash);
    const main = document.getElementById("main");
    FPR.destroyCharts();
    FPR.clear(main);
    updateNav(name);
    updateEventBar();
    if (NEEDS_RESULT.has(name) && !FPR.state.result) {
      updateNav("upload");
      FPR.views.upload(main, { notice: "Upload a PGN file or load the demo event first. Results are kept only in this "
        + "browser tab, so a reload starts over." });
    } else {
      FPR.add(main, printHeader());
      FPR.views[name](main, params);
    }
    document.title = `${titleOf(name)} · ${FPR.state.health ? FPR.state.health.product.name : "Fair-Play Review"}`;
    window.scrollTo(0, 0);
    main.focus({ preventScroll: true });
  }

  function titleOf(name) {
    return { upload: "Upload", overview: "Overview", queue: "Review queue", game: "Game", players: "Players",
      player: "Player", export: "Export", method: "How scores work" }[name] || "Upload";
  }

  async function init() {
    if (window.Chart) {
      Chart.defaults.font.family = getComputedStyle(document.documentElement).getPropertyValue("--font").trim();
      Chart.defaults.font.size = 12;
    }
    try {
      FPR.state.health = await FPR.api.health();
      document.getElementById("brand-name").textContent = FPR.state.health.product.name;
      document.getElementById("brand-tagline").textContent = FPR.state.health.product.tagline;
      document.getElementById("footer").textContent = `Decision support for arbiters: a high score is a reason to review a `
        + `game, never proof that a player cheated. Rule ${FPR.state.health.rule_version}, Lichess baselines `
        + `${FPR.state.health.baselines.months.join(", ")}, timing features only.`;
    } catch (e) {
      FPR.state.health = null;  // the upload screen still works with default limits
    }
    window.addEventListener("hashchange", render);
    render();
  }

  // printed charts: resize to the paper width before printing and back afterwards
  window.addEventListener("beforeprint", () => { for (const c of FPR.state.charts) c.resize(); });
  window.addEventListener("afterprint", () => { for (const c of FPR.state.charts) c.resize(); });

  // re-render charts when the colour scheme changes (light/dark steps differ)
  if (window.matchMedia) {
    window.matchMedia("(prefers-color-scheme: dark)").addEventListener("change", () => render());
  }

  document.addEventListener("DOMContentLoaded", init);
})(window.FPR);
