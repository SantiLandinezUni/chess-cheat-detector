// Export: the CSV (one row per player-game) built in the browser as a Blob, and the Export screen.
// FPR.csv.build(result) is pure (no DOM), so it is tested with node (tests/test_product_static.py).
// The arbiter report is the print stylesheet on the existing screens (css/app.css, @media print).
"use strict";

(function (FPR) {
  const FEATURES = ["move_time_cv", "share_moves_under_2s", "move_time_cv_low_clock"];

  /** A CSV cell: quoted when needed; text that a spreadsheet would run as a formula is prefixed with '. */
  function cell(v) {
    if (v === null || v === undefined) return "";
    if (typeof v === "number") return Number.isFinite(v) ? String(v) : "";
    if (typeof v === "boolean") return v ? "true" : "false";
    let s = String(v);
    if (/^[=+\-@\t\r]/.test(s)) s = "'" + s;
    return /[",\r\n]/.test(s) ? `"${s.replace(/"/g, '""')}"` : s;
  }

  function columns(result) {
    const cols = [
      ["data_source", () => (result.demo ? `${result.demo.source} demo` : "upload")],
      ["queue_rank", (g) => g.rank], ["game_index", (g) => g.index], ["game_ref", (g) => g.game_ref],
      ["event", (g) => g.headers.event], ["round", (g) => g.headers.round], ["date", (g) => g.headers.date],
      ["time_utc", (g) => g.headers.time], ["time_control", (g) => g.headers.time_control],
      ["time_class", (g) => g.headers.time_class], ["result", (g) => g.headers.result],
      ["termination", (g) => g.headers.termination], ["game_status", (g) => g.status],
      ["game_risk_score", (g) => g.risk_score], ["game_tier", (g) => g.tier],
      ["color", (g, p) => (p.color === "w" ? "white" : "black")], ["player_ref", (g, p) => p.player_ref],
    ];
    if (!result.pseudonymised) cols.push(["name", (g, p) => p.name]);
    cols.push(
      ["elo", (g, p) => p.elo], ["rating_band", (g, p) => p.band_label],
      ["risk_score", (g, p) => p.risk_score], ["tier", (g, p) => p.tier], ["confidence", (g, p) => p.confidence],
      ["n_moves", (g, p) => p.n_moves], ["n_timed_moves", (g, p) => p.n_timed_moves],
      ["n_low_clock_moves", (g, p) => p.n_low_clock_moves]);
    for (const f of FEATURES) {
      const term = (p) => (p.terms || []).find((t) => t.feature === f) || {};
      cols.push([f, (g, p) => term(p).value], [`${f}_band_median`, (g, p) => term(p).baseline_p50],
        [`${f}_z`, (g, p) => term(p).z], [`${f}_contribution`, (g, p) => term(p).contribution]);
    }
    cols.push(
      ["main_reason", (g, p) => (p.risk_score === null ? null : p.main_reason)],
      ["not_scored_reason", (g, p) => p.not_scored_label],
      ["first_ply_elevated", (g, p) => p.first_crossing_ply.elevated],
      ["first_ply_high_risk", (g, p) => p.first_crossing_ply.high_risk],
      ["player_flagged_in_upload", (g, p, x) => (x ? x.flagged : null)],
      ["player_repeated_flag", (g, p, x) => (x ? x.repeated : null)],
      ["elevated_threshold", () => result.thresholds.elevated], ["high_risk_threshold", () => result.thresholds.high_risk],
      ["rule_version", () => result.rule_version], ["baselines", () => `${result.baselines.file} (${result.baselines.months.join(", ")})`]);
    return cols;
  }

  FPR.csv = {
    /** CSV text (UTF-8 BOM, CRLF): one row per player-game, in review-queue order, white before black. */
    build(result, onlyFlagged) {
      const cols = columns(result);
      const players = new Map(result.players.map((x) => [x.player_ref, x]));
      const lines = [cols.map(([name]) => name).join(",")];
      for (const g of result.games) {
        if (onlyFlagged && g.tier !== "high_risk" && g.tier !== "elevated") continue;
        for (const p of [g.players.white, g.players.black]) {
          const x = players.get(p.player_ref);
          lines.push(cols.map(([, get]) => cell(get(g, p, x))).join(","));
        }
      }
      return "\uFEFF" + lines.join("\r\n") + "\r\n";
    },

    filename(result, onlyFlagged) {
      const slug = FPR.eventName(result).toLowerCase().replace(/[^a-z0-9]+/g, "-").replace(/^-|-$/g, "").slice(0, 40) || "event";
      return `fair-play-review_${slug}${onlyFlagged ? "_flagged" : ""}_${result.generated_at.slice(0, 10)}.csv`;
    },

    /** Build the CSV as a Blob and hand it to the browser as a download (nothing leaves the machine). */
    download(result, onlyFlagged) {
      const blob = new Blob([FPR.csv.build(result, onlyFlagged)], { type: "text/csv;charset=utf-8" });
      const url = URL.createObjectURL(blob);
      const a = document.createElement("a");
      a.href = url;
      a.download = FPR.csv.filename(result, onlyFlagged);
      document.body.appendChild(a);
      a.click();
      a.remove();
      setTimeout(() => URL.revokeObjectURL(url), 1000);
    },
    cell,
  };

  // ---------- Export screen ----------
  FPR.views = FPR.views || {};
  FPR.views.export = function renderExport(main) {
    const { el } = FPR;
    const r = FPR.state.result;
    const s = r.summary;
    const flagged = s.tiers_games.high_risk + s.tiers_games.elevated;
    const cols = columns(r).map(([name]) => name);
    FPR.add(main,
      el("div", { class: "page-head" },
        el("div", {}, el("h1", {}, "Export"),
          el("p", { class: "sub" }, "Everything is built in this browser from the results in memory: nothing is sent or stored."),
          FPR.demoSource(r) ? el("p", { class: "sub" }, FPR.sourceTag(r), " ", FPR.demoSource(r).label,
            ". The CSV says so in its data_source column.") : null)),
      el("div", { class: "grid grid-2" },
        el("section", { class: "card", "aria-labelledby": "csv-title" },
          el("div", { class: "card-head" }, el("h2", { id: "csv-title" }, "CSV for a spreadsheet")),
          el("p", {}, `One row per player-game: ${FPR.int(s.player_games)} rows for ${FPR.int(s.games)} games, in review-queue order. `
            + (r.pseudonymised ? "Players appear as references only, as in this upload." : "Includes the player names from the file.")),
          el("div", { class: "btn-row btn-row-spaced" },
            el("button", { class: "btn btn-primary", type: "button", onclick: () => FPR.csv.download(r, false) }, "Download CSV (all games)"),
            el("button", { class: "btn", type: "button", disabled: flagged === 0, onclick: () => FPR.csv.download(r, true) },
              `Flagged games only (${FPR.int(flagged)})`)),
          el("details", { class: "table-view" }, el("summary", {}, `${cols.length} columns`),
            el("p", { class: "small muted" }, cols.join(", ")))),
        el("section", { class: "card", "aria-labelledby": "report-title" },
          el("div", { class: "card-head" }, el("h2", { id: "report-title" }, "Arbiter report (print or PDF)")),
          el("p", {}, "Every screen prints as a clean report: header with the event, thresholds and the decision-support note; "
            + "no menus or filters. Use Print on a screen, or Cmd+P, and choose \"Save as PDF\"."),
          el("ul", { class: "warn-list" },
            el("li", {}, el("a", { href: "#/overview" }, "Overview"), ": tiles, charts, reasons not scored"),
            el("li", {}, el("a", { href: "#/queue" }, "Review queue"), ": the filtered list, every row (set Tier to \"Flagged\" for a short report)"),
            el("li", {}, "A game: timeline, terms, moves; a player: all their games")),
          el("div", { class: "btn-row btn-row-spaced" },
            el("a", { class: "btn", href: "#/queue", onclick: () => { FPR.state.filters.tier = "flagged"; } }, "Review queue, flagged only")))));
  };
})(window.FPR);
