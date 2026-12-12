// Screen 3: Review queue. Ranked games (highest risk first) with tier badge, score, confidence, the player
// concerned, time class and main reason; filters by time class and tier, and a player search.
"use strict";

(function (FPR) {
  const { el } = FPR;
  const TIER_FILTERS = [["all", "All tiers"], ["flagged", "Flagged (high risk + elevated)"], ["high_risk", "High risk"],
    ["elevated", "Elevated"], ["normal", "Normal"], ["not_scored", "Not scored"]];

  function matches(game, f) {
    if (f.timeClass !== "all" && (game.headers.time_class || "unknown") !== f.timeClass) return false;
    if (f.tier === "flagged" && game.tier !== "high_risk" && game.tier !== "elevated") return false;
    if (f.tier !== "all" && f.tier !== "flagged" && game.tier !== f.tier) return false;
    const q = f.search.trim().toLowerCase();
    if (q) {
      const hit = [game.players.white, game.players.black].some((p) =>
        (p.name && p.name.toLowerCase().includes(q)) || (p.player_ref && p.player_ref.startsWith(q.replace(/^anonymous\s+/, ""))));
      if (!hit) return false;
    }
    return true;
  }

  function row(game) {
    const p = FPR.concerned(game);
    const reason = p ? p.main_reason : (game.players.white.not_scored_label || game.players.black.not_scored_label || "Not scored");
    const open = () => { location.hash = `#/game/${game.game_ref}`; };
    const link = el("a", { href: `#/game/${game.game_ref}`, "aria-label": `Open game ${game.index}` }, "Open");
    return el("tr", { onclick: (ev) => { if (ev.target.tagName !== "A") open(); } },
      el("td", { class: "num muted" }, game.rank),
      el("td", {}, FPR.badge(game.tier)),
      el("td", { class: "num score" }, FPR.score(game.risk_score)),
      el("td", {}, FPR.meter(p ? p.confidence : null)),
      el("td", { class: "player-cell" }, p ? FPR.playerLink(p, true) : el("span", { class: "muted" }, "–")),
      el("td", { class: "num muted" }, p && p.elo ? p.elo : "–"),
      el("td", {}, game.headers.time_class || el("span", { class: "muted" }, "unknown")),
      el("td", { class: "reason" }, reason),
      el("td", { class: "num muted" }, `#${game.index}`),
      el("td", {}, link));
  }

  FPR.views.queue = function renderQueue(main) {
    const r = FPR.state.result;
    const f = FPR.state.filters;
    const classes = [...new Set(r.games.map((g) => g.headers.time_class || "unknown"))].sort();

    const tc = el("select", { id: "f-tc" }, el("option", { value: "all" }, "All time classes"),
      classes.map((c) => el("option", { value: c }, c)));
    tc.value = classes.includes(f.timeClass) ? f.timeClass : "all";
    const tier = el("select", { id: "f-tier" }, TIER_FILTERS.map(([v, l]) => el("option", { value: v }, l)));
    tier.value = f.tier;
    const search = el("input", { type: "search", id: "f-search", placeholder: r.pseudonymised ? "Reference, e.g. 3f9a1c" : "Name or reference",
      autocomplete: "off", spellcheck: "false" });
    search.value = f.search;
    const count = el("span", { class: "count", role: "status", "aria-live": "polite" });
    const tbody = el("tbody", {});
    const more = el("div", { class: "btn-row btn-row-spaced" });

    function draw() {
      f.timeClass = tc.value;
      f.tier = tier.value;
      f.search = search.value;
      const shown = r.games.filter((g) => matches(g, f));
      FPR.clear(tbody);
      FPR.clear(more);
      if (!shown.length) {
        FPR.add(tbody, el("tr", {}, el("td", { colspan: "10", class: "empty" }, "No games match these filters.")));
      }
      shown.slice(0, f.limit).forEach((g) => FPR.add(tbody, row(g)));
      FPR.add(FPR.clear(count), `Showing ${FPR.int(Math.min(shown.length, f.limit))} of ${FPR.int(shown.length)} games`
        + (shown.length !== r.games.length ? ` (${FPR.int(r.games.length)} in the upload)` : ""));
      if (shown.length > f.limit) {
        FPR.add(more, el("button", { class: "btn", type: "button", onclick: () => { f.limit += 200; draw(); } },
          `Show ${FPR.int(Math.min(200, shown.length - f.limit))} more`));
      }
    }
    for (const c of [tc, tier]) c.addEventListener("change", () => { f.limit = 200; draw(); });
    // the printed queue has every filtered row, not only the first 200
    const printAll = () => { if (tbody.isConnected) { const keep = f.limit; f.limit = Infinity; draw(); f.limit = keep; } };
    const afterPrint = () => { if (tbody.isConnected) draw(); };
    window.addEventListener("beforeprint", printAll);
    window.addEventListener("afterprint", afterPrint);
    FPR.state.cleanup.push(() => { window.removeEventListener("beforeprint", printAll); window.removeEventListener("afterprint", afterPrint); });
    search.addEventListener("input", () => { f.limit = 200; draw(); });

    const tg = r.summary.tiers_games;
    FPR.add(main,
      el("div", { class: "page-head" },
        el("div", {},
          el("h1", {}, "Review queue"),
          el("p", { class: "sub" }, `Highest risk first. ${FPR.int(tg.high_risk)} high risk and ${FPR.int(tg.elevated)} elevated `
            + `of ${FPR.int(r.summary.games)} games. A game's score is the higher of its two players'.`)),
        el("div", { class: "btn-row" },
          el("button", { class: "btn", type: "button", onclick: () => window.print() }, "Print"),
          el("a", { class: "btn", href: "#/export" }, "Export CSV"))),
      el("details", { class: "explore-toggle", open: FPR.state.exploreOpen ? true : null,
        ontoggle: (ev) => { FPR.state.exploreOpen = ev.target.open; } },
        el("summary", {}, "Explore thresholds: live counts and games expected by chance"),
        FPR.thresholdPanel({ id: "explore-queue" })),
      el("section", { class: "card", "aria-labelledby": "queue-title" },
        el("h2", { id: "queue-title", class: "visually-hidden" }, "Games"),
        el("div", { class: "filters" },
          el("label", { class: "field", for: "f-tc" }, "Time class", tc),
          el("label", { class: "field", for: "f-tier" }, "Tier", tier),
          el("label", { class: "field", for: "f-search" }, "Player", search),
          count),
        el("div", { class: "table-wrap" },
          el("table", { class: "queue-table" },
            el("thead", {}, el("tr", {},
              el("th", { class: "num" }, "Rank"), el("th", {}, "Tier"), el("th", { class: "num" }, "Score"),
              el("th", {}, "Confidence"), el("th", {}, "Player concerned"), el("th", { class: "num" }, "Rating"), el("th", {}, "Time class"),
              el("th", {}, "Main reason"), el("th", { class: "num" }, "Game"), el("th", {}, el("span", { class: "visually-hidden" }, "Open")))),
            tbody)),
        more));
    draw();
  };
})(window.FPR);
