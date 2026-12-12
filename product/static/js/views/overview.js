// Screen 2: Event overview. KPI tiles (with the games expected by chance per tier), the threshold explorer,
// "why not scored" table, score histogram with both thresholds, games by time class, then file notes.
"use strict";

(function (FPR) {
  const { el } = FPR;

  function tile(label, value, sub, key) {
    return el("div", { class: `tile${key ? " is-key" : ""}` },
      el("div", { class: "tile-label" }, label),
      el("div", { class: "tile-value" }, value),
      sub ? el("div", { class: "tile-sub" }, sub) : null);
  }

  function tableView(caption, head, rows) {
    return el("details", { class: "table-view" },
      el("summary", {}, "Show as table"),
      el("div", { class: "table-wrap" },
        el("table", {},
          el("caption", { class: "visually-hidden" }, caption),
          el("thead", {}, el("tr", {}, head.map((hd, i) => el("th", { class: i ? "num" : null }, hd)))),
          el("tbody", {}, rows.map((r) => el("tr", {}, r.map((c, i) => el("td", { class: i ? "num" : null }, c))))))));
  }

  FPR.views.overview = function renderOverview(main) {
    const r = FPR.state.result;
    const s = r.summary;
    const tg = s.tiers_games;
    const flaggedGames = tg.high_risk + tg.elevated;
    const repeated = r.players.filter((p) => p.repeated).length;
    const range = FPR.dateRange(r);
    const reference = FPR.state.health ? FPR.state.health.reference_shares : null;
    const ex = FPR.tiers.expected(r, reference, r.thresholds.elevated, r.thresholds.high_risk);
    const mixText = reference ? FPR.tiers.mixText(r, reference) : null;
    const expectedSub = (v) => (ex ? `about ${FPR.tiers.fmtExpected(v)} expected for ${mixText}` : null);

    FPR.add(main,
      el("div", { class: "page-head" },
        el("div", {},
          el("h1", {}, FPR.eventName(r), FPR.afterName(r)),
          el("p", { class: "sub" }, [FPR.eventNote(r), range, `${FPR.int(s.games)} games`, `${FPR.int(s.players)} players`,
            r.pseudonymised ? "names hidden" : "names shown"].filter(Boolean).join(" · "))),
        el("div", { class: "btn-row" },
          el("button", { class: "btn", type: "button", onclick: () => window.print() }, "Print"),
          el("a", { class: "btn", href: "#/export" }, "Export CSV"),
          el("a", { class: "btn btn-primary", href: "#/queue" }, `Open review queue (${FPR.int(flaggedGames)} flagged)`))),

      FPR.demoSource(r) ? el("div", { class: `note source-note source-${FPR.demoSource(r).source}` }, FPR.icon("info"),
        el("span", {}, FPR.demoSource(r).label)) : null,

      el("div", { class: "tiles" },
        tile("Games scored", `${FPR.int(s.games_scored)} / ${FPR.int(s.games)}`,
          `${FPR.share(s.games_scored, s.games, 0)} of the upload`),
        tile(el("span", {}, FPR.badge("high_risk")), FPR.int(tg.high_risk),
          [`games at or above ${FPR.score(r.thresholds.high_risk)}`, el("br"),
            el("span", { class: "expected", "data-tier": "high_risk" }, expectedSub(ex && ex.high_risk))], tg.high_risk > 0),
        tile(el("span", {}, FPR.badge("elevated")), FPR.int(tg.elevated),
          [`games from ${FPR.score(r.thresholds.elevated)} to ${FPR.score(r.thresholds.high_risk)}`, el("br"),
            el("span", { class: "expected", "data-tier": "elevated" }, expectedSub(ex && ex.elevated))]),
        tile("Players flagged in 2+ games", FPR.int(repeated), "elevated or high risk more than once"),
        tile("Not scored", FPR.int(s.player_games - s.player_games_scored),
          `player-games of ${FPR.int(s.player_games)}; reasons below`)),

      ex ? el("p", { class: "reference-line small muted" }, FPR.icon("info"), " ", FPR.tiers.referenceLine(reference),
        ex.missing.length ? ` No reference for: ${ex.missing.join(", ")} (left out of the expected counts).` : null) : null,

      FPR.thresholdPanel({ id: "explore-overview" }),

      el("div", { class: "grid grid-2" },
        histogramCard(r), timeClassCard(r)),

      notScoredCard(r),
      issuesCard(r));

    const hist = main.querySelector("#chart-hist");
    if (hist) FPR.histogram(hist, s.score_histogram, r.thresholds);
    const tc = main.querySelector("#chart-tc");
    if (tc) FPR.timeClassBars(tc, s.by_time_class);
  };

  function histogramCard(r) {
    const s = r.summary;
    const bins = s.score_histogram;
    return el("section", { class: "card", "aria-labelledby": "hist-title" },
      el("div", { class: "card-head" },
        el("h2", { id: "hist-title" }, "Score distribution"),
        el("span", { class: "hint" }, `${FPR.int(s.player_games_scored)} scored player-games`)),
      el("div", { class: "chart-legend" },
        el("span", { class: "key" }, el("span", { class: "key-dash" }), "Tier thresholds (elevated, high risk)")),
      el("div", { class: "chart-box" },
        el("canvas", { id: "chart-hist", role: "img",
          "aria-label": `Histogram of risk scores of ${s.player_games_scored} scored player-games, with the elevated `
            + `threshold at ${r.thresholds.elevated} and the high-risk threshold at ${r.thresholds.high_risk}` })),
      el("p", { class: "caption" }, "Most player-games score near 0. Scores to the right of the dashed lines are flagged for review."),
      tableView("Score distribution", ["Score", "Player-games"],
        bins.filter((b) => b.player_games > 0).map((b) => [`${b.lo.toFixed(2)}–${b.hi.toFixed(2)}`, FPR.int(b.player_games)])));
  }

  function timeClassCard(r) {
    const rows = r.summary.by_time_class;
    const box = el("div", { class: "chart-box" },
      el("canvas", { id: "chart-tc", role: "img", "aria-label": "Games by time class: "
        + rows.map((x) => `${x.time_class} ${x.games}`).join(", ") }));
    box.style.height = `${Math.max(140, 56 * rows.length + 60)}px`;
    return el("section", { class: "card", "aria-labelledby": "tc-title" },
      el("div", { class: "card-head" },
        el("h2", { id: "tc-title" }, "Games by time class"),
        el("span", { class: "hint" }, "baselines exist for bullet, blitz, rapid and classical")),
      box,
      tableView("Games by time class", ["Time class", "Games", "Scored", "High risk", "Elevated"],
        rows.map((x) => [x.time_class, FPR.int(x.games), FPR.int(x.games_scored), FPR.int(x.high_risk), FPR.int(x.elevated)])));
  }

  function notScoredCard(r) {
    const s = r.summary;
    const reasons = s.not_scored_reasons;
    const total = s.player_games - s.player_games_scored;
    return el("section", { class: "card", "aria-labelledby": "ns-title" },
      el("div", { class: "card-head" },
        el("h2", { id: "ns-title" }, "Why some games were not scored"),
        el("span", { class: "hint" }, "a player-game is one player's side of one game")),
      reasons.length
        ? el("div", { class: "table-wrap" },
          el("table", {},
            el("thead", {}, el("tr", {}, el("th", {}, "Reason"), el("th", { class: "num" }, "Player-games"),
              el("th", { class: "num" }, "Share of not scored"))),
            el("tbody", {}, reasons.map((x) => el("tr", {},
              el("td", {}, x.label), el("td", { class: "num" }, FPR.int(x.player_games)),
              el("td", { class: "num" }, FPR.share(x.player_games, total, 0))))),
            el("tfoot", {}, el("tr", {}, el("td", {}, "Total"), el("td", { class: "num" }, FPR.int(total)), el("td", {})))))
        : el("p", { class: "muted" }, "Every player-game was scored."));
  }

  function issuesCard(r) {
    const w = r.summary.warnings;
    if (!w.length && !r.errors.length) return null;
    return el("section", { class: "card", "aria-labelledby": "issues-title" },
      el("div", { class: "card-head" }, el("h2", { id: "issues-title" }, "File notes")),
      w.length ? el("div", {},
        el("h3", {}, "Headers filled in or read differently"),
        el("ul", { class: "warn-list" }, w.map((x) => el("li", {}, `${x.message}: ${FPR.int(x.count)} ${x.count === 1 ? "game" : "games"}`)))) : null,
      r.errors.length ? el("details", { class: "table-view" },
        el("summary", {}, `${FPR.int(r.errors.length)} ${r.errors.length === 1 ? "game" : "games"} could not be read completely`),
        el("div", { class: "table-wrap" }, el("table", {},
          el("thead", {}, el("tr", {}, el("th", { class: "num" }, "Game"), el("th", {}, "Code"), el("th", {}, "Detail"))),
          el("tbody", {}, r.errors.map((e) => el("tr", {},
            el("td", { class: "num" }, `#${e.game_index}`), el("td", { class: "mono" }, e.code), el("td", {}, e.detail))))))) : null);
  }
})(window.FPR);
