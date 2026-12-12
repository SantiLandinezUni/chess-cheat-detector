// Screen 4: Game detail. Suspicion timeline of both players with both thresholds and first-crossing
// markers + caption; the term breakdown (contributions add up to the score); the move list with clock,
// move time and a low-clock marker.
"use strict";

(function (FPR) {
  const { el } = FPR;

  function playerCard(p, game) {
    const facts = el("dl", { class: "facts" },
      el("dt", {}, "Rating"), el("dd", {}, p.elo ? `${p.elo} (band ${p.band_label})` : "not in the file"),
      el("dt", {}, "Moves"), el("dd", {}, `${FPR.int(p.n_moves)} played, ${FPR.int(p.n_timed_moves)} timed`),
      el("dt", {}, "Low clock"), el("dd", {}, p.n_low_clock_moves === null ? "–"
        : `${FPR.int(p.n_low_clock_moves)} moves under 10% of the base time`),
      el("dt", {}, "Confidence"), el("dd", {}, FPR.meter(p.confidence)));
    return el("section", { class: "card player-card", "aria-label": `${FPR.SIDE[p.color]} player` },
      el("h3", {}, FPR.sideTag(p.color), " player"),
      el("div", { class: "muted small" }, FPR.playerLink(p), p.name && p.player_ref ? el("span", { class: "ref" }, ` · ${p.player_ref.slice(0, 6)}`) : null),
      el("div", { class: "score-line" },
        el("span", { class: "big" }, FPR.score(p.risk_score)), FPR.badge(p.tier),
        p.player_ref ? playerFlagHint(p) : null),
      facts,
      el("div", { class: "reason-box" }, el("strong", {}, p.risk_score === null ? "Not scored: " : "Main reason: "),
        p.risk_score === null ? p.not_scored_label : p.main_reason),
      nextChecks(p));
  }

  /** For a flagged player-game: one "What to check next" line per timing term that adds to the score. */
  function nextChecks(p) {
    if (p.tier !== "high_risk" && p.tier !== "elevated") return null;
    const reasons = (p.terms || []).filter((t) => t.contribution > 0 && FPR.NEXT_CHECKS[t.feature])
      .sort((a, b) => b.contribution - a.contribution);
    if (!reasons.length) return null;
    return el("div", { class: "next-checks" },
      el("h4", {}, "What to check next"),
      el("ul", {}, reasons.map((t) => el("li", {},
        el("strong", {}, `${FPR.REASON_SHORT[t.feature]}: `), FPR.NEXT_CHECKS[t.feature]))),
      el("p", { class: "muted small" }, "A flag is a reason for the arbiter to review the game, not proof of anything."));
  }

  /** "Result: 1-0 · Termination: normal", kept apart from the tier badge. */
  function resultLine(h) {
    const parts = [];
    if (h.result) parts.push(`Result: ${h.result}`);
    if (h.termination) parts.push(`Termination: ${h.termination.toLowerCase()}`);
    return parts.length ? el("p", { class: "result-line" }, parts.join(" · ")) : null;
  }

  function playerFlagHint(p) {
    const summary = FPR.state.result.players.find((x) => x.player_ref === p.player_ref);
    if (!summary || !summary.repeated) return null;
    return el("span", { class: "badge repeated", title: `Flagged in ${summary.flagged} games of this upload` },
      `Flagged in ${summary.flagged} games`);
  }

  function caption(game, thresholds) {
    const parts = [];
    for (const p of [game.players.white, game.players.black]) {
      const c = p.first_crossing_ply;
      const who = `${FPR.SIDE[p.color]} (${FPR.playerText(p)})`;
      if (c.high_risk !== null && c.elevated !== null) {
        parts.push(`${who} first reached elevated at ply ${c.elevated} (${FPR.plyLabel(c.elevated)}) and high risk at ply ${c.high_risk} (${FPR.plyLabel(c.high_risk)}).`);
      } else if (c.elevated !== null) {
        parts.push(`${who} first reached elevated at ply ${c.elevated} (${FPR.plyLabel(c.elevated)}) and never reached high risk.`);
      }
    }
    if (!parts.length) parts.push(`Neither player reached the elevated threshold (${FPR.score(thresholds.elevated)}) during the game.`);
    parts.push("The score appears after 10 timed moves and is discounted early in the game by its confidence.");
    return parts.join(" ");
  }

  function timelineTable(game) {
    const rows = new Map();
    for (const p of [game.players.white, game.players.black]) {
      for (const pt of p.running || []) {
        const r = rows.get(pt.ply) || { w: null, b: null };
        r[p.color] = pt.risk_score;
        rows.set(pt.ply, r);
      }
    }
    const plies = [...rows.keys()].sort((a, b) => a - b);
    return el("details", { class: "table-view" },
      el("summary", {}, "Show as table"),
      el("div", { class: "table-wrap" }, el("table", {},
        el("caption", { class: "visually-hidden" }, "Running risk score by ply"),
        el("thead", {}, el("tr", {}, el("th", { class: "num" }, "Ply"), el("th", { class: "num" }, "White"), el("th", { class: "num" }, "Black"))),
        el("tbody", {}, plies.map((ply) => el("tr", {},
          el("td", { class: "num" }, ply), el("td", { class: "num" }, FPR.score(rows.get(ply).w)),
          el("td", { class: "num" }, FPR.score(rows.get(ply).b))))))));
  }

  function termsTable(p) {
    const scored = p.risk_score !== null;
    return el("table", { class: "terms-table" },
      el("caption", {}, el("span", { class: "side" }, FPR.sideTag(p.color), FPR.playerText(p)), p.band_label ? el("span", { class: "muted small" }, ` · compared with band ${p.band_label}`) : null),
      el("thead", {}, el("tr", {},
        el("th", {}, "Timing feature"), el("th", { class: "num" }, "Player"), el("th", { class: "num" }, "Band median"),
        el("th", { class: "num" }, "z"), el("th", { class: "num" }, "Term"), el("th", { class: "num" }, "Contribution"))),
      el("tbody", {}, p.terms.length ? p.terms.map((t) => el("tr", {},
        el("td", {}, t.label),
        el("td", { class: "num" }, fmtValue(t.feature, t.value)),
        el("td", { class: "num" }, fmtValue(t.feature, t.baseline_p50)),
        el("td", { class: "num" }, FPR.num(t.z)),
        el("td", { class: "num" }, FPR.num(t.term)),
        el("td", { class: "num" }, t.contribution === null ? el("span", { class: "muted", title: "Not enough timed moves for this feature" }, "not used") : FPR.num(t.contribution, 3))))
        : el("tr", {}, el("td", { colspan: "6", class: "muted" }, p.not_scored_label || "No timing features."))),
      el("tfoot", {}, el("tr", {},
        el("td", { colspan: "5" }, scored ? `Risk score = sum of contributions (confidence ${FPR.pct(p.confidence)})` : "Risk score"),
        el("td", { class: "num" }, scored ? FPR.num(p.risk_score, 3) : "not scored"))));
  }

  function noTimelineReason(game) {
    if (!game.moves) return "the game could not be read from the file.";
    const p = game.players.white.not_scored_label ? game.players.white : game.players.black;
    if (game.status !== "scored" && p.not_scored_label) return `${p.not_scored_label.replace(/\.$/, "")}.`;
    return "neither player reached 10 timed moves, so no running score was computed.";
  }

  function fmtValue(feature, v) {
    if (v === null || v === undefined) return "–";
    return feature === "share_moves_under_2s" ? FPR.pct(v) : FPR.num(v);
  }

  function movesTable(game) {
    if (!game.moves) {
      return el("p", { class: "muted" }, "The moves of this game could not be read from the file.");
    }
    const marks = new Map();  // ply -> crossing labels
    for (const p of [game.players.white, game.players.black]) {
      for (const [k, label] of [["elevated", "elevated"], ["high_risk", "high risk"]]) {
        const ply = p.first_crossing_ply[k];
        if (ply !== null) marks.set(ply, [...(marks.get(ply) || []), label]);
      }
    }
    const byNo = new Map();
    for (const m of game.moves) {
      const no = FPR.moveNo(m.ply);
      const r = byNo.get(no) || {};
      r[m.color] = m;
      byNo.set(no, r);
    }
    const cells = (m) => {
      if (!m) return [el("td", {}), el("td", {}), el("td", {})];
      const flags = marks.get(m.ply) || [];
      return [
        el("td", { class: "san" }, m.san, flags.map((f) => el("span", { class: "cross-mark", title: `Running score first reached ${f} here` }, `↑ ${f}`))),
        el("td", { class: `num t${m.low_clock ? " low" : ""}` }, FPR.clock(m.clock_s),
          m.low_clock ? el("span", { class: "low-mark", title: "Low clock: under 10% of the base time" }, "LOW") : null),
        el("td", { class: "num t" }, FPR.seconds(m.move_time_s)),
      ];
    };
    return el("div", { class: "table-wrap" }, el("table", { class: "moves-table" },
      el("thead", {},
        el("tr", {}, el("th", { class: "num" }, "No."),
          el("th", {}, "White"), el("th", { class: "num" }, "Clock"), el("th", { class: "num" }, "Time"),
          el("th", {}, "Black"), el("th", { class: "num" }, "Clock"), el("th", { class: "num" }, "Time"))),
      el("tbody", {}, [...byNo.entries()].map(([no, r]) => el("tr", {},
        el("td", { class: "num muted" }, no), cells(r.w), cells(r.b))))));
  }

  FPR.views.game = function renderGame(main, params) {
    const r = FPR.state.result;
    const game = FPR.gameByRef(params.ref);
    if (!game) {
      FPR.add(main, el("p", {}, "This game is not in the current results. ", el("a", { href: "#/queue" }, "Back to the review queue")));
      return;
    }
    const h = game.headers;
    const meta = [
      h.date ? `${h.date.replaceAll(".", "-")}${h.time ? ` ${h.time} UTC` : ""}` : null,
      h.time_control ? `${h.time_control}${h.time_class ? ` (${h.time_class})` : ""}` : null,
      h.opening ? `${h.eco ? h.eco + " " : ""}${h.opening}` : null,
      h.round ? `Round ${h.round}` : null,
    ].filter(Boolean);
    const scored = r.games.filter((g) => g.status === "scored").length;
    const hasTimeline = [game.players.white, game.players.black]
      .some((p) => (p.running || []).some((pt) => pt.risk_score !== null));

    FPR.add(main,
      el("a", { class: "crumb", href: "#/queue" }, "← Review queue"),
      el("div", { class: "page-head" },
        el("div", {},
          el("h1", {}, `Game ${game.index}${h.event ? ` · ${h.event}` : ""}`, FPR.afterName(r)),
          el("div", { class: "meta" }, meta.map((m) => el("span", {}, m))),
          resultLine(h)),
        el("div", { class: "headline" },
          el("span", { class: "big" }, FPR.score(game.risk_score)), FPR.badge(game.tier),
          game.status === "scored" ? el("span", { class: "muted small" }, `rank ${game.rank} of ${scored} scored games`) : null,
          el("button", { class: "btn", type: "button", onclick: () => window.print() }, "Print"))),
      game.warnings.length ? el("div", { class: "note" }, FPR.icon("info"), el("span", {}, game.warnings.join(". ") + ".")) : null,
      el("div", { class: "grid grid-2" }, playerCard(game.players.white, game), playerCard(game.players.black, game)),
      el("section", { class: "card", "aria-labelledby": "tl-title" },
        el("div", { class: "card-head" },
          el("h2", { id: "tl-title" }, "Suspicion timeline"),
          el("span", { class: "hint" }, "running risk score after each move")),
        el("div", { class: "chart-legend" },
          el("span", { class: "key" }, el("span", { class: "key-line s1" }), `White · ${FPR.playerText(game.players.white)}`),
          el("span", { class: "key" }, el("span", { class: "key-line s2" }), `Black · ${FPR.playerText(game.players.black)}`),
          el("span", { class: "key" }, el("span", { class: "key-dash" }), "Thresholds"),
          el("span", { class: "key" }, el("span", { class: "key-dot" }), "First crossing")),
        hasTimeline ? el("div", { class: "chart-box tall" }, el("canvas", { id: "chart-tl", role: "img", "aria-label": caption(game, r.thresholds) }))
          : el("p", { class: "muted" }, `No timeline: ${noTimelineReason(game)}`),
        hasTimeline ? el("p", { class: "caption", id: "tl-caption" }, caption(game, r.thresholds)) : null,
        hasTimeline ? timelineTable(game) : null),
      el("section", { class: "card", "aria-labelledby": "terms-title" },
        el("div", { class: "card-head" },
          el("h2", { id: "terms-title" }, "Why this score"),
          el("span", { class: "hint" }, "only low values count: term = min(5, max(0, −z)); contribution = term ÷ terms used × confidence")),
        el("div", { class: "table-wrap" }, termsTable(game.players.white), termsTable(game.players.black))),
      el("section", { class: "card", "aria-labelledby": "moves-title" },
        el("div", { class: "card-head" },
          el("h2", { id: "moves-title" }, "Moves"),
          el("span", { class: "hint" }, "clock after the move · time spent · LOW = under 10% of the base time")),
        movesTable(game)));

    const canvas = main.querySelector("#chart-tl");
    if (canvas) FPR.timeline(canvas, game, r.thresholds);
  };
})(window.FPR);
