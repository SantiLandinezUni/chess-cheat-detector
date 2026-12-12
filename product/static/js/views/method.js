// Screen 7: "How scores work". The method, tiers and thresholds with the share measured on a full Lichess
// day, limitations, and decision support only (GDPR Art. 22). Numbers come from /api/v1/health (the
// scorer's constants, the baselines manifest and product/reference/tier_shares_serving_v2.json).
// Wording rule: "flagged" or "high risk", never a word that says a player cheated.
"use strict";

(function (FPR) {
  const { el } = FPR;

  function section(id, title, ...children) {
    return el("section", { class: "card prose", "aria-labelledby": id }, el("h2", { id }, title), children);
  }

  function sharesTable(ref, t) {
    if (!ref) return el("p", { class: "muted" }, "Reference shares not available.");
    const row = (label, x) => el("tr", {},
      el("td", {}, label), el("td", { class: "num" }, FPR.int(x.scored)),
      el("td", { class: "num" }, FPR.pct(x.share_scored_high_risk, 2)),
      el("td", { class: "num" }, FPR.pct(x.share_scored_elevated, 2)),
      el("td", { class: "num" }, FPR.pct(x.share_scored_at_or_above_elevated, 2)));
    const tcs = ["bullet", "blitz", "rapid", "classical"].filter((tc) => ref.by_time_class[tc]);
    return el("div", { class: "table-wrap" }, el("table", {},
      el("caption", { class: "visually-hidden" }, "Share of scored player-games and games per tier"),
      el("thead", {}, el("tr", {}, el("th", {}, "Lichess, 22 Oct 2026"), el("th", { class: "num" }, "Scored"),
        el("th", { class: "num" }, `High risk (≥ ${FPR.score(t.high_risk)})`),
        el("th", { class: "num" }, `Elevated (${FPR.score(t.elevated)}–${FPR.score(t.high_risk)})`),
        el("th", { class: "num" }, "Flagged in total"))),
      el("tbody", {},
        row("All player-games", ref.player_games),
        row("All games (higher player)", ref.games),
        tcs.map((tc) => row(`${tc[0].toUpperCase()}${tc.slice(1)} player-games`, ref.by_time_class[tc].player_games)))));
  }

  function gameRatesTable(ref, t) {
    if (!ref) return null;
    const tcs = ["ultrabullet", "bullet", "blitz", "rapid", "classical"]
      .filter((tc) => ref.by_time_class[tc] && ref.by_time_class[tc].games);
    if (!tcs.length) return null;
    return el("div", { class: "table-wrap" }, el("table", {},
      el("caption", { class: "visually-hidden" }, "Reference game-level rates per time class"),
      el("thead", {}, el("tr", {}, el("th", {}, "Games, per time class"), el("th", { class: "num" }, "Scored"),
        el("th", { class: "num" }, `High risk (≥ ${FPR.score(t.high_risk)})`),
        el("th", { class: "num" }, `Elevated (${FPR.score(t.elevated)}–${FPR.score(t.high_risk)})`),
        el("th", { class: "num" }, "Expected high risk per 1,000"))),
      el("tbody", {}, tcs.map((tc) => {
        const g = ref.by_time_class[tc].games;
        return el("tr", {}, el("td", {}, `${tc[0].toUpperCase()}${tc.slice(1)}`), el("td", { class: "num" }, FPR.int(g.scored)),
          el("td", { class: "num" }, FPR.pct(g.share_scored_high_risk, 2)),
          el("td", { class: "num" }, FPR.pct(g.share_scored_elevated, 2)),
          el("td", { class: "num" }, (1000 * g.share_scored_high_risk).toFixed(1)));
      }))));
  }

  FPR.views.method = function renderMethod(main) {
    const h = FPR.state.health;
    if (!h) {
      FPR.add(main, el("p", {}, "The method page needs the local server (`python -m product`)."));
      return;
    }
    const m = h.method, t = h.thresholds, ref = h.reference_shares;
    const months = h.baselines.months.join(", ");
    const lowPct = `${Math.round(100 * m.low_clock_share)}%`;

    FPR.add(main,
      el("div", { class: "page-head" },
        el("div", {}, el("h1", {}, "How scores work"),
          el("p", { class: "sub" }, `Rule ${h.rule_version}: move timing compared with Lichess players of the same rating `
            + `band and time control (${months}). A ranking for review, not a probability and not a verdict.`))),

      section("m-what", "What is measured",
        el("p", {}, "For each player in each game, three timing features are computed from the clock times in the PGN ([%clk]):"),
        el("ul", {},
          el("li", {}, el("strong", {}, "Move-time variation"), ": how much the player's thinking time varies from move to move "
            + "(standard deviation ÷ mean). Humans spend seconds on easy moves and minutes on hard ones; very even timing is unusual."),
          el("li", {}, el("strong", {}, `Share of moves under ${m.fast_move_s} s`), ": humans play many obvious moves instantly. "
            + "Relaying moves from another device or program makes even easy moves take time."),
          el("li", {}, el("strong", {}, "Move-time variation on a low clock"), `: the same variation, only for moves made with `
            + `less than ${lowPct} of the base time left, where human timing usually becomes erratic.`)),
        el("p", {}, "Each value is compared with the median of Lichess players in the same rating band (200 Elo points) and "
          + `time class, from ${months}: a robust z-score, (value − median) ÷ (interquartile range ÷ 1.349). `
          + `Bands with fewer than ${m.min_cell_games} games are not used.`)),

      section("m-score", "From features to a score",
        el("ol", {},
          el("li", {}, `Only the unusual direction counts: low variation and few fast moves. Each feature gives a term `
            + `= min(${m.z_cap}, max(0, −z)), so ordinary or erratic timing adds nothing.`),
          el("li", {}, `A feature is used once the player has ${m.min_timed_moves} timed moves `
            + `(${m.min_low_clock_moves} timed low-clock moves for the low-clock feature).`),
          el("li", {}, `Risk score = mean of the terms used × confidence, with confidence = timed moves ÷ (timed moves + ${m.confidence_k}). `
            + "Short games are discounted: 10 timed moves give a confidence of 33%, 40 give 67%."),
          el("li", {}, "The score is recomputed after every move, which draws the suspicion timeline. A game's score is the higher "
            + "of its two players'.")),
        el("p", {}, "Each game screen shows the three terms and their contributions; the contributions add up to the score.")),

      section("m-tiers", "Tiers and thresholds",
        el("div", { class: "table-wrap" }, el("table", {},
          el("thead", {}, el("tr", {}, el("th", {}, "Tier"), el("th", {}, "Risk score"), el("th", {}, "Meaning"))),
          el("tbody", {},
            el("tr", {}, el("td", {}, FPR.badge("high_risk")), el("td", {}, `≥ ${FPR.score(t.high_risk)}`),
              el("td", {}, "Review first. The same threshold as the project's monitoring dashboard.")),
            el("tr", {}, el("td", {}, FPR.badge("elevated")), el("td", {}, `${FPR.score(t.elevated)} to ${FPR.score(t.high_risk)}`),
              el("td", {}, "Worth a look when time allows, especially for players flagged in several games.")),
            el("tr", {}, el("td", {}, FPR.badge("normal")), el("td", {}, `< ${FPR.score(t.elevated)}`),
              el("td", {}, "Timing within the range of players of the same band and time class.")),
            el("tr", {}, el("td", {}, FPR.badge("not_scored")), el("td", {}, "none"),
              el("td", {}, "Not enough data: no clock times, too few moves, no rating, an unsupported time control or variant, "
                + "a BOT account, or correspondence. The overview says why for each game."))))),
        el("h3", { class: "spaced" }, "How many games reach each tier"),
        el("p", {}, `Measured on every rated Lichess game of one full day (${ref ? FPR.int(ref.games.rows) : "3,055,849"} games, `
          + "22 Oct 2026, scored by our streaming pipeline). Expect a similar share in a typical online event; a much higher share "
          + "is worth noting, a lower one is normal for a strong, careful field."),
        sharesTable(ref, t),
        el("h3", { class: "spaced" }, "Games expected by chance"),
        el("p", {}, "The overview puts each tier's count next to the number of games an event of the same size and time-class "
          + "mix would have at these reference rates. For each time class it multiplies the event's scored games by the share "
          + "of scored Lichess games of that class at or above the threshold (game level: the higher of the two players), "
          + "then adds the classes up. A blitz-only event uses only the blitz rate, never the all-games rate. The threshold "
          + "explorer recomputes the same numbers at any threshold, from a 0.05 grid of the reference day."),
        gameRatesTable(ref, t),
        ref ? el("p", { class: "muted small" }, FPR.tiers.referenceLine(ref)) : null),

      section("m-limits", "Limitations",
        el("ul", {},
          el("li", {}, `Baselines come from Lichess play in ${months}. Other platforms differ in clocks, increments, lag compensation `
            + "and player pools: an organiser should check the tiers on their own population before relying on them."),
          el("li", {}, "Timing only. There is no engine analysis of move quality here, so a player who copies moves with human-like "
            + "timing is not caught, and a fast, even player may simply play that way."),
          el("li", {}, "Games without clock times cannot be scored. Short games get low confidence and rarely reach a tier."),
          el("li", {}, "Over-the-board games, unusual time controls (FIDE multi-period) and variants are outside the baselines."),
          el("li", {}, "The score ranks games for review. It is not a probability that a player cheated, and the thresholds "
            + "were not tuned on confirmed cases."))),

      section("m-gdpr", "Decision support only",
        el("p", {}, "The score never decides anything. Under GDPR Article 22, decisions with significant effects on a person may not "
          + "be based solely on automated processing: your arbiter reviews the games, hears the player and decides. "
          + "Talk about games as \"flagged\" or \"high risk\" for review, never as findings."),
        el("p", {}, "Files are processed in memory and never stored. By default players appear as anonymous references that are "
          + "stable within one upload only; names are shown only if you switch them on for an upload."),
        el("p", { class: "muted small" }, `Baselines file ${h.baselines.file} (${FPR.int(h.baselines.rows)} rows, sha256 `
          + `${h.baselines.sha256.slice(0, 12)}…). The API is documented at `, el("a", { href: "/docs" }, "/docs"), ".")));
  };
})(window.FPR);
