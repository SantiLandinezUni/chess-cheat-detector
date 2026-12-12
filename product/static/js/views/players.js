// Screen 5: Players (list) and Player view: a player's games, high-risk and elevated counts, a
// repeated-flags badge and the recurring reason. Players are only those of this upload.
"use strict";

(function (FPR) {
  const { el } = FPR;

  FPR.playerLink = function playerLink(p, withSide) {
    if (!p || !p.player_ref) return FPR.playerLabel(p, withSide);
    return el("a", { href: `#/player/${p.player_ref}`, class: "player-link" }, FPR.playerLabel(p, withSide));
  };

  FPR.repeatedBadge = (summary) => (summary && summary.repeated
    ? el("span", { class: "badge repeated", title: "Elevated or high risk in two or more games of this upload" },
      `Flagged in ${summary.flagged} games`)
    : null);

  /** This player's side of each game, highest score first. */
  function gamesOf(ref) {
    const out = [];
    for (const g of FPR.state.result.games) {
      for (const p of [g.players.white, g.players.black]) {
        if (p.player_ref === ref) out.push({ g, p, opp: p.color === "w" ? g.players.black : g.players.white });
      }
    }
    return out.sort((a, b) => (b.p.risk_score ?? -1) - (a.p.risk_score ?? -1) || a.g.index - b.g.index);
  }

  function resultFor(g, color) {
    const r = g.headers.result;
    if (r === "1/2-1/2") return "½";
    if (r === "1-0") return color === "w" ? "Won" : "Lost";
    if (r === "0-1") return color === "b" ? "Won" : "Lost";
    return r || "–";
  }

  FPR.views.player = function renderPlayer(main, params) {
    const r = FPR.state.result;
    const x = r.players.find((p) => p.player_ref === params.ref);
    if (!x) {
      main.append(el("p", {}, "This player is not in the current results. ", el("a", { href: "#/players" }, "All players")));
      return;
    }
    const rows = gamesOf(x.player_ref);
    const flaggedRows = rows.filter(({ p }) => p.tier === "high_risk" || p.tier === "elevated");
    const reasonCount = flaggedRows.filter(({ p }) => p.main_reason_code === x.main_reason_code).length;
    const display = { name: x.name, player_ref: x.player_ref };

    main.append(
      el("a", { class: "crumb", href: "#/players" }, "← Players"),
      el("div", { class: "page-head" },
        el("div", {},
          el("h1", { class: "headline" }, FPR.playerText(display), FPR.repeatedBadge(x)),
          el("p", { class: "sub" }, el("span", { class: "ref" }, `player_ref ${x.player_ref}`),
            " · stable within this upload only")),
        el("button", { class: "btn", type: "button", onclick: () => window.print() }, "Print")),
      el("div", { class: "tiles" },
        tile("Games", FPR.int(x.games), `${FPR.int(x.games_scored)} scored`),
        tile(FPR.badge("high_risk"), FPR.int(x.high_risk), "games"),
        tile(FPR.badge("elevated"), FPR.int(x.elevated), "games"),
        tile("Highest score", FPR.score(x.max_score), x.max_score === null ? "no game scored" : "over this upload")),
      el("section", { class: "card", "aria-labelledby": "rec-title" },
        el("h2", { id: "rec-title" }, "Recurring reason"),
        el("p", { class: "reason-box" }, x.main_reason
          ? (flaggedRows.length
            ? `${x.main_reason}: the main reason in ${reasonCount} of ${flaggedRows.length} flagged ${flaggedRows.length === 1 ? "game" : "games"}.`
            : `${x.main_reason} (no flagged game).`)
          : "No game of this player could be scored."),
        el("p", { class: "caption" }, "Repeated flags across games are a stronger reason to review than one flagged game, "
          + "but they are still not proof: the arbiter looks at the games themselves.")),
      el("section", { class: "card", "aria-labelledby": "pg-title" },
        el("div", { class: "card-head" }, el("h2", { id: "pg-title" }, "Games"),
          el("span", { class: "hint" }, "this player's score in each game, highest first")),
        el("div", { class: "table-wrap" }, el("table", { class: "queue-table" },
          el("thead", {}, el("tr", {},
            el("th", {}, "Tier"), el("th", { class: "num" }, "Score"), el("th", {}, "Confidence"), el("th", {}, "Side"),
            el("th", {}, "Opponent"), el("th", {}, "Time class"), el("th", {}, "Result"), el("th", {}, "Main reason"),
            el("th", { class: "num" }, "Game"))),
          el("tbody", {}, rows.map(({ g, p, opp }) => el("tr", { onclick: (ev) => { if (ev.target.tagName !== "A") location.hash = `#/game/${g.game_ref}`; } },
            el("td", {}, FPR.badge(p.tier)),
            el("td", { class: "num score" }, FPR.score(p.risk_score)),
            el("td", {}, FPR.meter(p.confidence)),
            el("td", {}, el("span", { class: "side" }, el("span", { class: `side-chip ${p.color}`, "aria-hidden": "true" }), FPR.SIDE[p.color])),
            el("td", {}, FPR.playerLink(opp), opp.elo ? el("span", { class: "muted small" }, ` ${opp.elo}`) : null),
            el("td", {}, g.headers.time_class || "unknown"),
            el("td", {}, resultFor(g, p.color)),
            el("td", { class: "reason" }, p.risk_score === null ? p.not_scored_label : p.main_reason),
            el("td", { class: "num" }, el("a", { href: `#/game/${g.game_ref}` }, `#${g.index}`)))))))));
  };

  function tile(label, value, sub) {
    return el("div", { class: "tile" }, el("div", { class: "tile-label" }, label), el("div", { class: "tile-value" }, value),
      sub ? el("div", { class: "tile-sub" }, sub) : null);
  }

  FPR.views.players = function renderPlayers(main) {
    const r = FPR.state.result;
    const f = FPR.state.playerFilters || (FPR.state.playerFilters = { flaggedOnly: false, search: "" });
    const search = el("input", { type: "search", id: "p-search", placeholder: r.pseudonymised ? "Reference, e.g. 3f9a1c" : "Name or reference",
      autocomplete: "off", spellcheck: "false" });
    search.value = f.search;
    const only = el("input", { type: "checkbox", id: "p-flagged" });
    only.checked = f.flaggedOnly;
    const tbody = el("tbody", {});
    const count = el("span", { class: "count", role: "status", "aria-live": "polite" });

    function draw() {
      f.search = search.value;
      f.flaggedOnly = only.checked;
      const q = f.search.trim().toLowerCase().replace(/^anonymous\s+/, "");
      const shown = r.players.filter((x) => (!f.flaggedOnly || x.flagged > 0)
        && (!q || (x.name && x.name.toLowerCase().includes(q)) || x.player_ref.startsWith(q)));
      FPR.clear(tbody);
      if (!shown.length) tbody.append(el("tr", {}, el("td", { colspan: "7", class: "empty" }, "No players match.")));
      for (const x of shown.slice(0, 500)) {
        tbody.append(el("tr", { onclick: (ev) => { if (ev.target.tagName !== "A") location.hash = `#/player/${x.player_ref}`; } },
          el("td", {}, FPR.playerLink({ name: x.name, player_ref: x.player_ref }), " ", FPR.repeatedBadge(x)),
          el("td", { class: "num" }, FPR.int(x.games)),
          el("td", { class: "num" }, FPR.int(x.games_scored)),
          el("td", { class: "num" }, FPR.int(x.high_risk)),
          el("td", { class: "num" }, FPR.int(x.elevated)),
          el("td", { class: "num score" }, FPR.score(x.max_score)),
          el("td", { class: "reason" }, x.flagged ? x.main_reason : el("span", { class: "muted" }, x.main_reason || "–"))));
      }
      FPR.clear(count).append(`Showing ${FPR.int(Math.min(shown.length, 500))} of ${FPR.int(shown.length)} players`);
    }
    search.addEventListener("input", draw);
    only.addEventListener("change", draw);

    const repeated = r.players.filter((x) => x.repeated).length;
    main.append(
      el("div", { class: "page-head" },
        el("div", {}, el("h1", {}, "Players"),
          el("p", { class: "sub" }, `${FPR.int(r.players.length)} players; ${FPR.int(repeated)} flagged in two or more games. `
            + "Players with flags come first, then by highest score."))),
      el("section", { class: "card", "aria-labelledby": "pl-title" },
        el("h2", { id: "pl-title", class: "visually-hidden" }, "Players"),
        el("div", { class: "filters" },
          el("label", { class: "field", for: "p-search" }, "Player", search),
          el("label", { class: "switch", for: "p-flagged" }, only, el("span", { class: "track", "aria-hidden": "true" }),
            el("span", {}, "Flagged players only")),
          count),
        el("div", { class: "table-wrap" }, el("table", { class: "queue-table" },
          el("thead", {}, el("tr", {}, el("th", {}, "Player"), el("th", { class: "num" }, "Games"), el("th", { class: "num" }, "Scored"),
            el("th", { class: "num" }, "High risk"), el("th", { class: "num" }, "Elevated"), el("th", { class: "num" }, "Max score"),
            el("th", {}, "Recurring reason"))),
          tbody))));
    draw();
  };
})(window.FPR);
