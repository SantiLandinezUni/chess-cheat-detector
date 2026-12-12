// Shared helpers of the Fair-Play Review front end (classic script; everything hangs off window.FPR).
// DOM is built with el(): text always goes in as text nodes, never as HTML, because names and headers
// come from uploaded files. No inline style attributes (CSP); el.style is set only for data values.
"use strict";

window.FPR = window.FPR || {};

(function (FPR) {
  FPR.views = FPR.views || {};  // one render function per screen (js/views/*.js)
  FPR.state = {
    health: null,     // GET /api/v1/health
    result: null,     // last ScoreResponse: kept in this tab's memory only, never in storage
    source: null,     // {kind: "file" | "demo", name}
    filters: { timeClass: "all", tier: "all", search: "", limit: 200 },
    charts: [],       // Chart.js instances of the current view (destroyed on navigation)
    cleanup: [],      // listeners a view added to window (removed on navigation)
  };

  /** el("div", {class: "x", onclick: fn}, "text", child, [more]) */
  FPR.el = function el(tag, attrs, ...children) {
    const node = document.createElement(tag);
    for (const [k, v] of Object.entries(attrs || {})) {
      if (v === null || v === undefined || v === false) continue;
      if (k.startsWith("on") && typeof v === "function") node.addEventListener(k.slice(2), v);
      else if (k === "class") node.className = v;
      else if (k === "dataset") Object.assign(node.dataset, v);
      else if (v === true) node.setAttribute(k, "");
      else node.setAttribute(k, String(v));
    }
    append(node, children);
    return node;
  };

  function append(node, children) {
    for (const c of children) {
      if (c === null || c === undefined || c === false) continue;
      if (Array.isArray(c)) append(node, c);
      else node.appendChild(c instanceof Node ? c : document.createTextNode(String(c)));
    }
  }

  /** Append children like el() does: null, undefined and false add nothing (native append would print "null"). */
  FPR.add = function add(node, ...children) {
    append(node, children);
    return node;
  };

  FPR.clear = function clear(node) {
    while (node.firstChild) node.removeChild(node.firstChild);
    return node;
  };

  // ---------- formatting ----------
  const nf = new Intl.NumberFormat("en-GB");
  FPR.int = (n) => (n === null || n === undefined ? "–" : nf.format(n));
  FPR.score = (s) => (s === null || s === undefined ? "–" : Number(s).toFixed(2));
  FPR.pct = (x, digits = 0) => (x === null || x === undefined ? "–" : (100 * x).toFixed(digits) + "%");
  FPR.share = (n, total, digits = 1) => (total ? (100 * n / total).toFixed(digits) + "%" : "–");
  FPR.num = (x, digits = 2) => (x === null || x === undefined ? "–" : Number(x).toFixed(digits));
  FPR.moveNo = (ply) => Math.ceil(ply / 2);
  FPR.plyLabel = (ply) => `move ${FPR.moveNo(ply)}${ply % 2 ? "" : "…"}`;

  /** Clock seconds as m:ss (h:mm:ss from one hour). */
  FPR.clock = function clock(s) {
    if (s === null || s === undefined) return "–";
    const t = Math.max(0, Math.round(s));
    const h = Math.floor(t / 3600), m = Math.floor((t % 3600) / 60), sec = t % 60;
    const ss = String(sec).padStart(2, "0");
    return h ? `${h}:${String(m).padStart(2, "0")}:${ss}` : `${m}:${ss}`;
  };
  FPR.seconds = (s) => (s === null || s === undefined ? "–" : `${Number(s).toFixed(s < 10 ? 1 : 0)} s`);

  FPR.TIER_LABELS = { high_risk: "High risk", elevated: "Elevated", normal: "Normal", not_scored: "Not scored" };
  FPR.TIER_ORDER = ["high_risk", "elevated", "normal", "not_scored"];
  FPR.SIDE = { w: "White", b: "Black" };

  FPR.badge = (tier) => FPR.el("span", { class: `badge tier-${tier}` }, FPR.TIER_LABELS[tier] || tier);

  /** Confidence meter: fill = timed moves / (timed + 20). */
  FPR.meter = function meter(c) {
    if (c === null || c === undefined) return FPR.el("span", { class: "muted" }, "–");
    const fill = FPR.el("span", { class: "meter-fill" });
    fill.style.width = `${Math.round(100 * c)}%`;
    return FPR.el("span", { class: "meter", title: "Confidence: timed moves / (timed moves + 20)" },
      FPR.el("span", { class: "meter-track", role: "img", "aria-label": `confidence ${FPR.pct(c)}` }, fill),
      FPR.el("span", { class: "meter-label" }, FPR.pct(c)));
  };

  /** A player as shown everywhere: the name if the upload kept names, else "Anonymous ab12cd". */
  FPR.playerText = function playerText(p) {
    if (!p) return "–";
    if (p.name) return p.name;
    return p.player_ref ? `Anonymous ${p.player_ref.slice(0, 6)}` : "Unknown player";
  };

  /** Which pieces a player had: a "White" / "Black" text pill (the same on every screen). */
  FPR.sideTag = function sideTag(color) {
    const side = FPR.SIDE[color] || "Unknown side";
    return FPR.el("span", { class: `side-tag side-${color === "w" ? "w" : "b"}`, title: `Played the ${side.toLowerCase()} pieces` }, side);
  };

  FPR.playerLabel = function playerLabel(p, withSide) {
    const label = FPR.el("span", { class: "player-label", title: p && p.player_ref ? `player_ref ${p.player_ref}` : null },
      FPR.playerText(p));
    if (!withSide || !p) return label;
    return FPR.el("span", { class: "side" }, FPR.sideTag(p.color), label);
  };

  /** The player a game is ranked by: the higher score (White on ties; null if neither is scored). */
  FPR.concerned = function concerned(game) {
    const { white, black } = game.players;
    if (white.risk_score === null && black.risk_score === null) return null;
    if (black.risk_score === null) return white;
    if (white.risk_score === null) return black;
    return black.risk_score > white.risk_score ? black : white;
  };

  /** Distinct Event values of the upload (a missing Event is filled in as "Uploaded event" by the server). */
  FPR.events = function events(result) {
    return [...new Set(result.games.map((g) => g.headers.event || "Uploaded event"))];
  };

  /** The event's title: the Event every game shares; otherwise the file name (see eventNote). */
  FPR.eventName = function eventName(result) {
    const events = FPR.events(result);
    if (events.length === 1) return events[0];
    const src = FPR.state.source;
    return (src && src.name) || "Uploaded file";
  };

  /** Which demo was scored (response field demo), or null for an upload. */
  FPR.demoSource = (result) => (result && result.demo ? result.demo : null);

  /** Pill shown next to the event name for a demo: "Synthetic demo" / "Real demo", the full sentence as tooltip. */
  FPR.sourceTag = function sourceTag(result) {
    const d = FPR.demoSource(result);
    if (!d) return null;
    return FPR.el("span", { class: `source-tag source-${d.source}`, title: d.label },
      d.source === "synthetic" ? "Synthetic demo" : "Real demo");
  };

  /** [" ", pill] after an event name for a demo; nothing for an upload. */
  FPR.afterName = (result) => (FPR.demoSource(result) ? [" ", FPR.sourceTag(result)] : null);

  /** "N events in this file" when the games do not share one Event value, else null. */
  FPR.eventNote = function eventNote(result) {
    const n = FPR.events(result).length;
    return n > 1 ? `${FPR.int(n)} events in this file` : null;
  };

  FPR.dateRange = function dateRange(result) {
    const dates = result.games.map((g) => g.headers.date).filter(Boolean).sort();
    if (!dates.length) return null;
    const a = dates[0].replaceAll(".", "-"), b = dates[dates.length - 1].replaceAll(".", "-");
    return a === b ? a : `${a} to ${b}`;
  };

  /** "What to check next" after a flag, per reason (fixed text; decision support, never a verdict). */
  FPR.NEXT_CHECKS = {
    move_time_cv: "Compare with the player's other games in this event; look for even timing on difficult moves "
      + "(sharp or complex positions), not only on easy ones.",
    share_moves_under_2s: "Check whether obvious moves (recaptures, forced replies, simple endgames) also took several "
      + "seconds; compare with the player's usual pace in their other games.",
    move_time_cv_low_clock: "Replay the moves played under time pressure: were critical moves made at the same steady "
      + "pace as simple ones? Compare with the player's other games in this event.",
  };
  FPR.REASON_SHORT = {
    move_time_cv: "Unusually even move times",
    share_moves_under_2s: "Few fast moves",
    move_time_cv_low_clock: "Even move times on a low clock",
  };

  FPR.gameByRef = (ref) => (FPR.state.result ? FPR.state.result.games.find((g) => g.game_ref === ref) : null);

  FPR.icon = function icon(kind) {
    const paths = {
      lock: "M6 9V7a6 6 0 1 1 12 0v2h1a1 1 0 0 1 1 1v10a1 1 0 0 1-1 1H5a1 1 0 0 1-1-1V10a1 1 0 0 1 1-1zm2 0h8V7a4 4 0 1 0-8 0z",
      info: "M12 2a10 10 0 1 1 0 20 10 10 0 0 1 0-20zm-1 8v7h2v-7zm0-4v2h2V6z",
    };
    const svg = document.createElementNS("http://www.w3.org/2000/svg", "svg");
    svg.setAttribute("viewBox", "0 0 24 24");
    svg.setAttribute("class", "note-icon");
    svg.setAttribute("aria-hidden", "true");
    const path = document.createElementNS("http://www.w3.org/2000/svg", "path");
    path.setAttribute("d", paths[kind]);
    path.setAttribute("fill", "currentColor");
    svg.appendChild(path);
    return svg;
  };
})(window.FPR);
