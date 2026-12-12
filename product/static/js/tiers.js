// Tier counts at any threshold, computed in the browser from the scores already loaded, and the games expected
// by chance at the reference rates (product/reference/tier_shares_serving_v2.json, per time class).
// expected(t) = sum over time classes of (scored games of that class in this upload) x (share of scored reference
// games of that class with a game score >= t). Never one overall rate: each class uses its own reference.
// Also the threshold explorer (sliders) shown on the Overview and the Review queue.
"use strict";

(function (FPR) {
  const { el } = FPR;
  const EPS = 1e-9;  // a score equal to a threshold counts as at or above (as in measure_tiers.py)

  const fmtT = (t) => Number(t).toFixed(2);

  FPR.tiers = {
    /** Scored games at or above t, from the loaded game scores (a game's score is the higher player's). */
    atOrAbove(result, t) {
      let n = 0;
      for (const g of result.games) if (g.risk_score !== null && g.risk_score >= t - EPS) n++;
      return n;
    },

    observed(result, elevated, high) {
      const nHigh = FPR.tiers.atOrAbove(result, high);
      const nFlagged = FPR.tiers.atOrAbove(result, elevated);
      return { high_risk: nHigh, elevated: nFlagged - nHigh, flagged: nFlagged };
    },

    /** Scored games per time class in this upload: [[time_class, n], ...], largest first. */
    mix(result) {
      return result.summary.by_time_class.filter((x) => x.games_scored > 0)
        .map((x) => [x.time_class, x.games_scored]).sort((a, b) => b[1] - a[1] || a[0].localeCompare(b[0]));
    },

    /** Share of scored reference games of one class at or above t (null if the class has no reference). */
    share(reference, timeClass, t) {
      const c = reference && reference.by_time_class && reference.by_time_class[timeClass]
        && reference.by_time_class[timeClass].games_curve;
      if (!c || !c.scored) return null;
      const pos = t / c.step;
      const k = Math.floor(pos + EPS);
      if (k >= c.at_or_above.length - 1) return c.at_or_above[c.at_or_above.length - 1] / c.scored;
      if (k < 0) return 1;
      const frac = pos - k;
      const lo = c.at_or_above[k], hi = c.at_or_above[k + 1];
      // on the grid (the sliders move in grid steps): exact; between two grid points: linear
      return (frac < 1e-6 ? lo : lo + (hi - lo) * frac) / c.scored;
    },

    /** Games expected at or above t for this upload's time-class mix; classes without a reference are listed. */
    expectedAtOrAbove(result, reference, t) {
      let total = 0;
      const missing = [];
      for (const [tc, n] of FPR.tiers.mix(result)) {
        const s = FPR.tiers.share(reference, tc, t);
        if (s === null) missing.push(tc);
        else total += n * s;
      }
      return { value: total, missing };
    },

    expected(result, reference, elevated, high) {
      if (!reference) return null;
      const h = FPR.tiers.expectedAtOrAbove(result, reference, high);
      const f = FPR.tiers.expectedAtOrAbove(result, reference, elevated);
      return { high_risk: h.value, elevated: f.value - h.value, flagged: f.value, missing: h.missing };
    },

    /** "971 scored blitz games" or "12 scored games (10 blitz, 1 bullet, 1 rapid)" (reference classes only). */
    mixText(result, reference) {
      const mix = FPR.tiers.mix(result).filter(([tc]) => FPR.tiers.share(reference, tc, 1) !== null);
      const n = mix.reduce((a, [, k]) => a + k, 0);
      if (mix.length === 1) return `${FPR.int(n)} scored ${mix[0][0]} game${n === 1 ? "" : "s"}`;
      return `${FPR.int(n)} scored games (${mix.map(([tc, k]) => `${FPR.int(k)} ${tc}`).join(", ")})`;
    },

    fmtExpected(x) {
      if (x < 0.05) return "under 0.1";
      return x < 10 ? x.toFixed(1) : FPR.int(Math.round(x));
    },

    /** One line on the reference, for the Overview and the method page. */
    referenceLine(reference) {
      if (!reference) return null;
      const scored = Object.values(reference.by_time_class || {})
        .reduce((a, v) => a + ((v.games_curve && v.games_curve.scored) || 0), 0);
      const day = (reference.source || "").match(/(\d{4})-(\d{2})-(\d{2})/);
      const when = day ? new Date(Date.UTC(+day[1], +day[2] - 1, +day[3]))
        .toLocaleDateString("en-GB", { day: "numeric", month: "short", year: "numeric", timeZone: "UTC" }) : "one day";
      return `Expected by chance: the games this upload would have in each tier at the rates of ${FPR.int(scored)} scored `
        + `Lichess games of ${when} (full-day replay), taken per time class and weighted by this upload's scored games `
        + "per time class. More flags than expected is a reason to look closer, not proof.";
    },

    defaults() {
      const h = FPR.state.health;
      return h ? { ...h.thresholds } : { ...FPR.state.result.thresholds };
    },
  };

  /** Threshold explorer: two sliders, live counts and expected-by-chance, Reset and Apply. */
  FPR.thresholdPanel = function thresholdPanel(opts) {
    const r = FPR.state.result;
    const reference = FPR.state.health ? FPR.state.health.reference_shares : null;
    const x = FPR.state.explore || (FPR.state.explore = { ...r.thresholds });
    const top = Math.max(3, Math.ceil(Math.max(r.thresholds.high_risk, x.high_risk) / 0.25) * 0.25);
    const slider = (id, value) => el("input", { type: "range", id, min: "0.05", max: String(top), step: "0.05",
      value: String(value), "aria-valuetext": fmtT(value) });
    const sElev = slider(`${opts.id}-elevated`, x.elevated);
    const sHigh = slider(`${opts.id}-high`, x.high_risk);
    const vElev = el("output", { for: sElev.id, class: "slider-value" });
    const vHigh = el("output", { for: sHigh.id, class: "slider-value" });
    const summary = el("p", { class: "explore-summary", role: "status", "aria-live": "polite" });
    const tbody = el("tbody", {});
    const status = el("div", { class: "status small", role: "status", "aria-live": "polite" });
    const reset = el("button", { class: "btn", type: "button" }, "Reset to defaults");
    const apply = el("button", { class: "btn btn-primary", type: "button" }, "Apply to all screens");

    function draw() {
      vElev.value = fmtT(x.elevated);
      vHigh.value = fmtT(x.high_risk);
      sElev.setAttribute("aria-valuetext", fmtT(x.elevated));
      sHigh.setAttribute("aria-valuetext", fmtT(x.high_risk));
      const o = FPR.tiers.observed(r, x.elevated, x.high_risk);
      const e = FPR.tiers.expected(r, reference, x.elevated, x.high_risk);
      const exp = (v) => (e ? ` (about ${FPR.tiers.fmtExpected(v)} expected)` : "");
      FPR.add(FPR.clear(summary),
        `At ${fmtT(x.high_risk)}: ${FPR.int(o.high_risk)} high risk${exp(e && e.high_risk)} · `
        + `at ${fmtT(x.elevated)}: ${FPR.int(o.flagged)} flagged in total${exp(e && e.flagged)}.`);
      const points = [...new Set([x.high_risk, x.elevated, 1.0, 0.75, 0.5].map((t) => Math.round(t * 100) / 100))]
        .sort((a, b) => b - a);
      FPR.clear(tbody);
      for (const t of points) {
        const mark = t === x.high_risk ? "high risk" : t === x.elevated ? "elevated" : null;
        const ex = FPR.tiers.expectedAtOrAbove(r, reference, t);
        FPR.add(tbody, el("tr", { class: mark ? "is-current" : null },
          el("td", {}, `at ${fmtT(t)}`, mark ? el("span", { class: "muted small" }, ` (${mark})`) : null),
          el("td", { class: "num" }, FPR.int(FPR.tiers.atOrAbove(r, t))),
          el("td", { class: "num" }, reference ? `about ${FPR.tiers.fmtExpected(ex.value)}` : "–")));
      }
      const d = FPR.tiers.defaults();
      reset.disabled = x.elevated === d.elevated && x.high_risk === d.high_risk;
      apply.disabled = x.elevated === r.thresholds.elevated && x.high_risk === r.thresholds.high_risk;
    }

    const step = (v) => Math.round(Number(v) * 20) / 20;
    sElev.addEventListener("input", () => {
      x.elevated = step(sElev.value);
      if (x.elevated >= x.high_risk) { x.high_risk = Math.min(top, step(x.elevated + 0.05)); sHigh.value = String(x.high_risk); }
      if (x.elevated >= x.high_risk) { x.elevated = step(x.high_risk - 0.05); sElev.value = String(x.elevated); }
      draw();
    });
    sHigh.addEventListener("input", () => {
      x.high_risk = step(sHigh.value);
      if (x.high_risk <= x.elevated) { x.elevated = Math.max(0.05, step(x.high_risk - 0.05)); sElev.value = String(x.elevated); }
      if (x.high_risk <= x.elevated) { x.high_risk = step(x.elevated + 0.05); sHigh.value = String(x.high_risk); }
      draw();
    });
    reset.addEventListener("click", () => {
      Object.assign(x, FPR.tiers.defaults());
      sElev.value = String(x.elevated);
      sHigh.value = String(x.high_risk);
      draw();
    });
    apply.addEventListener("click", async () => {
      apply.disabled = true;
      reset.disabled = true;
      FPR.add(FPR.clear(status), el("span", { class: "spinner", "aria-hidden": "true" }), "Re-scoring with the new thresholds…");
      try {
        await FPR.rescore({ elevated: x.elevated, high_risk: x.high_risk });
      } catch (err) {
        FPR.add(FPR.clear(status), el("span", { class: "is-error" }, err.message));
        draw();
      }
    });
    draw();

    const custom = r.thresholds.elevated !== FPR.tiers.defaults().elevated
      || r.thresholds.high_risk !== FPR.tiers.defaults().high_risk;
    return el("section", { class: "card explore", id: opts.id, "aria-labelledby": `${opts.id}-title` },
      el("div", { class: "card-head" },
        el("h2", { id: `${opts.id}-title` }, "Explore thresholds"),
        el("span", { class: "hint" }, custom ? `applied now: elevated ${fmtT(r.thresholds.elevated)}, high risk `
          + `${fmtT(r.thresholds.high_risk)} (custom)` : "counts update as you move the sliders; nothing is re-scored")),
      el("div", { class: "explore-grid" },
        el("div", { class: "explore-sliders" },
          el("label", { class: "field", for: sHigh.id }, el("span", {}, "High risk at or above ", vHigh), sHigh),
          el("label", { class: "field", for: sElev.id }, el("span", {}, "Elevated at or above ", vElev), sElev),
          summary,
          el("div", { class: "btn-row" }, reset, apply),
          status),
        el("div", { class: "table-wrap" }, el("table", { class: "explore-table" },
          el("caption", { class: "visually-hidden" }, "Games at or above each threshold, observed and expected by chance"),
          el("thead", {}, el("tr", {}, el("th", {}, "Threshold"), el("th", { class: "num" }, "Games in this upload"),
            el("th", { class: "num" }, "Expected by chance"))),
          tbody))),
      el("p", { class: "caption" }, "The rest of the app keeps the applied thresholds until you press Apply, which "
        + "re-scores the event locally with the new values."));
  };
})(window.FPR);
