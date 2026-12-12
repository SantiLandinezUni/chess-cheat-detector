// Charts (Chart.js 4, vendored). Specs from the dataviz reference: bars <= 24px with 4px rounded data
// ends, 2px lines, >= 8px markers with a 2px surface ring, hairline solid grid, thresholds as 1.5px dashed
// reference lines in secondary ink that end in their name and number. Colours are read from the CSS
// custom properties, so light and dark mode use their own validated steps.
"use strict";

(function (FPR) {
  function css(name) {
    return getComputedStyle(document.documentElement).getPropertyValue(name).trim();
  }

  function theme() {
    return {
      ink: css("--ink"), ink2: css("--ink-2"), grid: css("--grid"), axis: css("--axis"), surface: css("--surface"),
      s1: css("--series-1"), s2: css("--series-2"), font: css("--font") || "system-ui",
    };
  }

  function baseOptions(t) {
    return {
      responsive: true,
      maintainAspectRatio: false,
      animation: false,
      plugins: {
        legend: { display: false },  // HTML legends beside the charts
        tooltip: {
          backgroundColor: t.surface, titleColor: t.ink, bodyColor: t.ink, borderColor: t.axis, borderWidth: 1,
          padding: 10, displayColors: true, boxPadding: 4, titleFont: { family: t.font, weight: "600" },
          bodyFont: { family: t.font },
        },
      },
    };
  }

  function axis(t, title) {
    return {
      grid: { color: t.grid, lineWidth: 1, drawTicks: false },
      border: { color: t.axis },
      ticks: { color: t.ink2, padding: 6, font: { family: t.font, size: 11 } },
      title: title ? { display: true, text: title, color: t.ink2, font: { family: t.font, size: 12 } } : undefined,
    };
  }

  function track(chart) {
    FPR.state.charts.push(chart);
    return chart;
  }

  FPR.destroyCharts = function destroyCharts() {
    for (const c of FPR.state.charts) c.destroy();
    FPR.state.charts = [];
    for (const f of FPR.state.cleanup) f();
    FPR.state.cleanup = [];
  };

  function dashed(ctx, t, x1, y1, x2, y2) {
    ctx.save();
    ctx.strokeStyle = t.ink2;
    ctx.lineWidth = 1.5;
    ctx.setLineDash([6, 4]);
    ctx.beginPath();
    ctx.moveTo(x1, y1);
    ctx.lineTo(x2, y2);
    ctx.stroke();
    ctx.restore();
  }

  function text(ctx, t, s, x, y, align, baseline, weight) {
    ctx.save();
    ctx.fillStyle = t.ink2;
    ctx.font = `${weight || 500} 11px ${t.font}`;
    ctx.textAlign = align;
    ctx.textBaseline = baseline;
    ctx.fillText(s, x, y);
    ctx.restore();
  }

  /** Histogram axis end: max(2.0, the highest non-empty bin's upper edge), and always one bin past the high-risk line. */
  FPR.histogramMax = function histogramMax(bins, thresholds) {
    const width = bins.length ? bins[0].hi - bins[0].lo : 0.25;
    const used = bins.filter((b) => b.player_games > 0);
    const top = used.length ? used[used.length - 1].hi : 0;
    const pastHigh = Math.ceil(thresholds.high_risk / width - 1e-9) * width + width;
    return Math.max(2.0, top, pastHigh);
  };

  // ---------- score histogram: scored player-games per 0.25 bin, both thresholds as reference lines ----------
  FPR.histogram = function histogram(canvas, allBins, thresholds) {
    const t = theme();
    const width = allBins.length ? allBins[0].hi - allBins[0].lo : 0.25;
    const axisMax = FPR.histogramMax(allBins, thresholds);
    const bins = allBins.filter((b) => b.hi <= axisMax + 1e-9);
    const thresholdLines = {
      id: "thresholdLines",
      afterDatasetsDraw(chart) {
        const x = chart.scales.x, y = chart.scales.y, ctx = chart.ctx, area = chart.chartArea;
        const step = x.getPixelForValue(1) - x.getPixelForValue(0);
        const at = (v) => x.getPixelForValue(0) - step / 2 + (v / width) * step;
        // labels sit in the padding above the plot, one row each, to the right of their line; a label that would
        // run past the right edge goes left of its line, and none starts left of the plot (so never on the y axis)
        const lines = [["Elevated", thresholds.elevated, area.top - 30], ["High risk", thresholds.high_risk, area.top - 16]];
        for (const [name, v, rowY] of lines) {
          const px = at(v);
          dashed(ctx, t, px, rowY, px, y.bottom);
          const label = `${name} ${FPR.score(v)}`;
          ctx.save();
          ctx.font = `600 11px ${t.font}`;
          const w = ctx.measureText(label).width || 0;
          ctx.restore();
          let lx = px + 5;
          if (lx + w > area.right) lx = px - 5 - w;
          lx = Math.max(lx, area.left + 4);
          text(ctx, t, label, lx, rowY, "left", "top", 600);
        }
      },
    };
    return track(new Chart(canvas, {
      type: "bar",
      data: {
        labels: bins.map((b) => `${b.lo.toFixed(2)}–${b.hi.toFixed(2)}`),
        datasets: [{
          label: "Player-games", data: bins.map((b) => b.player_games), backgroundColor: t.s1,
          maxBarThickness: 24, borderRadius: { topLeft: 4, topRight: 4, bottomLeft: 0, bottomRight: 0 },
          borderSkipped: "start", categoryPercentage: 0.9, barPercentage: 0.9,
        }],
      },
      options: {
        ...baseOptions(t),
        layout: { padding: { top: 34 } },
        scales: {
          x: { ...axis(t, "Risk score"), grid: { display: false }, ticks: { ...axis(t).ticks, maxRotation: 0, autoSkip: true, autoSkipPadding: 12 } },
          y: { ...axis(t, "Player-games"), beginAtZero: true, ticks: { ...axis(t).ticks, precision: 0 } },
        },
        plugins: {
          ...baseOptions(t).plugins,
          tooltip: { ...baseOptions(t).plugins.tooltip, displayColors: false,
            callbacks: { title: (items) => `Score ${items[0].label}`, label: (item) => `${FPR.int(item.raw)} player-games` } },
        },
      },
      plugins: [thresholdLines],
    }));
  };

  // ---------- games by time class: one series, value at the bar tip ----------
  FPR.timeClassBars = function timeClassBars(canvas, rows) {
    const t = theme();
    const tipLabels = {
      id: "tipLabels",
      afterDatasetsDraw(chart) {
        const meta = chart.getDatasetMeta(0);
        meta.data.forEach((bar, i) => text(chart.ctx, t, FPR.int(rows[i].games), bar.x + 6, bar.y, "left", "middle", 600));
      },
    };
    return track(new Chart(canvas, {
      type: "bar",
      data: {
        labels: rows.map((r) => r.time_class),
        datasets: [{
          label: "Games", data: rows.map((r) => r.games), backgroundColor: t.s1, maxBarThickness: 24,
          borderRadius: { topRight: 4, bottomRight: 4, topLeft: 0, bottomLeft: 0 }, borderSkipped: "start",
        }],
      },
      options: {
        ...baseOptions(t),
        indexAxis: "y",
        layout: { padding: { right: 48 } },
        scales: {
          x: { ...axis(t, "Games"), beginAtZero: true, ticks: { ...axis(t).ticks, precision: 0 } },
          y: { ...axis(t), grid: { display: false } },
        },
        plugins: {
          ...baseOptions(t).plugins,
          tooltip: { ...baseOptions(t).plugins.tooltip, displayColors: false, callbacks: {
            label: (item) => {
              const r = rows[item.dataIndex];
              return [`${FPR.int(r.games)} games, ${FPR.int(r.games_scored)} scored`,
                `${FPR.int(r.high_risk)} high risk, ${FPR.int(r.elevated)} elevated`];
            } } },
        },
      },
      plugins: [tipLabels],
    }));
  };

  // ---------- suspicion timeline: running score of both players by ply ----------
  FPR.timeline = function timeline(canvas, game, thresholds) {
    const t = theme();
    const players = [["w", game.players.white, t.s1], ["b", game.players.black, t.s2]];
    const datasets = [];
    let maxY = thresholds.high_risk * 1.25;
    for (const [color, p, hue] of players) {
      const pts = (p.running || []).filter((r) => r.risk_score !== null).map((r) => ({ x: r.ply, y: r.risk_score }));
      pts.forEach((pt) => { maxY = Math.max(maxY, pt.y * 1.1); });
      datasets.push({
        label: `${FPR.SIDE[color]} · ${FPR.playerText(p)}`, data: pts, borderColor: hue, backgroundColor: hue,
        borderWidth: 2, pointRadius: 0, pointHoverRadius: 5, pointHoverBorderWidth: 2, pointHoverBorderColor: t.surface,
        tension: 0, borderJoinStyle: "round", borderCapStyle: "round", side: color, kind: "line",
      });
    }
    // first-crossing markers: >= 8px dot with a 2px surface ring
    for (const [color, p, hue] of players) {
      const marks = [];
      for (const [name, label] of [["elevated", "Elevated"], ["high_risk", "High risk"]]) {
        const ply = p.first_crossing_ply[name];
        if (ply === null || ply === undefined) continue;
        const pt = (p.running || []).find((r) => r.ply === ply);
        if (pt) marks.push({ x: ply, y: pt.risk_score, label });
      }
      if (marks.length) {
        datasets.push({
          type: "scatter", label: `${FPR.SIDE[color]} first crossings`, data: marks, backgroundColor: hue,
          borderColor: t.surface, borderWidth: 2, pointRadius: 6, pointHoverRadius: 7, side: color, kind: "cross",
        });
      }
    }
    const lastPly = game.n_plies || 1;

    const overlay = {
      id: "timelineOverlay",
      beforeDatasetsDraw(chart) {
        const x = chart.scales.x, y = chart.scales.y, ctx = chart.ctx;
        // reference lines under the data lines, full plot width, name and number at the left end
        for (const [name, v] of [["Elevated", thresholds.elevated], ["High risk", thresholds.high_risk]]) {
          const py = y.getPixelForValue(v);
          dashed(ctx, t, x.left, py, x.right, py);
          text(ctx, t, `${name} ${FPR.score(v)}`, x.left + 6, py - 3, "left", "bottom", 600);
        }
        // crosshair at the hovered ply
        const active = chart.tooltip && chart.tooltip.getActiveElements();
        if (active && active.length) {
          const px = active[0].element.x;
          ctx.save();
          ctx.strokeStyle = t.axis;
          ctx.lineWidth = 1;
          ctx.beginPath();
          ctx.moveTo(px, y.top);
          ctx.lineTo(px, y.bottom);
          ctx.stroke();
          ctx.restore();
        }
      },
      afterDatasetsDraw(chart) {
        // direct end labels (orange is below 3:1 on light: labels + table view are the relief); skipped
        // when the two ends are too close to label apart (the legend and tooltip carry identity then)
        const ends = [];
        chart.data.datasets.forEach((ds, i) => {
          if (ds.kind !== "line" || !ds.data.length) return;
          const pt = chart.getDatasetMeta(i).data[ds.data.length - 1];
          ends.push({ x: pt.x, y: pt.y, s: FPR.SIDE[ds.side] });
        });
        if (ends.length === 2 && Math.abs(ends[0].y - ends[1].y) < 14) return;
        for (const e of ends) text(chart.ctx, t, e.s, e.x + 8, e.y, "left", "middle", 650);
      },
    };

    return track(new Chart(canvas, {
      type: "line",
      data: { datasets },
      options: {
        ...baseOptions(t),
        parsing: false,
        layout: { padding: { right: 52, top: 8 } },
        interaction: { mode: "nearest", axis: "x", intersect: false },
        scales: {
          x: { ...axis(t, "Ply (half-move)"), type: "linear", min: 1, max: lastPly, ticks: { ...axis(t).ticks, precision: 0 } },
          y: { ...axis(t, "Running risk score"), min: 0, suggestedMax: Math.min(5, maxY) },
        },
        plugins: {
          ...baseOptions(t).plugins,
          tooltip: { ...baseOptions(t).plugins.tooltip, callbacks: {
            title: (items) => (items.length && items[0].raw ? `Ply ${items[0].raw.x} (${FPR.plyLabel(items[0].raw.x)})` : ""),
            label: (item) => {
              const ds = item.dataset;
              if (ds.kind === "cross") return `${FPR.SIDE[ds.side]} first reached ${item.raw.label.toLowerCase()} (${FPR.score(item.raw.y)})`;
              return `${ds.label}: ${FPR.score(item.raw.y)}`;
            } } },
        },
      },
      plugins: [overlay],
    }));
  };
})(window.FPR);
