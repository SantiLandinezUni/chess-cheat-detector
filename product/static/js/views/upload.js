// Screen 1: Upload. Drag and drop or file picker, "Load demo event", the "Show player names from the file"
// switch (off by default), the note that files are not stored, and a short "For organisers" section.
"use strict";

(function (FPR) {
  const { el } = FPR;

  const DEMO_MISSING = "Demo event not available on this machine: copy it from the cluster, see README "
    + "(\"Run the product demo on your laptop\").";
  const DEMO_FETCH = "mkdir -p data/demo\nscp rust:chess-cheat-detector/data/demo/demo_event.pgn data/demo/";

  FPR.views.upload = function renderUpload(main, params) {
    const h = FPR.state.health;
    const limits = h ? h.limits : { max_upload_mb: 20, max_games: 5000 };
    let file = null;
    let busy = false;

    const fileInput = el("input", { type: "file", accept: ".pgn,application/x-chess-pgn,text/plain", class: "visually-hidden", id: "pgn-file" });
    const fileLine = el("div", { class: "dz-file", "aria-live": "polite" });
    const status = el("div", { class: "status", role: "status", "aria-live": "polite" });
    const names = el("input", { type: "checkbox", id: "show-names" });
    const scoreBtn = el("button", { class: "btn btn-primary", type: "button", disabled: true }, "Score this file");
    const demoBtn = el("button", { class: "btn", type: "button" }, "Load demo event");

    const drop = el("div", { class: "dropzone", role: "button", tabindex: "0", "aria-describedby": "dz-sub",
      "aria-label": "Choose a PGN file, or drop one here" },
      el("div", { class: "dz-title" }, "Drop a PGN file here, or click to choose one"),
      el("div", { class: "dz-sub", id: "dz-sub" },
        `One event per file, with clock times ([%clk]). Up to ${limits.max_upload_mb} MB and ${FPR.int(limits.max_games)} games.`),
      fileLine);
    const lichessHint = el("p", { class: "muted small upload-hint" },
      "Try your own games: on lichess.org, export a game or a tournament as PGN with clock times.");

    function pick(f) {
      if (!f) return;
      file = f;
      FPR.add(FPR.clear(fileLine), `${f.name} · ${(f.size / 1024 / 1024).toFixed(f.size < 1024 * 1024 ? 2 : 1)} MB`);
      scoreBtn.disabled = busy;
      setStatus("");
      if (f.size > limits.max_upload_mb * 1024 * 1024) {
        setStatus(`This file is larger than ${limits.max_upload_mb} MB. Split the event into smaller files.`, true);
        scoreBtn.disabled = true;
      }
    }

    function setStatus(message, isError, extra) {
      FPR.clear(status);
      status.classList.toggle("is-error", !!isError);
      if (isError) status.setAttribute("role", "alert");
      else status.setAttribute("role", "status");
      if (message) FPR.add(status, message);
      if (extra) FPR.add(status, extra);
    }

    function setBusy(on, what) {
      busy = on;
      scoreBtn.disabled = on || !file;
      demoBtn.disabled = on;
      if (on) setStatus("", false, el("span", {}, el("span", { class: "spinner", "aria-hidden": "true" }), what));
    }

    async function run(kind) {
      setBusy(true, kind === "demo" ? "Scoring the demo event…" : "Scoring the games… large events take a few seconds.");
      try {
        const result = kind === "demo" ? await FPR.api.demo() : await FPR.api.scoreFile(file, names.checked);
        FPR.state.result = result;
        // the File stays in this tab's memory so "Apply" in the threshold explorer can re-score it
        FPR.state.source = kind === "demo"
          ? { kind: "demo", name: result.demo && result.demo.source === "synthetic" ? "Synthetic demo event" : "Demo event" }
          : { kind: "file", name: file.name, file, showNames: names.checked };
        FPR.state.explore = null;
        FPR.state.filters = { timeClass: "all", tier: "all", search: "", limit: 200 };
        FPR.state.playerFilters = null;
        location.hash = "#/overview";
      } catch (e) {
        if (kind === "demo" && e.status === 404) {
          setStatus(DEMO_MISSING, true, el("pre", {}, e.fetchHint || DEMO_FETCH));
        } else {
          setStatus(errorText(e), true, e.fetchHint ? el("pre", {}, e.fetchHint) : null);
        }
        status.scrollIntoView({ block: "nearest" });
      } finally {
        setBusy(false);
      }
    }

    function errorText(e) {
      if (e.status === 413) return `Too large: ${e.message}. Split the event into smaller files.`;
      if (e.status === 422) return `The upload was refused: ${e.message}.`;
      return e.message;
    }

    fileInput.addEventListener("change", () => pick(fileInput.files[0]));
    drop.addEventListener("click", () => fileInput.click());
    drop.addEventListener("keydown", (ev) => {
      if (ev.key === "Enter" || ev.key === " ") { ev.preventDefault(); fileInput.click(); }
    });
    drop.addEventListener("dragover", (ev) => { ev.preventDefault(); drop.classList.add("is-over"); });
    drop.addEventListener("dragleave", () => drop.classList.remove("is-over"));
    drop.addEventListener("drop", (ev) => {
      ev.preventDefault();
      drop.classList.remove("is-over");
      if (ev.dataTransfer.files.length) pick(ev.dataTransfer.files[0]);
    });
    scoreBtn.addEventListener("click", () => file && run("file"));
    demoBtn.addEventListener("click", () => run("demo"));

    const pricing = (h && h.pricing) || { per_1000_games_eur: 1, live_events: "monthly minimum" };

    FPR.add(main,
      el("section", { class: "hero" },
        el("h1", {}, "Screen an event for fair-play review"),
        el("p", {}, "Upload the games of a tournament as PGN. Every game is scored from its move timing and "
          + "ranked, so your arbiter starts with the games most worth a closer look.")),
      params.notice ? el("div", { class: "note" }, FPR.icon("info"), el("span", {}, params.notice)) : null,
      el("div", { class: "grid grid-upload" },
        el("section", { class: "card", "aria-labelledby": "upload-title" },
          el("div", { class: "card-head" }, el("h2", { id: "upload-title" }, "Upload games")),
          el("label", { for: "pgn-file", class: "visually-hidden" }, "PGN file"),
          fileInput,
          drop,
          lichessHint,
          el("div", { class: "upload-options" },
            el("label", { class: "switch", for: "show-names" }, names, el("span", { class: "track", "aria-hidden": "true" }),
              el("span", {}, el("strong", {}, "Show player names from the file"),
                el("span", { class: "muted small", id: "names-hint" },
                  " Off by default: players appear as anonymous references, stable within this upload only. "
                  + "The demo event is always anonymous."))),
            el("div", { class: "note" }, FPR.icon("lock"),
              el("span", {}, "Files are processed in memory and never stored. Results live only in this browser tab: "
                + "reloading or closing it discards them."))),
          el("div", { class: "btn-row btn-row-spaced" }, scoreBtn, el("span", { class: "muted small" }, "or"), demoBtn),
          h && h.demo_available === false ? el("p", { class: "muted small demo-missing" }, FPR.icon("info"),
            ` ${DEMO_MISSING}`) : null,
          h && h.demo_source === "synthetic" ? el("p", { class: "muted small demo-source" }, FPR.icon("info"),
            " On this machine the demo is the synthetic event: simulated games, some players simulated with engine-like "
            + "timing, not real players.") : null,
          status),
        el("aside", { class: "card organisers", "aria-labelledby": "org-title" },
          el("h2", { id: "org-title" }, "For organisers"),
          el("div", { class: "block" },
            el("h3", {}, "What it does"),
            el("ul", {},
              el("li", {}, "Scores every game with clock times against Lichess players of the same rating band and time control."),
              el("li", {}, "Ranks games and players into a short review queue: high risk, elevated, normal, not scored."),
              el("li", {}, "Shows why: the timing terms behind each score and how the score built up move by move."))),
          el("div", { class: "block" },
            el("h3", {}, "Decision support, not a verdict"),
            el("p", { class: "muted small" }, "A high score is a reason for your arbiter to review a game, never proof that "
              + "a player cheated. The arbiter decides; no decision is taken automatically (GDPR Art. 22).")),
          el("div", { class: "block" },
            el("h3", {}, "Pricing (illustrative)"),
            el("div", { class: "price" }, `€${pricing.per_1000_games_eur} per 1,000 games scored`),
            el("p", { class: "muted small" }, `With a ${pricing.live_events} for live events. An illustration from our `
              + "business case, not an offer.")))));

  };
})(window.FPR);
