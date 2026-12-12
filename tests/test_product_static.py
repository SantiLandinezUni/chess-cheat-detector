"""Product front end: our JavaScript passes `node --check` (skipped without node); vendored libraries ship
with their licence and are listed in product/static/vendor/README.md."""

import re
import shutil
import subprocess
from pathlib import Path

import pytest

STATIC = Path(__file__).resolve().parents[1] / "product" / "static"
JS = sorted(p for p in STATIC.rglob("*.js") if "vendor" not in p.parts) if STATIC.exists() else []


@pytest.mark.skipif(shutil.which("node") is None, reason="node not installed")
@pytest.mark.skipif(not JS, reason="no front-end JavaScript yet")
@pytest.mark.parametrize("path", JS, ids=[p.name for p in JS])
def test_node_check(path):
    result = subprocess.run(["node", "--check", str(path)], capture_output=True, text=True)
    assert result.returncode == 0, result.stderr


VENDORED = {"swagger-ui": ("swagger-ui-bundle.js", "LICENSE"), "chart.js": ("chart.umd.min.js", "LICENSE.md")}


@pytest.mark.parametrize("folder", sorted(VENDORED))
def test_vendored_library_has_its_licence(folder):
    lib, licence = VENDORED[folder]
    assert (STATIC / "vendor" / folder / lib).is_file()
    assert (STATIC / "vendor" / folder / licence).is_file()
    assert f"`{folder}/`" in (STATIC / "vendor" / "README.md").read_text(encoding="utf-8")


@pytest.mark.parametrize("page", ["index.html", "docs.html"])
def test_pages_follow_the_csp(page):
    """No inline script or style attribute (blocked by default-src 'self'); every asset is local and exists."""
    html = (STATIC / page).read_text(encoding="utf-8")
    assert not re.search(r"<script(?![^>]*\bsrc=)[^>]*>", html), "inline <script>"
    assert not re.search(r"<style\b|\sstyle=", html), "inline style"
    assets = re.findall(r'(?:src|href)="([^"#][^"]*)"', html)
    assert assets
    for a in assets:
        assert a.startswith("/static/"), f"non-local asset {a}"
        assert (STATIC / a.removeprefix("/static/")).is_file(), f"missing {a}"


def test_scripts_build_dom_safely_and_store_nothing():
    """Names come from uploaded files: text goes into the DOM as text, and results stay in memory."""
    for path in JS:
        code = path.read_text(encoding="utf-8")
        code_only = re.sub(r"^\s*//.*$", "", code, flags=re.MULTILINE)
        for bad in ("innerHTML", "outerHTML", "insertAdjacentHTML", "document.write", "localStorage",
                    "sessionStorage", "document.cookie", "eval(", "new Function"):
            assert bad not in code_only, f"{path.name} uses {bad}"


CSV_CHECK = r"""
const fs = require("fs"), vm = require("vm");
const ctx = { console };
ctx.window = ctx;
vm.createContext(ctx);
for (const f of process.argv.slice(2, 4)) vm.runInContext(fs.readFileSync(f, "utf8"), ctx, { filename: f });
const term = (feature, value) => ({ feature, value, baseline_p50: 1, z: -2, term: 2, contribution: 0.25 });
const player = (color, ref, name, score, tier) => ({
  color, player_ref: ref, name, elo: 1700, band_label: "1600-1799", risk_score: score, tier, confidence: 0.75,
  n_moves: 30, n_timed_moves: 30, n_low_clock_moves: 6, not_scored_label: score === null ? "No clock times" : null,
  main_reason: score === null ? null : "Unusually even move times, \"quoted\"",
  terms: score === null ? [] : [term("move_time_cv", 0.1), term("share_moves_under_2s", 0.2), term("move_time_cv_low_clock", 0.3)],
  first_crossing_ply: { elevated: 21, high_risk: null } });
const game = (i, tier, white, black) => ({ rank: i, index: i, game_ref: "u000000" + i, status: "scored", risk_score: 1.2, tier,
  headers: { event: i === 1 ? "=HYPERLINK(\"x\")" : "Open, Round A", round: "-1", date: "2026.01.02", time: "10:00:00",
             time_control: "180+2", time_class: "blitz", result: "1-0", termination: "Normal" },
  players: { white, black } });
const result = (pseudonymised) => ({
  pseudonymised, rule_version: "timing-z-v1", generated_at: "2026-12-11T10:00:00Z",
  thresholds: { elevated: 0.75, high_risk: 1.0 }, baselines: { file: "b.parquet", months: ["2026-10"] },
  summary: {}, players: [{ player_ref: "aaa", flagged: 1, repeated: false }, { player_ref: "bbb", flagged: 0, repeated: false }],
  games: [game(1, "high_risk", player("w", "aaa", "@Alba, Fakename", 1.2, "high_risk"), player("b", "bbb", "Bruno", 0.1, "normal")),
          game(2, "not_scored", player("w", "bbb", "Bruno", null, "not_scored"), player("b", "aaa", "@Alba, Fakename", null, "not_scored"))] });
const out = {};
for (const pseudo of [true, false]) for (const flagged of [false, true]) out[`${pseudo}-${flagged}`] = ctx.FPR.csv.build(result(pseudo), flagged);
process.stdout.write(JSON.stringify(out));
"""


@pytest.mark.skipif(shutil.which("node") is None, reason="node not installed")
def test_csv_export(tmp_path):
    """FPR.csv.build: BOM + CRLF, two rows per game, name column only when names are shown, formulas defused."""
    import csv
    import io
    import json

    script = tmp_path / "csv_check.js"
    script.write_text(CSV_CHECK, encoding="utf-8")
    run = subprocess.run(["node", str(script), str(STATIC / "js" / "util.js"), str(STATIC / "js" / "export.js")],
                         capture_output=True, text=True)
    assert run.returncode == 0, run.stderr
    out = json.loads(run.stdout)
    for key, text in out.items():
        assert text.startswith("﻿"), key
        assert "\r\n" in text and "\n" not in text.replace("\r\n", ""), key
        rows = list(csv.DictReader(io.StringIO(text.removeprefix("﻿"), newline="")))
        pseudo, flagged = key.split("-")
        assert len(rows) == (2 if flagged == "true" else 4), key
        assert ("name" in rows[0]) is (pseudo == "false"), key
        assert [r["color"] for r in rows[:2]] == ["white", "black"]
        assert rows[0]["event"] == "'=HYPERLINK(\"x\")"        # formula defused, quotes escaped
        assert rows[0]["round"] == "'-1"
        assert rows[0]["main_reason"] == 'Unusually even move times, "quoted"'
        assert rows[0]["move_time_cv_contribution"] == "0.25"
        assert rows[0]["first_ply_high_risk"] == ""
        assert rows[0]["player_flagged_in_upload"] == "1"
        if pseudo == "false":
            assert rows[0]["name"] == "'@Alba, Fakename"
        else:
            assert "Alba" not in text and "Bruno" not in text
        if flagged == "false":
            assert rows[2]["not_scored_reason"] == "No clock times" and rows[2]["risk_score"] == ""


def test_views_append_through_the_null_safe_helper():
    """Native Node.append(null) prints the text "null": DOM children go through el() or FPR.add (FormData is fine)."""
    for path in JS:
        code = re.sub(r"^\s*//.*$", "", path.read_text(encoding="utf-8"), flags=re.MULTILINE)
        for m in re.finditer(r"(\w+)\.append\(", code):
            assert m.group(1) == "form", f"{path.name}: {m.group(0)} (use FPR.add)"


def test_next_check_texts_are_decision_support():
    """"What to check next" lines: one per flag reason, no wording that says a player cheated."""
    code = (STATIC / "js" / "util.js").read_text(encoding="utf-8")
    block = code[code.index("FPR.NEXT_CHECKS"):code.index("FPR.REASON_SHORT")]
    for reason in ("move_time_cv:", "share_moves_under_2s:", "move_time_cv_low_clock:"):
        assert reason in block
    assert not re.search(r"cheat|engine user|guilty", block, re.IGNORECASE)
