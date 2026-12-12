"""Product front end rendered in jsdom (tests/ui/render_screens.js) against real API responses.

Every screen (fresh load, upload, overview, queue, players, export, method, every game, every player) must render
with no JS error and without "null", "undefined" or "NaN" in its text or attributes. Runs the fixture with names
shown and pseudonymised, the demo event when data/demo/demo_event.pgn exists, and a missing demo. Also checks the
event title, the result line, expected-by-chance counts (against a hand calculation), the threshold explorer and
"What to check next".

Needs node >= 18 and jsdom (NODE_PATH pointing at a node_modules that has it); skipped otherwise. On the cluster
it runs inside srun (the demo file is under data/), with node from the EESSI module:
    source cluster/env.sh && module load nodejs/20.9.0-GCCcore-13.2.0
    NODE_PATH=~/chess/tmp/jsdom-env/node_modules PYTHONPATH=. pytest tests/test_product_ui.py
"""

import json
import re
import shutil
import subprocess
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

import product.app as app_module
from product.settings import repo_path

ROOT = Path(__file__).resolve().parents[1]
STATIC = ROOT / "product" / "static"
SCRIPT = ROOT / "tests" / "ui" / "render_screens.js"
FIXTURE = ROOT / "tests" / "fixtures" / "product_small.pgn"
UI_OPTIONS = {"include_moves": "true", "include_running": "true"}
REFERENCE = ROOT / "product" / "reference" / "tier_shares_serving_v2.json"


def _jsdom_available() -> bool:
    if shutil.which("node") is None:
        return False
    found = subprocess.run(["node", "-e", "require.resolve('jsdom')"], capture_output=True, cwd=ROOT)
    return found.returncode == 0


pytestmark = pytest.mark.skipif(not _jsdom_available(), reason="node or jsdom not available")


def _responses(tmp_path: Path) -> dict[str, Path]:
    client = TestClient(app_module.app)
    out = {}
    pgn = FIXTURE.read_bytes()
    for label, pseudonymise in (("fixture-names", "false"), ("fixture-pseudonymised", "true")):
        r = client.post("/api/v1/score", files={"file": ("event.pgn", pgn, "application/x-chess-pgn")},
                        data={**UI_OPTIONS, "pseudonymise": pseudonymise})
        assert r.status_code == 200, r.text
        out[label] = tmp_path / f"{label}.json"
        out[label].write_text(r.text, encoding="utf-8")
    if repo_path(app_module.settings["demo"]["pgn"]).is_file():
        r = client.post("/api/v1/demo", data=UI_OPTIONS)
        assert r.status_code == 200, r.text
        assert r.json()["demo"]["source"] == "real"
        out["demo"] = tmp_path / "demo.json"
        out["demo"].write_text(r.text, encoding="utf-8")
    # the synthetic demo, as on a fresh clone: hide the real file for this one request
    real = app_module.settings["demo"]["pgn"]
    app_module.settings["demo"]["pgn"] = str(tmp_path / "no_real_demo.pgn")
    try:
        r = client.post("/api/v1/demo", data=UI_OPTIONS)
    finally:
        app_module.settings["demo"]["pgn"] = real
    assert r.status_code == 200, r.text
    assert r.json()["demo"]["source"] == "synthetic"
    out["synthetic"] = tmp_path / "synthetic.json"
    out["synthetic"].write_text(r.text, encoding="utf-8")
    health = tmp_path / "health.json"
    health.write_text(client.get("/api/v1/health").text, encoding="utf-8")
    out["_health"] = health
    return out


@pytest.fixture(scope="module")
def rendered(tmp_path_factory):
    tmp = tmp_path_factory.mktemp("ui")
    files = _responses(tmp)
    health = files.pop("_health")
    run = subprocess.run(["node", str(SCRIPT), str(STATIC), str(health), *[f"{k}={v}" for k, v in files.items()]],
                         capture_output=True, text=True, cwd=ROOT, timeout=900)
    assert run.returncode == 0, run.stderr[-3000:]
    out = {s["label"]: s for s in json.loads(run.stdout)["sessions"]}
    for label, f in files.items():
        out[label]["response"] = json.loads(f.read_text(encoding="utf-8"))
    return out


def sessions(rendered):
    """The full sessions (every screen visited), without the one-screen missing-demo session."""
    return {k: v for k, v in rendered.items() if k != "demo-missing"}


def test_every_screen_renders_without_errors(rendered):
    for label, s in rendered.items():
        assert s["errors"] == [], (label, s["errors"][:5])
    for label, s in sessions(rendered).items():
        c = s["checks"]
        assert c["game_failures"] == 0 and c["player_failures"] == 0, label
        assert s["screens"] >= 10 + c["games_rendered"] + c["players_rendered"], label


def test_no_null_or_undefined_text(rendered):
    for label, s in rendered.items():
        assert s["bad_text"] == [], (label, s["bad_text"][:10])


def test_method_page_works_before_any_upload(rendered):
    for s in sessions(rendered).values():
        c = s["checks"]
        assert c["method_link_enabled_before_upload"] is True
        assert c["method_before_upload_h1"] == "How scores work"
        assert c["disabled_links_before_upload"] == 4      # overview, queue, players, export
        assert c["after_upload"] == "#/overview"


def test_histogram_axis_and_threshold_labels(rendered):
    for label, s in sessions(rendered).items():
        c = s["checks"]
        axis_max = c["histogram_axis_max"]
        assert axis_max >= 2.0 and abs(axis_max / 0.25 - round(axis_max / 0.25)) < 1e-9
        assert c["histogram_bins"] == round(axis_max / 0.25), label
        drawn = {d["s"] for d in c["histogram_labels"]}
        assert drawn == {"Elevated 0.75", "High risk 1.00"}, label
        assert c["histogram_labels_inside_plot"], label           # never over the y-axis ticks
        assert len({d["y"] for d in c["histogram_labels"]}) == 2   # one row each: the labels never overlap


def test_queue_side_markers_and_confidence_fill(rendered):
    for label, s in sessions(rendered).items():
        c = s["checks"]
        assert c["queue_side_tags"] > 0, label
        assert all(w.endswith("%") for w in c["queue_meter_fill_widths"]), label


# ---------- 1. demo event missing on this machine ----------

def test_missing_demo_is_explained_in_the_page(rendered):
    c = rendered["demo-missing"]["checks"]
    message = "Demo event not available on this machine: copy it from the cluster, see README"
    assert message in c["note_before_click"]                  # health says demo_available: false
    assert c["status"].startswith(message) and "scp rust:" in c["status"]
    assert c["status_role"] == "alert" and c["status_is_error"] is True
    assert c["hash"] == ""                                    # stays on the upload screen


# ---------- 2. result line kept apart from the tier ----------

def test_game_page_result_line(rendered):
    for label, s in sessions(rendered).items():
        c = s["checks"]
        assert re.fullmatch(r"Result: (1-0|0-1|1/2-1/2|\*) · Termination: [a-z ]+", c["first_game_result_line"]), label
        assert c["result_lines"] == c["games_rendered"], label
        assert c["meta_with_result"] == 0, label               # no "Result 1-0 · Normal" beside the tier badge


# ---------- 3. event title ----------

def test_event_title_for_mixed_and_single_event_files(rendered):
    c = rendered["fixture-names"]["checks"]                   # 5 Event values + 1 filled in ("Uploaded event")
    assert c["overview_h1"] == "event.pgn"
    assert c["overview_sub"].startswith("6 events in this file")
    assert c["event_bar"].count("event.pgn") == 1
    if "demo" in rendered:
        d = rendered["demo"]["checks"]                        # every game shares Event "Demo Blitz Event"
        assert d["overview_h1"] == "Demo Blitz Event Real demo"   # the name, then the demo-source pill
        assert "events in this file" not in d["overview_sub"] + d["event_bar"]


# ---------- 4. expected by chance ----------

def _hand_expected(n_by_class: dict[str, int], t: float) -> float:
    """sum over classes of n x (reference games at or above t) / (reference games scored), on the 0.05 grid."""
    ref = json.loads(REFERENCE.read_text(encoding="utf-8"))["by_time_class"]
    total = 0.0
    for tc, n in n_by_class.items():
        c = ref[tc]["games_curve"]
        k, frac = divmod(round(t / c["step"], 6), 1)
        lo, hi = c["at_or_above"][int(k)], c["at_or_above"][int(k) + 1]
        total += n * (lo + (hi - lo) * frac) / c["scored"]
    return total


def test_expected_by_chance_matches_a_hand_calculation(rendered):
    c = rendered["fixture-names"]["checks"]
    # the fixture's scored games: 11 blitz and 1 bullet (tests/fixtures/make_product_small.py)
    assert c["mix_text"] == "12 scored games (11 blitz, 1 bullet)"
    mix = {"blitz": 11, "bullet": 1}
    # at 1.00, from the reference day's counts: 7,510 of 1,370,133 blitz games, 27,747 of 1,034,555 bullet games
    assert _hand_expected(mix, 1.0) == pytest.approx(11 * 7510 / 1370133 + 1 * 27747 / 1034555, rel=1e-12)
    for t in ("0.30", "0.50", "0.75", "1.00", "1.25", "0.77"):      # 0.77 is between grid points: linear
        assert c["js_expected"][t] == pytest.approx(_hand_expected(mix, float(t)), rel=1e-9), t
    # tiles: high risk = expected at 1.00; elevated = expected at 0.75 minus at 1.00
    tiles = dict(c["tile_expected"])
    assert tiles["high_risk"] == "about 0.1 expected for 12 scored games (11 blitz, 1 bullet)"
    elev = _hand_expected(mix, 0.75) - _hand_expected(mix, 1.0)
    assert tiles["elevated"] == f"about {elev:.1f} expected for 12 scored games (11 blitz, 1 bullet)"
    assert "2,941,863 scored Lichess games" in c["reference_line"]


def test_expected_by_chance_on_the_demo_uses_the_blitz_rate(rendered):
    if "demo" not in rendered:
        pytest.skip("demo file not present")
    c = rendered["demo"]["checks"]
    assert c["mix_text"] == "971 scored blitz games"
    assert c["js_expected"]["1.00"] == pytest.approx(971 * 7510 / 1370133, rel=1e-12)    # 5.32, not the all-games rate
    assert dict(c["tile_expected"])["high_risk"] == "about 5.3 expected for 971 scored blitz games"


def test_observed_counts_in_the_browser_match_the_server_tiers(rendered):
    for label, s in sessions(rendered).items():
        tg = s["response"]["summary"]["tiers_games"]
        o = s["checks"]["observed_at_configured"]
        assert (o["high_risk"], o["elevated"]) == (tg["high_risk"], tg["elevated"]), label
        games = s["response"]["games"]
        for t, n in s["checks"]["js_observed"].items():
            assert n == sum(1 for g in games if g["risk_score"] is not None and g["risk_score"] >= float(t) - 1e-9), (label, t)


# ---------- 5. threshold explorer ----------

def test_threshold_explorer_updates_live_resets_and_applies(rendered):
    for label, s in sessions(rendered).items():
        c = s["checks"]
        obs, exp = c["js_observed"], c["js_expected"]
        fmt = lambda x: "under 0.1" if x < 0.05 else (f"{x:.1f}" if x < 10 else f"{round(x):,}")
        assert c["explore_default"]["summary"] == (f"At 1.00: {obs['1.00']} high risk (about {fmt(exp['1.00'])} expected) · "
                                                   f"at 0.75: {obs['0.75']} flagged in total (about {fmt(exp['0.75'])} expected).")
        moved = c["explore_moved"]
        assert moved["summary"] == (f"At 0.50: {obs['0.50']:,} high risk (about {fmt(exp['0.50'])} expected) · "
                                    f"at 0.30: {obs['0.30']:,} flagged in total (about {fmt(exp['0.30'])} expected).")
        assert ["at 0.50 (high risk)", f"{obs['0.50']:,}", f"about {fmt(exp['0.50'])}"] in moved["rows"]
        assert c["explore_moved_state"] == {"elevated": 0.3, "high_risk": 0.5}
        # moving the sliders changes nothing else: same applied thresholds, same tiers
        assert "Thresholds: elevated 0.75, high risk 1.00" in c["event_bar_after_move"]
        assert c["queue_tier_unchanged"] == s["response"]["summary"]["tiers_games"]["high_risk"]
        assert c["explore_reset"] == c["explore_default"]
        req = c["apply_request"]                              # Apply re-scores with the explorer's values
        assert req["form"]["elevated_threshold"] == "0.75" and req["form"]["high_risk_threshold"] == "1.25"
        assert req["url"] == ("/api/v1/demo" if label in ("demo", "synthetic") else "/api/v1/score")
        assert c["queue_explorer"] is True


# ---------- 6. what to check next ----------

def test_what_to_check_next_under_each_flag_reason(rendered):
    for label, s in sessions(rendered).items():
        c = s["checks"]
        assert c["next_check_boxes"] == c["expected_next_check_boxes"] > 0, label
        assert c["next_check_lines"] == c["expected_next_check_lines"], label


# ---------- synthetic demo: labelled wherever the event name appears; upload hint ----------

SYNTHETIC_LABEL = "Synthetic demo: simulated games, some players simulated with engine-like timing, not real players"


def test_synthetic_demo_is_labelled_everywhere(rendered):
    c = rendered["synthetic"]["checks"]
    assert c["overview_h1"].startswith("Synthetic Demo Event")
    for key in ("source_overview_h1", "source_event_bar", "source_game_h1", "source_export"):
        assert c[key] == "Synthetic demo", key
    assert c["source_tag_title"] == SYNTHETIC_LABEL
    assert c["source_overview_note"].strip() == SYNTHETIC_LABEL
    assert c["source_print"] == SYNTHETIC_LABEL
    assert "synthetic event" in c["upload_demo_source_note"]
    assert rendered["synthetic"]["response"]["demo"]["label"] == SYNTHETIC_LABEL


def test_real_demo_and_uploads_are_labelled_as_such(rendered):
    if "demo" in rendered:
        c = rendered["demo"]["checks"]
        assert c["source_overview_h1"] == c["source_event_bar"] == c["source_game_h1"] == "Real demo"
        assert c["upload_demo_source_note"] is None
    for label in ("fixture-names", "fixture-pseudonymised"):
        c = rendered[label]["checks"]
        assert c["source_overview_h1"] is None and c["source_overview_note"] is None and c["source_print"] is None


def test_upload_page_suggests_exporting_lichess_games(rendered):
    for s in sessions(rendered).values():
        assert s["checks"]["upload_hint"] == ("Try your own games: on lichess.org, export a game or a tournament "
                                              "as PGN with clock times.")
