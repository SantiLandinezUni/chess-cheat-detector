"""Product front end rendered in jsdom (tests/ui/render_screens.js) against real API responses.

Every screen (fresh load, upload, overview, queue, players, export, method, every game, every player) must render
with no JS error and without "null", "undefined" or "NaN" in its text or attributes. Runs the fixture with names
shown and pseudonymised, and the demo event when data/demo/demo_event.pgn exists.

Needs node >= 18 and jsdom (NODE_PATH pointing at a node_modules that has it); skipped otherwise. On the cluster
it runs inside srun (the demo file is under data/), with node from the EESSI module:
    source cluster/env.sh && module load nodejs/20.9.0-GCCcore-13.2.0
    NODE_PATH=~/chess/tmp/jsdom-env/node_modules PYTHONPATH=. pytest tests/test_product_ui.py
"""

import json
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
        out["demo"] = tmp_path / "demo.json"
        out["demo"].write_text(r.text, encoding="utf-8")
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
    return {s["label"]: s for s in json.loads(run.stdout)["sessions"]}


def test_every_screen_renders_without_errors(rendered):
    for label, s in rendered.items():
        assert s["errors"] == [], (label, s["errors"][:5])
        c = s["checks"]
        assert c["game_failures"] == 0 and c["player_failures"] == 0, label
        assert s["screens"] >= 10 + c["games_rendered"] + c["players_rendered"], label


def test_no_null_or_undefined_text(rendered):
    for label, s in rendered.items():
        assert s["bad_text"] == [], (label, s["bad_text"][:10])


def test_method_page_works_before_any_upload(rendered):
    for s in rendered.values():
        c = s["checks"]
        assert c["method_link_enabled_before_upload"] is True
        assert c["method_before_upload_h1"] == "How scores work"
        assert c["disabled_links_before_upload"] == 4      # overview, queue, players, export
        assert c["after_upload"] == "#/overview"


def test_histogram_axis_and_threshold_labels(rendered):
    for label, s in rendered.items():
        c = s["checks"]
        axis_max = c["histogram_axis_max"]
        assert axis_max >= 2.0 and abs(axis_max / 0.25 - round(axis_max / 0.25)) < 1e-9
        assert c["histogram_bins"] == round(axis_max / 0.25), label
        drawn = {d["s"] for d in c["histogram_labels"]}
        assert drawn == {"Elevated 0.75", "High risk 1.00"}, label
        assert c["histogram_labels_inside_plot"], label           # never over the y-axis ticks
        assert len({d["y"] for d in c["histogram_labels"]}) == 2   # one row each: the labels never overlap


def test_queue_side_markers_and_confidence_fill(rendered):
    for label, s in rendered.items():
        c = s["checks"]
        assert c["queue_side_tags"] > 0, label
        assert all(w.endswith("%") for w in c["queue_meter_fill_widths"]), label
