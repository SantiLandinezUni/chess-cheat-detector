"""Product API (FastAPI TestClient): health, score, demo, limits, options, headers, no Spark.

Run inside srun with the other product tests (see tests/test_product_engine.py).
"""

import re
from pathlib import Path

import pytest
import yaml
from fastapi.testclient import TestClient
from pyspark import SparkContext

import product.app as app_module
from product.build_demo_event import read_source, transform
from product.settings import REPO_ROOT, load_settings

FIXTURE = Path(__file__).resolve().parent / "fixtures" / "product_small.pgn"
client = TestClient(app_module.app)


def post_file(data: bytes, **fields) -> object:
    return client.post("/api/v1/score", files={"file": ("event.pgn", data, "application/x-chess-pgn")},
                       data={k: str(v).lower() if isinstance(v, bool) else str(v) for k, v in fields.items()})


def test_high_risk_threshold_matches_the_dashboard():
    serving = yaml.safe_load((REPO_ROOT / "config" / "serving.yaml").read_text(encoding="utf-8"))
    tiers = load_settings()["tiers"]
    assert tiers["high_risk"] == serving["dashboard"]["high_risk_threshold"]
    assert 0 < tiers["elevated"] < tiers["high_risk"]


def test_health():
    r = client.get("/api/v1/health")
    assert r.status_code == 200
    body = r.json()
    assert body["rule_version"] == "timing-z-v1"
    assert body["baselines"]["months"] == ["2026-10"] and body["baselines"]["scorer"]["usable_cells"] == 170
    assert body["thresholds"] == {"elevated": 0.75, "high_risk": 1.0}
    assert body["reference_shares"]["player_games"]["scored"] > 0
    assert body["method"] == {"min_timed_moves": 10, "min_low_clock_moves": 5, "confidence_k": 20, "z_cap": 5.0,
                              "fast_move_s": 2.0, "low_clock_share": 0.1, "min_cell_games": 30}
    assert r.headers["content-security-policy"] == "default-src 'self'"


def test_score_file_and_text_give_the_same_queue():
    a = post_file(FIXTURE.read_bytes())
    b = client.post("/api/v1/score", data={"pgn": FIXTURE.read_text(encoding="utf-8")})
    assert a.status_code == b.status_code == 200
    queue = lambda r: [(g["index"], g["risk_score"], g["tier"]) for g in r.json()["games"]]
    assert queue(a) == queue(b)
    body = a.json()
    assert body["pseudonymised"] is True
    assert body["summary"]["games"] == 20 and body["summary"]["errors"] == 3
    assert body["games"][0]["moves"] is None and body["games"][0]["players"]["white"]["running"] is None
    assert a.headers["content-security-policy"] == "default-src 'self'" and a.headers["cache-control"] == "no-store"


def test_score_options():
    r = post_file(FIXTURE.read_bytes(), include_moves=True, include_running=True, pseudonymise=False,
                  high_risk_threshold=0.5, elevated_threshold=0.25).json()
    top = r["games"][0]
    assert top["moves"] and top["players"]["white"]["running"]
    assert r["thresholds"] == {"elevated": 0.25, "high_risk": 0.5}
    assert r["pseudonymised"] is False and any(p["name"] for p in r["players"])


@pytest.mark.parametrize("fields,files", [
    ({}, None),                                                   # neither
    ({"pgn": "   "}, None),                                       # empty text counts as missing
    ({"pgn": "1. e4 *"}, {"file": ("a.pgn", b"1. e4 *", "text/plain")}),  # both
])
def test_exactly_one_input(fields, files):
    r = client.post("/api/v1/score", data=fields, files=files) if files else \
        client.post("/api/v1/score", data=fields, files={"x": ("x", b"", "text/plain")})
    assert r.status_code == 422


@pytest.mark.parametrize("fields", [{"pseudonymise": "maybe"}, {"high_risk_threshold": "abc"},
                                    {"high_risk_threshold": "0.5", "elevated_threshold": "0.8"},
                                    {"high_risk_threshold": "6"}])
def test_invalid_options(fields):
    assert post_file(FIXTURE.read_bytes(), **fields).status_code == 422


def test_upload_size_limit(monkeypatch):
    monkeypatch.setitem(app_module.settings["limits"], "max_upload_mb", 1)
    big = FIXTURE.read_bytes() * 40  # ~1.3 MB
    assert len(big) > 1024 * 1024
    assert post_file(big).status_code == 413
    assert post_file(FIXTURE.read_bytes()).status_code == 200


def test_game_count_limit(monkeypatch):
    monkeypatch.setitem(app_module.settings["limits"], "max_games", 5)
    r = post_file(FIXTURE.read_bytes())
    assert r.status_code == 413 and "20 games" in r.json()["detail"]


def test_demo_missing_gives_404_with_instructions(monkeypatch, tmp_path):
    """Neither the real nor the synthetic demo file: 404 with the scp hint."""
    monkeypatch.setitem(app_module.settings["demo"], "pgn", str(tmp_path / "missing.pgn"))
    monkeypatch.setitem(app_module.settings["demo"], "synthetic_pgn", str(tmp_path / "missing_synthetic.pgn"))
    assert client.get("/api/v1/health").json()["demo_available"] is False
    r = client.post("/api/v1/demo")
    assert r.status_code == 404
    assert "scp" in r.json()["detail"]["fetch"]


def test_demo_falls_back_to_the_synthetic_event_without_the_real_file(monkeypatch, tmp_path):
    monkeypatch.setitem(app_module.settings["demo"], "pgn", str(tmp_path / "missing.pgn"))
    h = client.get("/api/v1/health").json()
    assert h["demo_available"] is True and h["demo_source"] == "synthetic"
    r = client.post("/api/v1/demo")
    assert r.status_code == 200
    body = r.json()
    assert body["demo"] == {"source": "synthetic", "label": "Synthetic demo: simulated games, some players simulated "
                                                            "with engine-like timing, not real players"}
    assert body["summary"]["games"] == 300 and body["pseudonymised"] is True
    assert {g["headers"]["event"] for g in body["games"]} == {"Synthetic Demo Event"}


def test_demo_uses_the_real_file_when_it_exists(monkeypatch, tmp_path):
    games = [g for g in read_source(FIXTURE.read_text(encoding="utf-8")) if not g.tags.get("WhiteTitle")]
    real = tmp_path / "demo_event.pgn"
    real.write_text(transform(games)[0], encoding="utf-8")
    monkeypatch.setitem(app_module.settings["demo"], "pgn", str(real))
    assert client.get("/api/v1/health").json()["demo_source"] == "real"
    body = client.post("/api/v1/demo").json()
    assert body["demo"]["source"] == "real" and body["demo"]["label"].startswith("Demo event: real Lichess")
    assert {g["headers"]["event"] for g in body["games"]} == {"Demo Blitz Event"}


def test_uploads_carry_no_demo_field():
    body = post_file(FIXTURE.read_bytes()).json()
    assert body["demo"] is None


def test_demo_is_always_pseudonymised(monkeypatch, tmp_path):
    games = [g for g in read_source(FIXTURE.read_text(encoding="utf-8")) if not g.tags.get("WhiteTitle")]
    demo = tmp_path / "demo_event.pgn"
    demo.write_text(transform(games)[0], encoding="utf-8")
    monkeypatch.setitem(app_module.settings["demo"], "pgn", str(demo))
    r = client.post("/api/v1/demo", data={"pseudonymise": "false", "include_running": "true"})
    assert r.status_code == 200
    body = r.json()
    assert body["pseudonymised"] is True
    assert "Player 0" not in r.text
    assert all(p["name"] is None for p in body["players"])


def test_openapi_documents_the_form():
    spec = client.get("/openapi.json").json()
    form = spec["paths"]["/api/v1/score"]["post"]["requestBody"]["content"]["multipart/form-data"]["schema"]
    assert {"file", "pgn", "pseudonymise", "include_moves", "include_running"} <= set(form["properties"])
    assert "ScoreResponse" in spec["components"]["schemas"]
    docs = client.get("/docs")
    assert docs.status_code == 200 and docs.headers["content-security-policy"] == "default-src 'self'"
    # every asset of the page is served locally (vendored Swagger UI): no CDN, works offline
    assets = re.findall(r'(?:src|href)="([^"]+)"', docs.text)
    assert assets and all(a.startswith("/static/") for a in assets)
    for a in assets:
        r = client.get(a)
        assert r.status_code == 200 and r.headers["content-security-policy"] == "default-src 'self'"
    assert "<script>" not in docs.text  # no inline script (blocked by the CSP)


def test_no_spark_context_after_a_request():
    assert post_file(FIXTURE.read_bytes()).status_code == 200
    assert SparkContext._active_spark_context is None
