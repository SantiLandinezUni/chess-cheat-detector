"""Product privacy: no input name in a pseudonymised response, in error details, or in the logs.

Run inside srun with the other product tests (see tests/test_product_engine.py).
"""

import json
import logging
from pathlib import Path

from fastapi.testclient import TestClient

import product.app as app_module
from product.engine import score_upload

FIXTURE = Path(__file__).resolve().parent / "fixtures" / "product_small.pgn"
NAMES = ["Alba Fakename", "Bruno Testerson", "Ciro Mockwell", "Dana Samplova", "Egon Fixturo",
         "Fenna Dummel", "Gus Placeholt", "Hedda Notreal", "FakeBotNine"]
# Words of the names, so a partial leak (one word, other case) is caught too
TOKENS = {w.lower() for n in NAMES for w in n.split()}


def leaks(text: str) -> set[str]:
    lowered = text.lower()
    return {t for t in TOKENS if t in lowered}


def illegal_move_game() -> bytes:
    """A game python-chess rejects; its error message names the players unless scrubbed."""
    return (b'[Event "x"]\n[White "Alba Fakename"]\n[Black "Bruno Testerson"]\n[Result "1-0"]\n'
            b'[WhiteElo "1500"]\n[BlackElo "1500"]\n[TimeControl "180+2"]\n\n1. e4 e5 2. Ke3 1-0\n')


def test_pseudonymised_response_has_no_names():
    r = score_upload(FIXTURE.read_bytes() + b"\n" + illegal_move_game(), include_moves=True, include_running=True)
    assert not leaks(json.dumps(r))
    assert all(p["player_ref"] and len(p["player_ref"]) == 16 for p in r["players"])


def test_names_only_when_asked_and_never_in_errors():
    r = score_upload(FIXTURE.read_bytes() + b"\n" + illegal_move_game(), pseudonymise=False)
    assert leaks(json.dumps(r["games"]))  # the switch shows names from the file
    assert r["errors"] and not leaks(json.dumps(r["errors"]))
    assert any(e["code"] == "unparseable_pgn" for e in r["errors"])


def test_player_ref_is_stable_within_an_upload_only():
    a = score_upload(FIXTURE.read_bytes(), pseudonymise=False)
    b = score_upload(FIXTURE.read_bytes(), pseudonymise=False)
    ref_a = {p["name"]: p["player_ref"] for p in a["players"]}
    ref_b = {p["name"]: p["player_ref"] for p in b["players"]}
    assert set(ref_a) == set(ref_b)
    assert not set(ref_a.values()) & set(ref_b.values())  # a new random key per request
    for g in a["games"]:
        for p in g["players"].values():
            if p["name"]:
                assert p["player_ref"] == ref_a[p["name"]]


def test_no_names_in_logs(caplog):
    caplog.set_level(logging.DEBUG)
    client = TestClient(app_module.app)
    client.post("/api/v1/score", data={"pseudonymise": "false"},
                files={"file": ("Alba Fakename games.pgn", FIXTURE.read_bytes() + b"\n" + illegal_move_game(),
                                "application/x-chess-pgn")})
    score_upload(FIXTURE.read_bytes(), pseudonymise=False)
    assert any(r.name == "product.engine" for r in caplog.records), "expected the engine's count lines"
    # python-chess logs the illegal move with the game's repr (both names); the product's filter drops it
    assert any(r.name == "chess.pgn" and "uploaded game" in r.getMessage() for r in caplog.records)
    assert not leaks(caplog.text)
