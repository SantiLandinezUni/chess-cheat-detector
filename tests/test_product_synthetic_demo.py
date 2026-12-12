"""The committed synthetic demo product/demo/synthetic_event.pgn (product/build_synthetic_demo.py).

Deterministic (the script rebuilds the same bytes), every game parses, the planted players with engine-relay-like
timing are flagged while most others are not, and nothing in it looks like a real game record (no Site, synthetic
names, fictional date). Reads the committed baselines Parquet: run inside srun with the other product tests.
"""

import io
import re

import chess.pgn
import pytest

from product import build_synthetic_demo as synth
from product.engine import score_upload
from product.settings import REPO_ROOT

PGN = REPO_ROOT / "product" / "demo" / "synthetic_event.pgn"


@pytest.fixture(scope="module")
def scored():
    return score_upload(PGN.read_bytes(), pseudonymise=False)


def test_script_rebuilds_the_committed_file_byte_for_byte():
    assert synth.build().encode("utf-8") == PGN.read_bytes()
    assert synth.build() == synth.build()


def test_every_game_parses_with_python_chess_and_the_product_parser(scored):
    text = PGN.read_text(encoding="utf-8")
    stream = io.StringIO(text)
    n = 0
    while (game := chess.pgn.read_game(stream)) is not None:
        assert not game.errors, game.errors
        n += 1
    assert n == 300 == text.count('[Event "Synthetic Demo Event"]')
    assert scored["summary"]["games"] == 300 and scored["errors"] == []
    assert not any(g["status"] == "not_scored" and g["players"]["white"]["not_scored_reason"] == "unreadable_game"
                   for g in scored["games"])


def test_the_file_is_synthetic_only():
    text = PGN.read_text(encoding="utf-8")
    assert "[Site " not in text
    names = set(re.findall(r'^\[(?:White|Black) "([^"]+)"\]', text, flags=re.MULTILINE))
    assert len(names) == synth.N_PLAYERS and all(re.fullmatch(r"Synthetic Player \d{3}", n) for n in names)
    assert set(re.findall(r'^\[Date "([^"]+)"\]', text, flags=re.MULTILINE)) == {"2031.03.08"}
    elos = [int(x) for x in re.findall(r'^\[(?:White|Black)Elo "(\d+)"\]', text, flags=re.MULTILINE)]
    assert 1200 <= min(elos) and max(elos) <= 2200
    assert set(re.findall(r'^\[TimeControl "([^"]+)"\]', text, flags=re.MULTILINE)) == {"180+0", "180+2"}


def test_planted_players_are_flagged_and_most_others_are_not(scored):
    by_name = {p["name"]: p for p in scored["players"]}
    for name in synth.PLANTED:
        p = by_name[name]
        assert p["flagged"] >= 2 and p["repeated"], (name, p["high_risk"], p["elevated"])
        assert p["high_risk"] >= 1, name
    others = [p for n, p in by_name.items() if n not in synth.PLANTED]
    unflagged = sum(p["flagged"] == 0 for p in others)
    assert unflagged / len(others) >= 0.85, unflagged
    assert not any(p["repeated"] for p in others)
    # the high-risk games are (almost) all games of planted players
    high = [g for g in scored["games"] if g["tier"] == "high_risk"]
    planted_high = [g for g in high if {g["players"]["white"]["name"], g["players"]["black"]["name"]} & set(synth.PLANTED)]
    assert len(planted_high) >= 0.9 * len(high)


def test_some_games_are_not_scored_for_the_not_scored_table(scored):
    reasons = {r["reason"]: r["player_games"] for r in scored["summary"]["not_scored_reasons"]}
    assert reasons.get("no_clock") == 2 * synth.NO_CLOCK_GAMES
    assert scored["summary"]["games"] - scored["summary"]["games_scored"] >= synth.NO_CLOCK_GAMES
