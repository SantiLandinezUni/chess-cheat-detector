"""Demo event builder: renaming players, dropping Site and moving dates leaves every score unchanged.

The transform of product/build_demo_event.py is applied to the synthetic fixture (only the real sample is
used on the cluster). The built demo file itself is checked when it exists (data/demo is git-ignored).
Run inside srun with the other product tests (see tests/test_product_engine.py).
"""

import re
from pathlib import Path

import pytest

from product.build_demo_event import DEMO_EVENT, eligible, leak_check, read_source, select, transform
from product.engine import score_upload
from product.settings import load_settings, repo_path

FIXTURE = Path(__file__).resolve().parent / "fixtures" / "product_small.pgn"


def untitled_games():
    """Fixture games as the builder sees them, without title headers (the builder keeps no BOT games)."""
    games = read_source(FIXTURE.read_text(encoding="utf-8"))
    return [g for g in games if not g.tags.get("WhiteTitle") and not g.tags.get("BlackTitle")]


def comparable(response: dict) -> list[tuple]:
    """Per game in file order: per player risk score, tier, reason, confidence and features."""
    out = []
    for g in sorted(response["games"], key=lambda g: g["index"]):
        for color in ("white", "black"):
            p = g["players"][color]
            out.append((g["index"], color, p["risk_score"], p["tier"], p["not_scored_reason"], p["confidence"],
                        p["features"], p["n_low_clock_moves"]))
    return out


def test_renamed_demo_transform_gives_identical_scores():
    games = untitled_games()
    original = "\n".join(_record(g) for g in games)
    renamed, n_players = transform(games)
    assert n_players == len({g.tags[s].lower() for g in games for s in ("White", "Black")})
    a = score_upload(original.encode())
    b = score_upload(renamed.encode())
    assert comparable(a) == comparable(b)
    assert sum(1 for g in b["games"] if g["status"] == "scored") >= 10


def test_transform_leaves_no_names_sites_or_links():
    games = untitled_games()
    text, _ = transform(games)
    usernames = {g.tags[s].lower() for g in games for s in ("White", "Black")}
    site_ids = {"Fx%06d" % i for i in range(1, 21)}
    assert not any(leak_check(text, usernames, site_ids).values())
    lowered = text.lower()
    assert not any(name in lowered for name in usernames)
    assert "Annotator" not in text and "Site" not in text and "resigned" not in text
    assert set(re.findall(r'\[Event "([^"]*)"\]', text)) == {DEMO_EVENT}
    assert all(d.startswith("2030.") for d in re.findall(r'\[UTCDate "([^"]*)"\]', text))


def test_leak_check_catches_a_leak():
    games = untitled_games()
    text, _ = transform(games)
    leaked = text.replace('[White "Player 001"]', '[White "Alba Fakename"]', 1)
    problems = leak_check(leaked, {"alba fakename"}, set())
    assert problems["username_tokens"] >= 1 and problems["names_not_renamed"] == 1


def test_selection_is_by_activity_not_score():
    games = [g for g in read_source(FIXTURE.read_text(encoding="utf-8")) if eligible(g)]
    chosen, mode, stats = select(games)
    assert mode == "most_active_players" and stats["eligible_games"] == len(games)
    assert [g.index for g in chosen] == [g.index for g in select(games)[0]]  # deterministic (fixed seed)


def _record(g) -> str:
    header = "\n".join(f'[{k} "{v}"]' for k, v in g.tags.items())
    return f"{header}\n\n{g.movetext}\n"


DEMO = repo_path(load_settings()["demo"]["pgn"])


@pytest.mark.skipif(not DEMO.exists(), reason="data/demo/demo_event.pgn not built here")
def test_built_demo_file_is_clean():
    text = DEMO.read_text(encoding="utf-8")
    assert "lichess.org" not in text.lower() and "http" not in text.lower()
    assert not re.search(r"^\[(Site|WhiteTitle|BlackTitle|Annotator)\b", text, re.MULTILINE)
    names = set(re.findall(r'^\[(?:White|Black) "([^"]*)"\]', text, re.MULTILINE))
    assert names and all(re.fullmatch(r"Player \d{3,}", n) for n in names)
