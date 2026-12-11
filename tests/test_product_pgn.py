"""Product PGN handling: round trip of a synthetic event, non-Lichess normalisation, not-scored reasons.

tests/fixtures/product_small.pgn (tests/fixtures/make_product_small.py): python-chess random games, fake
names, fake Site values. Run inside srun with the other product tests (see tests/test_product_engine.py).
"""

import io
import json
from pathlib import Path

import chess.pgn
import numpy as np

from product.engine import score_upload
from product.pgn import canonicalise, hadoop_records, normalise_text, split_games
from src.ingestion.parse_games import RECORD_DELIMITER

FIXTURE = Path(__file__).resolve().parent / "fixtures" / "product_small.pgn"
EXPECTED_REASONS = {12: "correspondence", 13: "bot_game", 14: "missing_elo", 15: "no_clock",
                    16: "multi_period_time_control", 18: "too_few_timed_moves", 19: "no_moves",
                    20: "unreadable_game"}


def source_games() -> list[chess.pgn.Game]:
    stream = io.StringIO(FIXTURE.read_text(encoding="utf-8"))
    out = []
    while (g := chess.pgn.read_game(stream)) is not None:
        out.append(g)
    return out


def by_index(response: dict) -> dict[int, dict]:
    return {g["index"]: g for g in response["games"]}


def test_round_trip_moves_and_clocks():
    src = source_games()
    r = by_index(score_upload(FIXTURE.read_bytes(), include_moves=True))
    assert len(r) == len(src) == 20
    for i, game in enumerate(src, start=1):
        out = r[i]
        assert out["game_ref"] == f"u{i:07d}"
        if out["moves"] is None:  # not parsed (truncated, missing Elo, multi-period control)
            assert EXPECTED_REASONS[i] in ("unreadable_game", "missing_elo", "multi_period_time_control")
            continue
        nodes = list(game.mainline())
        assert out["n_plies"] == len(nodes)
        assert [m["san"] for m in out["moves"]] == [n.san() for n in nodes]
        for m, n in zip(out["moves"], nodes):
            c = n.clock()
            assert m["clock_s"] == (None if c is None else round(float(np.float32(c)), 3))


def test_not_scored_reasons_and_statuses():
    r = by_index(score_upload(FIXTURE.read_bytes()))
    for i, g in r.items():
        if i in EXPECTED_REASONS:
            assert g["status"] == "not_scored" and g["not_scored_reason"] == EXPECTED_REASONS[i], i
            assert g["tier"] == "not_scored"
        else:
            assert g["status"] == "scored" and g["risk_score"] is not None, i
    assert r[11]["headers"]["time_class"] == "bullet"
    assert r[17]["headers"]["time_control"] == "300+0" and r[17]["headers"]["time_class"] == "blitz"
    assert r[16]["headers"]["time_class"] is None


def test_non_lichess_headers_are_filled_with_warnings():
    r = by_index(score_upload(FIXTURE.read_bytes()))
    g14, g17 = r[14], r[17]
    assert g14["headers"]["event"] is None and g14["headers"]["date"] == "2026.10.05"
    assert g14["headers"]["time"] is None and g14["headers"]["termination"] == "Unknown"
    assert any("Event" in w for w in g14["warnings"]) and any("UTCTime" in w for w in g14["warnings"])
    assert g17["headers"]["time"] == "19:30:00"
    assert any("N+0" in w for w in g17["warnings"])
    # Elo is never filled in: game 14 stays not scored
    assert g14["players"]["white"]["elo"] is None and g14["not_scored_reason"] == "missing_elo"


def test_site_is_replaced_and_never_returned():
    text = json.dumps(score_upload(FIXTURE.read_bytes(), include_moves=True, include_running=True))
    assert "example.org" not in text and "Fx0000" not in text and "Club hall" not in text
    assert "upload.invalid" not in text  # the synthetic Site is internal; game_ref is returned instead


def test_line_endings_and_encoding_do_not_change_scores():
    base = score_upload(FIXTURE.read_bytes())
    crlf = score_upload(FIXTURE.read_bytes().replace(b"\n", b"\r\n"))
    bom = score_upload(b"\xef\xbb\xbf" + FIXTURE.read_bytes())
    scores = lambda resp: {g["index"]: (g["risk_score"], g["not_scored_reason"]) for g in resp["games"]}
    assert scores(base) == scores(crlf) == scores(bom)
    latin = score_upload("[Event \"Café blitz\"]\n".encode("cp1252") + FIXTURE.read_bytes().split(b"\n", 1)[1])
    assert any("Windows-1252" in w["message"] for w in latin["summary"]["warnings"])


def test_canonical_records_split_like_a_dump():
    games = split_games(normalise_text(FIXTURE.read_text(encoding="utf-8")))
    records = [canonicalise(g) for g in games]
    split = hadoop_records(records)
    assert len(split) == len(records)
    assert split[0][0] == 0 and split[0][1].startswith("[Event ")
    assert all(off > 0 and not text.startswith("[Event ") for off, text in split[1:])
    assert all(RECORD_DELIMITER not in r for r in records)


def test_wrapped_comment_starting_with_bracket_is_not_a_header():
    pgn = ('[Event "x"]\n[White "A"]\n[Black "B"]\n[Result "*"]\n\n1. e4 { a long comment\n'
           '[%clk 0:03:00] } 1... e5 *\n')
    games = split_games(normalise_text(pgn))
    assert len(games) == 1 and "[%clk 0:03:00]" in games[0].movetext
