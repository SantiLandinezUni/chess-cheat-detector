"""Product engine: same final scores as a plain streaming Scorer on the same moves; contributions add up.

The product drives src/streaming/scorer.py offline (emit_every = 1, CaptureProducer). Its final rows must
be those of a Scorer as the Kafka pipeline runs it (emit_every = 10), and the three terms it reports must
add up to the risk score. Reads the committed product baselines: run inside srun (CLAUDE.md), e.g.
    srun -p interactive --cpus-per-task=2 --mem=8G --time=00:15:00 bash -lc \
        'source cluster/env.sh && PYTHONPATH=. pytest tests/test_product_*.py'
"""

from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import numpy as np
import pytest

from product import explain
from product.engine import move_messages, population_reason, product_baselines, score_messages, score_upload
from product.pgn import UPLOAD_MONTH, canonicalise, hadoop_records, normalise_text, split_games
from src.ingestion.parse_games import parse_partition
from src.streaming.scorer import SCORE_VALUES, Scorer

FIXTURE = Path(__file__).resolve().parent / "fixtures" / "product_small.pgn"


class FakeProducer:
    """Acknowledges every score at once (as in tests/test_scorer_handoff.py)."""

    def produce(self, _topic: str, key: bytes, value: bytes, timestamp: int, on_delivery: Any) -> None:
        on_delivery(None, None)

    def poll(self, _t: float = 0) -> int:
        return 0


def fixture_messages() -> list[dict[str, Any]]:
    games = split_games(normalise_text(FIXTURE.read_text(encoding="utf-8")))
    records = hadoop_records([canonicalise(g) for g in games])
    parsed = parse_partition(records, UPLOAD_MONTH, b"k" * 32, datetime.now(timezone.utc))
    out = []
    for kind, payload in parsed:
        if kind == "ok" and population_reason(payload[0]) is None:
            out.extend(move_messages(payload[0], payload[1]))
    return out


def without_volatile(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return sorted(({k: v for k, v in r.items() if k not in ("scored_at", "baselines")} for r in rows),
                  key=lambda r: (r["game_id"], r["color"]))


def test_parity_with_plain_scorer():
    baselines, _ = product_baselines()
    messages = fixture_messages()
    assert len({m["game_id"] for m in messages}) >= 10
    product_rows, captured = score_messages(messages, baselines, emit_every=1)

    plain = Scorer(baselines, "plain", 10, FakeProducer(), "lichess.scores")
    plain.assign(0, 0)
    for offset, v in enumerate(messages):
        plain.on_move(dict(v), 0, offset, 0.0)

    assert without_volatile(product_rows) == without_volatile(plain.final_rows)
    assert {r["end_reason"] for r in product_rows} == {"last_move"}
    assert any(r["risk_score"] is not None and r["risk_score"] >= 1.0 for r in product_rows)
    # emit_every = 1: one running score per move, plus the final of the player who did not move last
    assert len(captured) == len(messages) + len({m["game_id"] for m in messages})


def test_messages_store_clock_and_move_time_as_float32():
    for m in fixture_messages():
        for k in ("clock", "move_time"):
            if m[k] is not None:
                assert float(np.float32(m[k])) == m[k]


def test_contributions_add_up_to_risk_score():
    baselines, _ = product_baselines()
    rows, _ = score_messages(fixture_messages(), baselines)
    n_scored = 0
    for r in rows:
        features = {k: r[k] for k in SCORE_VALUES}
        terms = explain.terms(features, r["band_id"], r["time_class"], baselines)
        contributions = [t["contribution"] for t in terms if t["contribution"] is not None]
        if r["risk_score"] is None:
            assert not contributions
            continue
        n_scored += 1
        assert sum(contributions) == pytest.approx(r["risk_score"], abs=1e-12)
        assert len(contributions) == r["n_score_features"]
    assert n_scored >= 20


def test_response_terms_running_and_crossings():
    r = score_upload(FIXTURE.read_bytes(), include_running=True)
    for g in r["games"]:
        for p in g["players"].values():
            if p["risk_score"] is None:
                assert p["tier"] == "not_scored" and p["not_scored_reason"] in explain.REASONS
                continue
            assert sum(t["contribution"] for t in p["terms"] if t["contribution"] is not None) == \
                pytest.approx(p["risk_score"], abs=5e-4)  # each value rounded to 4 decimals
            assert p["running"][-1]["risk_score"] == p["risk_score"]
            assert p["running"][-1]["ply"] == g["n_plies"]
            for name, ply in p["first_crossing_ply"].items():
                t = r["thresholds"][name]
                first = next((x["ply"] for x in p["running"] if x["risk_score"] is not None and x["risk_score"] >= t), None)
                assert ply == first
        assert g["risk_score"] == max((p["risk_score"] for p in g["players"].values() if p["risk_score"] is not None),
                                      default=None)
    queue = [g["risk_score"] for g in r["games"] if g["risk_score"] is not None]
    assert queue == sorted(queue, reverse=True)


def test_tiers_and_threshold_overrides():
    r = score_upload(FIXTURE.read_bytes(), high=0.5, elevated=0.3)
    for g in r["games"]:
        for p in g["players"].values():
            s = p["risk_score"]
            expected = "not_scored" if s is None else "high_risk" if s >= 0.5 else "elevated" if s >= 0.3 else "normal"
            assert p["tier"] == expected
            if p["tier"] == "normal":
                assert p["main_reason_code"] == "within_normal_range"
    assert r["thresholds"] == {"elevated": 0.3, "high_risk": 0.5}


def test_repeated_flag_and_recurring_reason():
    r = score_upload(FIXTURE.read_bytes(), pseudonymise=False)
    alba = next(p for p in r["players"] if p["name"] == "Alba Fakename")
    assert alba["high_risk"] == 2 and alba["repeated"] is True
    assert alba["main_reason_code"] == "move_time_cv"
    assert r["players"][0]["player_ref"] == alba["player_ref"]  # flagged players first
