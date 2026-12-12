"""Explanations of a score in plain words: tiers, rating bands, the three timing terms, not-scored reasons.

The score is the scorer's rule timing-z-v1 (src/streaming/scorer.py, data dictionary §9):
    term_f = min(5, max(0, -z_f)) for each scored feature f,
    risk_score = mean(terms) x confidence,
so each term's contribution = term_f / n_terms x confidence, and the contributions add up to risk_score.
Wording rule: a score is "high risk" or "flagged" for review, never "cheating" (decision support only).
"""

from collections.abc import Iterable
from typing import Any

from src.streaming.scorer import CONFIDENCE_K, MIN_LOW_CLOCK, MIN_TIMED, SCORED, Z_CAP

TIERS = ("high_risk", "elevated", "normal", "not_scored")
TIER_LABELS = {"high_risk": "High risk", "elevated": "Elevated", "normal": "Normal", "not_scored": "Not scored"}

FEATURE_LABELS = {
    "move_time_cv": "Move-time variation",
    "share_moves_under_2s": "Share of moves under 2 s",
    "move_time_cv_low_clock": "Move-time variation on a low clock",
}

# Not-scored reasons: code -> plain words (player-game level; a game is not scored when neither player is)
REASONS = {
    "unreadable_game": "The game could not be read from the file",
    "missing_header": "A required header is missing (Result, White, Black or TimeControl)",
    "missing_elo": "No Elo rating in the file: the rating band is unknown",
    "invalid_result": "Result is not 1-0, 0-1, 1/2-1/2 or *",
    "invalid_time_control": "Time control could not be read",
    "multi_period_time_control": "Multi-period time control (FIDE style, e.g. 40/5400+30:1800+30): not covered by the baselines",
    "non_standard_variant": "Not standard chess (Variant header): not covered by the baselines",
    "same_player": "Both sides have the same player name",
    "correspondence": "Correspondence game: outside the baseline population",
    "bot_game": "A BOT account plays in this game: outside the human baseline population",
    "no_moves": "The game has no moves",
    "no_clock": "No clock times in the file ([%clk] comments): timing cannot be measured",
    "too_few_timed_moves": f"Fewer than {MIN_TIMED} timed moves: too short to score",
    "no_baseline": "No baseline for this rating band and time class (too few games in the reference month)",
}

# parse_games quarantine error codes -> reason codes
PARSE_ERROR_REASONS = {
    "truncated_record": "unreadable_game",
    "unparseable_pgn": "unreadable_game",
    "invalid_game_id": "unreadable_game",
    "invalid_date": "unreadable_game",
    "missing_field": "missing_header",
    "missing_site": "unreadable_game",  # cannot happen: Site is always synthetic
    "invalid_elo": "missing_elo",
    "invalid_result": "invalid_result",
    "invalid_time_control": "invalid_time_control",
    "same_player": "same_player",
}


def parse_error_reason(code: str, detail: str) -> str:
    """Reason code for a parse_games quarantine row (a missing WhiteElo/BlackElo header counts as missing Elo)."""
    if code == "missing_field" and ("WhiteElo" in detail or "BlackElo" in detail):
        return "missing_elo"
    return PARSE_ERROR_REASONS.get(code, "unreadable_game")


def tier_of(score: float | None, high: float, elevated: float) -> str:
    if score is None:
        return "not_scored"
    if score >= high:
        return "high_risk"
    if score >= elevated:
        return "elevated"
    return "normal"


def band_label(band_id: int | None) -> str | None:
    """ref.rating_bands label: 1 = <800, 2..11 = 200-point bands from 800, 12 = 2800+."""
    if band_id is None:
        return None
    if band_id == 1:
        return "<800"
    if band_id == 12:
        return "2800+"
    lo = 800 + 200 * (band_id - 2)
    return f"{lo}-{lo + 199}"


def terms(features: dict[str, Any], band_id: int | None, time_class: str,
          baselines: dict[tuple[int, str, str], tuple[float, float]]) -> list[dict[str, Any]]:
    """The three timing terms of one final score: value, baseline p50, z, term and contribution."""
    zs = {f: features.get(f"z_{f}") for f in SCORED}
    n_terms = sum(z is not None for z in zs.values())
    confidence = features.get("confidence") or 0.0
    out = []
    for f in SCORED:
        cell = baselines.get((band_id, time_class, f)) if band_id is not None else None
        z = zs[f]
        term = min(Z_CAP, max(0.0, -z)) if z is not None else None
        out.append({
            "feature": f, "label": FEATURE_LABELS[f], "value": features.get(f),
            "baseline_p50": cell[0] if cell else None, "z": z, "term": term,
            "contribution": term / n_terms * confidence if term is not None else None,
        })
    return out


def unscored_reason(features: dict[str, Any], band_id: int | None, time_class: str,
                    baselines: dict[tuple[int, str, str], tuple[float, float]]) -> str:
    """Why a parsed, in-population player-game has no risk_score."""
    if not features.get("n_timed_moves"):
        return "no_clock"
    has_cell = band_id is not None and any((band_id, time_class, f) in baselines for f in SCORED)
    if not has_cell:
        return "no_baseline"
    return "too_few_timed_moves"


def main_reason(term_rows: list[dict[str, Any]], risk_score: float | None, band: str | None,
                time_class: str, not_scored: str | None, flagged: bool) -> tuple[str, str]:
    """(code, plain-words sentence): for a flagged player-game (elevated or high risk) the term that adds
    most to the score; for a normal one "within the normal range"; else the not-scored reason."""
    if not_scored is not None:
        return not_scored, REASONS[not_scored]
    top = max((t for t in term_rows if t["contribution"] is not None), key=lambda t: t["contribution"], default=None)
    where = f"{band} {time_class}" if band else time_class
    if not flagged or top is None or risk_score is None or top["contribution"] <= 0:
        return "within_normal_range", f"Timing within the normal range for {where} players"
    # a positive contribution needs a z, which needs both the value and the baseline cell
    f, v, p = top["feature"], top["value"], top["baseline_p50"]
    if f == "share_moves_under_2s":
        return f, f"Few fast moves: {v:.0%} of moves under 2 s vs {p:.0%} typical for {where}"
    if f == "move_time_cv":
        return f, f"Unusually even move times: variation {v:.2f} vs {p:.2f} typical for {where}"
    return f, f"Even move times on a low clock: variation {v:.2f} vs {p:.2f} typical for {where}"


MAIN_REASON_SHORT = {
    "move_time_cv": "Unusually even move times",
    "share_moves_under_2s": "Few fast moves",
    "move_time_cv_low_clock": "Even move times on a low clock",
    "within_normal_range": "Timing within the normal range",
    **REASONS,
}


def recurring_reason(codes: Iterable[str]) -> str | None:
    """Most frequent reason code (ties: the first in SCORED order, then alphabetical)."""
    counts: dict[str, int] = {}
    for c in codes:
        counts[c] = counts.get(c, 0) + 1
    if not counts:
        return None
    order = {f: i for i, f in enumerate(SCORED)}
    return min(counts, key=lambda c: (-counts[c], order.get(c, len(order)), c))


def first_crossings(running: list[tuple[int, float | None]], thresholds: dict[str, float]) -> dict[str, int | None]:
    """First ply at which the running score reaches each threshold (None if it never does)."""
    out: dict[str, int | None] = {}
    for name, t in thresholds.items():
        out[name] = next((ply for ply, s in running if s is not None and s >= t), None)
    return out


CONFIDENCE_NOTE = f"confidence = timed moves / (timed moves + {CONFIDENCE_K})"
MIN_MOVES_NOTE = f"at least {MIN_TIMED} timed moves ({MIN_LOW_CLOCK} on a low clock for the low-clock term)"
