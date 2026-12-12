"""Reference tier shares (product/reference/tier_shares_serving_v2.json) and product/measure_tiers.curve."""

import json
from pathlib import Path

import pandas as pd
import pytest

from product.measure_tiers import CURVE_STEP, curve

REFERENCE = Path(__file__).resolve().parents[1] / "product" / "reference" / "tier_shares_serving_v2.json"


def test_curve_counts_games_at_or_above_each_grid_threshold():
    scores = pd.Series([0.0, 0.15, 0.5, 0.75, 0.99, 1.0, None, 4.2])
    c = curve(scores)
    assert c["step"] == CURVE_STEP and c["scored"] == 7 and len(c["at_or_above"]) == 101
    assert c["at_or_above"][0] == 7
    assert c["at_or_above"][3] == 6        # 0.15 counts at 0.15 (float grid: 3 * 0.05 = 0.15000000000000002)
    assert c["at_or_above"][15] == 4       # >= 0.75: 0.75, 0.99, 1.0 and 4.2
    assert c["at_or_above"][20] == 2       # >= 1.00: 1.0 and 4.2
    assert c["at_or_above"][100] == 0


def test_reference_has_game_curves_per_time_class_consistent_with_the_tier_counts():
    ref = json.loads(REFERENCE.read_text(encoding="utf-8"))
    high, elev = ref["thresholds"]["high_risk"], ref["thresholds"]["elevated"]
    total = 0
    for tc in ("bullet", "blitz", "rapid", "classical"):
        g, c = ref["by_time_class"][tc]["games"], ref["by_time_class"][tc]["games_curve"]
        assert c["scored"] == g["scored"] > 0
        assert c["at_or_above"][round(high / c["step"])] == g["high_risk"]
        assert c["at_or_above"][round(elev / c["step"])] == g["high_risk"] + g["elevated"]
        assert all(a >= b for a, b in zip(c["at_or_above"], c["at_or_above"][1:]))   # never increases
        total += g["scored"]
    assert total <= ref["games"]["scored"]
    assert ref["by_time_class"]["blitz"]["games"]["high_risk"] == 7510 and ref["by_time_class"]["blitz"]["games"]["scored"] == 1370133
