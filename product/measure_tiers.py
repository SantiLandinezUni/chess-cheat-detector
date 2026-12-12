"""Share of player-games and games at or above the product's tier thresholds on the serving_v2 full day.

Run inside srun (it reads a 6.1 M-row Parquet file), from the repo root:
    srun -p interactive --cpus-per-task=2 --mem=8G --time=00:15:00 \
        python -m product.measure_tiers --scores ~/exports/serving_v2/scores_live_game_2026-10-22.parquet

Reads only risk_score, time_class, game_key and color (L13 with game_key, data dictionary §10); writes
product/reference/tier_shares_serving_v2.json (aggregates only), shown on the "How scores work" page.
Thresholds come from config/product.yaml (tiers). A game's score is the higher of its two players'.
Per time class it also writes the game-level shares and `games_curve`: the number of scored games at or above
every threshold on a 0.05 grid from 0 to 5, so the Overview can show the games expected by chance at any
threshold (expected = sum over time classes of upload games scored x reference share at that threshold).
"""

import argparse
import json
import logging
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd
import pyarrow.parquet as pq

from product.settings import load_settings, repo_path

log = logging.getLogger("product_measure_tiers")

CURVE_STEP = 0.05
CURVE_MAX = 5.0
EPS = 1e-9  # grid points such as 0.15 are not exact in binary: a score equal to a threshold counts as at or above


def shares(scores: pd.Series, high: float, elevated: float) -> dict[str, Any]:
    """Counts and shares of one score column (null = not scored)."""
    n = int(len(scores))
    scored = scores.dropna()
    n_high = int((scored >= high).sum())
    n_elev = int(((scored >= elevated) & (scored < high)).sum())
    pct = (lambda k: round(k / len(scored), 6) if len(scored) else None)
    return {"rows": n, "scored": int(len(scored)), "high_risk": n_high, "elevated": n_elev,
            "share_scored_high_risk": pct(n_high), "share_scored_elevated": pct(n_elev),
            "share_scored_at_or_above_elevated": pct(n_high + n_elev)}


def curve(scores: pd.Series) -> dict[str, Any]:
    """Scored games at or above each threshold k * CURVE_STEP, k = 0 .. CURVE_MAX / CURVE_STEP."""
    scored = scores.dropna().to_numpy()
    n_steps = int(round(CURVE_MAX / CURVE_STEP))
    return {"step": CURVE_STEP, "max": CURVE_MAX, "scored": int(len(scored)),
            "at_or_above": [int((scored >= k * CURVE_STEP - EPS).sum()) for k in range(n_steps + 1)]}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--scores", required=True, help="serving_v2 scores_live_game_<day>.parquet")
    parser.add_argument("--out", default=None, help="output JSON (default: reference_shares of config/product.yaml)")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    cfg = load_settings()
    high, elevated = float(cfg["tiers"]["high_risk"]), float(cfg["tiers"]["elevated"])
    path = Path(args.scores).expanduser()

    run_id = None
    schema = pq.read_schema(path)
    cols = ["game_key", "color", "time_class", "risk_score"] + (["run_id"] if "run_id" in schema.names else [])
    df = pq.read_table(path, columns=cols).to_pandas()
    if "run_id" in df:
        run_id = sorted(df["run_id"].dropna().unique().tolist())
    log.info("read %d player-games of %d games", len(df), df["game_key"].nunique())

    games = df.groupby("game_key").agg(time_class=("time_class", "first"), risk_score=("risk_score", "max"))
    out = {
        "source": path.name, "run_id": run_id, "rule_version": "timing-z-v1",
        "thresholds": {"high_risk": high, "elevated": elevated},
        "player_games": shares(df["risk_score"], high, elevated),
        "games": shares(games["risk_score"], high, elevated),
        "by_time_class": {
            tc: {"player_games": shares(g["risk_score"], high, elevated)}
            for tc, g in df.groupby("time_class")
        },
        "curve_note": "games_curve.at_or_above[k] = scored games with game score >= k * step (game score = the "
                      "higher of the two players'); expected = upload games scored x at_or_above[k] / scored",
        "measured_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    }
    for tc, g in games.groupby("time_class"):
        out["by_time_class"].setdefault(tc, {})
        out["by_time_class"][tc]["games"] = shares(g["risk_score"], high, elevated)
        out["by_time_class"][tc]["games_curve"] = curve(g["risk_score"])
        gs = out["by_time_class"][tc]["games"]
        log.info("%s: games scored=%d, high %.4f%%, elevated %.4f%%", tc, gs["scored"],
                 100 * (gs["share_scored_high_risk"] or 0), 100 * (gs["share_scored_elevated"] or 0))
    target = Path(args.out) if args.out else repo_path(cfg["reference_shares"])
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(json.dumps(out, indent=2) + "\n", encoding="utf-8")
    pg, g = out["player_games"], out["games"]
    log.info("player-games scored=%d: >= %.2f %.4f%%, [%.2f, %.2f) %.4f%%; games scored=%d: >= %.2f %.4f%%, "
             "[%.2f, %.2f) %.4f%% -> %s", pg["scored"], high, 100 * pg["share_scored_high_risk"], elevated, high,
             100 * pg["share_scored_elevated"], g["scored"], high, 100 * g["share_scored_high_risk"],
             elevated, high, 100 * g["share_scored_elevated"], target)


if __name__ == "__main__":
    main()
