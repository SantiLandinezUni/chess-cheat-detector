"""Workstream D, step 1: the modelling table (player x time class rows with features and labels).

Run from the repo root with the venv active, after workstreams B (features, anomaly) and C (labels):
    PYTHONPATH=. python -m src.model.dataset --config config/local.yaml

Inputs (small tables Santi copies from the cluster, hashed player_id only, never restricted/):
    lake/labels           one row per labelled player (data dictionary, workstream C), with sample_source
    lake/features/player  one row per (player_id, time_class), data dictionary L9
    lake/anomaly/player   one row per (player_id, time_class) with n_games >= 5, data dictionary L11

Modelling choices (write them in the report):
  - grain: one row per (player_id, time_class), the grain of workstream B. A player's blitz and bullet
    habits are never averaged together. Every row of a player carries the player's account-level label.
  - population: rows of lake/anomaly/player (n_games >= 5 in that time class; BOT and 0-move games are
    excluded upstream) joined to labelled players. `unknown` labels are dropped.
  - time classes: bullet, blitz, rapid. Classical, correspondence and ultrabullet are dropped: they
    hold 25, 6 and 16 positives in the random sample, too few to train or evaluate.
  - folds: the 5 cross-validation folds are assigned per PLAYER (stratified on the player's label), so
    all rows of one player are always in the same fold. Splitting by row would put one player's blitz
    row in training and their rapid row in the test set (leakage).
  - sample_source: "random" keeps the population's base rate and is the only part used for the main
    metrics. "high_anomaly" players were chosen for looking anomalous; they can be added to training
    but are evaluated separately.
"""

import logging
from pathlib import Path

import numpy as np
import pandas as pd
from sklearn.model_selection import StratifiedKFold

from src.common.config import REPO_ROOT, build_arg_parser, load_config
from src.common.logging_setup import log_duration, setup_logging

STEP = "model_dataset"
# Classical is dropped too: 25 positives in the random sample (one cross-validation fold has none),
# too few to evaluate (same choice as the group's held-out baseline, which needs >= 30 test positives).
TIME_CLASSES = ["bullet", "blitz", "rapid"]
N_FOLDS = 5
SEED = 2026
KEYS = ["player_id", "time_class"]

# Feature families. Context features (rating, band, time class) go into every model, so the
# comparison isolates what timing and engine evaluations add on top of who the player is.
CONTEXT = ["mean_elo", "band_id"]
TIMING = [
    "avg_n_moves", "avg_move_time_mean_s", "avg_move_time_sd_s", "avg_move_time_cv",
    "avg_move_time_p10_s", "avg_move_time_median_s", "avg_move_time_p90_s",
    "avg_share_moves_under_2s", "avg_share_low_clock", "avg_move_time_mean_low_clock_s",
    "avg_move_time_cv_low_clock",
    "sd_n_moves", "sd_move_time_mean_s", "sd_move_time_sd_s", "sd_move_time_cv",
    "sd_move_time_p10_s", "sd_move_time_median_s", "sd_move_time_p90_s",
    "sd_share_moves_under_2s", "sd_share_low_clock", "sd_move_time_mean_low_clock_s",
    "sd_move_time_cv_low_clock",
    "avg_games_per_session", "avg_session_move_time_cv",
    "z_avg_move_time_cv", "z_avg_move_time_cv_low_clock", "z_avg_share_moves_under_2s",
    "z_avg_session_move_time_cv", "z_avg_move_time_mean_s", "z_avg_move_time_median_s",
    "z_avg_share_low_clock", "z_avg_n_moves",
]
EVAL = ["avg_acpl", "sd_acpl", "z_avg_acpl"]
# Leak, kept out of every model: share_games_with_evals (share of the player's games with engine evals).
# A Lichess game only carries evals if someone requested computer analysis, and suspected players' games
# are analysed more often (random sample: 39% of games for flagged players vs 16% for clean ones). The
# feature measures earlier suspicion, not play, and is unknown while a game is live. It is still computed
# in the table and tested once as a leak check (src/model/families.py).
LEAK_CHECK = ["share_games_with_evals"]
# Leak, kept out of every model: activity counts. An account closed for a terms-of-service violation stops
# playing, so how much a player played in the month partly encodes the ban itself (same exclusion as
# Santi's baseline, src/model/train.py on santi/model). Also tested once as a leak check (families.py).
ACTIVITY_LEAK = ["n_games", "total_moves", "n_sessions", "n_multi_game_sessions"]
# B's combined heuristic mixes timing and accuracy terms, so it is only added to the full model
ANOMALY = ["anomaly_score", "anomaly_pct", "n_score_features"]
FAMILIES = {
    "timing": CONTEXT + TIMING,
    "eval": CONTEXT + EVAL,
    "timing_eval": CONTEXT + TIMING + EVAL,
    "full": CONTEXT + TIMING + EVAL + ANOMALY,
}

log = logging.getLogger(STEP)


def lake_paths(cfg: dict) -> dict[str, Path]:
    """Input folders under paths.lake_dir."""
    lake = Path(cfg["paths"]["lake_dir"])
    return {"labels": lake / "labels", "features": lake / "features" / "player",
            "anomaly": lake / "anomaly" / "player"}


def build_table(cfg: dict) -> pd.DataFrame:
    """Join anomaly rows, player features and labels into the modelling table with player-level folds."""
    p = lake_paths(cfg)
    labels = pd.read_parquet(p["labels"], columns=["player_id", "label", "sample_source"])
    anomaly = pd.read_parquet(p["anomaly"], columns=KEYS + [c for c in TIMING + EVAL + ANOMALY if c.startswith("z_")]
                              + ["n_games", "n_games_with_evals", "anomaly_score", "anomaly_pct", "n_score_features"])
    known = labels[labels["label"].isin(["positive", "negative"])]
    log.info("labels: %d players, %d positive/negative (%d unknown dropped)",
             len(labels), len(known), len(labels) - len(known))

    rows = anomaly.merge(known, on="player_id", how="inner")
    rows = rows[rows["time_class"].isin(TIME_CLASSES)]
    feat_cols = (KEYS + [c for c in CONTEXT + TIMING if not c.startswith("z_")] + ["avg_acpl", "sd_acpl"]
                 + [c for c in ACTIVITY_LEAK if c != "n_games"])  # n_games comes from the anomaly table
    features = pd.read_parquet(p["features"], columns=list(dict.fromkeys(feat_cols)),
                               filters=[("player_id", "in", rows["player_id"].unique().tolist())])
    table = rows.merge(features, on=KEYS, how="left", validate="one_to_one")
    if table["mean_elo"].isna().any():
        raise ValueError("anomaly rows without a matching features/player row")

    table["share_games_with_evals"] = table["n_games_with_evals"] / table["n_games"]
    table["y"] = (table["label"] == "positive").astype(np.int8)
    table["fold"] = assign_folds(table)
    log.info("modelling table: %d rows, %d players", len(table), table["player_id"].nunique())
    return table


def population_rows(cfg: dict, time_classes: list[str] | None = None) -> pd.DataFrame:
    """Every (player_id, time_class) row to score, labelled or not: the rows of lake/anomaly/player
    (n_games >= 5) in TIME_CLASSES joined with lake/features/player, with the same columns and
    definitions as build_table (no labels, no folds). `time_classes` limits the rows (to save memory)."""
    p = lake_paths(cfg)
    tcs = time_classes or TIME_CLASSES
    anomaly = pd.read_parquet(p["anomaly"], columns=KEYS + [c for c in TIMING + EVAL + ANOMALY if c.startswith("z_")]
                              + ["n_games", "n_games_with_evals", "anomaly_score", "anomaly_pct", "n_score_features"],
                              filters=[("time_class", "in", tcs)])
    feat_cols = (KEYS + [c for c in CONTEXT + TIMING if not c.startswith("z_")] + ["avg_acpl", "sd_acpl"]
                 + [c for c in ACTIVITY_LEAK if c != "n_games"])  # n_games comes from the anomaly table
    features = pd.read_parquet(p["features"], columns=list(dict.fromkeys(feat_cols)),
                               filters=[("time_class", "in", tcs)])
    rows = anomaly.merge(features, on=KEYS, how="left", validate="one_to_one")
    if rows["mean_elo"].isna().any():
        raise ValueError("anomaly rows without a matching features/player row")
    rows["share_games_with_evals"] = rows["n_games_with_evals"] / rows["n_games"]
    log.info("population %s: %d rows, %d players", ",".join(tcs), len(rows), rows["player_id"].nunique())
    return rows


def assign_folds(table: pd.DataFrame) -> pd.Series:
    """Fold 0..N_FOLDS-1 per player, stratified on the player's label, separately per sample_source."""
    players = table.drop_duplicates("player_id")[["player_id", "y", "sample_source"]].sort_values("player_id")
    fold = pd.Series(-1, index=players["player_id"].values)
    for _, part in players.groupby("sample_source"):
        skf = StratifiedKFold(n_splits=N_FOLDS, shuffle=True, random_state=SEED)
        for k, (_, idx) in enumerate(skf.split(part, part["y"])):
            fold[part["player_id"].values[idx]] = k
    return table["player_id"].map(fold).astype(np.int8)


def population_summary(table: pd.DataFrame) -> pd.DataFrame:
    """Rows, players and positives per sample_source x time_class (aggregates only, no player_id)."""
    g = table.groupby(["sample_source", "time_class"])
    out = pd.DataFrame({"rows": g.size(), "players": g["player_id"].nunique(), "positive_rows": g["y"].sum()})
    out["positive_pct"] = (100 * out["positive_rows"] / out["rows"]).round(3)
    return out.reset_index()


def main() -> None:
    args = build_arg_parser("Build the modelling table for workstream D").parse_args()
    cfg = load_config(args.config, args.months)
    setup_logging(STEP, cfg["paths"]["log_dir"])
    with log_duration(log, "build modelling table"):
        table = build_table(cfg)
    summary = population_summary(table)
    out = REPO_ROOT / "docs" / "validation_results" / "model_population_2026-10.csv"
    summary.to_csv(out, index=False)
    log.info("population summary -> %s\n%s", out, summary.to_string(index=False))
    leak = table.groupby("player_id")["fold"].nunique().max()
    log.info("check: max folds per player = %d (must be 1)", leak)


if __name__ == "__main__":
    main()
