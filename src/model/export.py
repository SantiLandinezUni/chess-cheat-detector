"""Workstream D, step 6a + 6b: the final model file and lake/scores/player.

Run from the repo root with the venv active, after src.model.train (its out-of-fold scores fit the calibrator):
    PYTHONPATH=. python -m src.model.export --config config/local.yaml [--tag 2026-10]

Design (write it in the report):
  - Final model = the main model of the evaluation (gradient boosting, balanced class weights,
    MAIN_FEATURES), refitted once on ALL labelled rows (random + high_anomaly, all folds).
  - Calibrator = Platt scaling fitted on the out-of-fold player-level scores of the random players
    (step 4c), so `score` is a probability for the real population. The refitted model has seen about
    25% more data than each cross-validation model, so its scores may be slightly sharper; the
    calibration measured in step 4c is the honest estimate.
  - lake/scores/player scores EVERY player with at least one (player, time class) row in
    lake/anomaly/player (n_games >= 5) for bullet, blitz or rapid, labelled or not.
    `in_training` = the player's label was used to fit the final model: their score is in-sample and
    optimistic; use the cross-validation results for evaluation, never these scores.
  - Scores say "risk", not that a player cheats: labels are proxies.
Outputs (none of them is committed: player scores and the model file stay off GitHub, hashed or not):
  models/player_risk_<version>.joblib     model dict (src/model/predict.py), loadable without training code
  models/player_risk_<version>.json       the same metadata in readable form (no model)
  <lake_dir>/scores/player/part-00000.parquet
      player_id, score, tier, raw_score, top_time_class, n_time_classes, in_training, model_version, scored_at
  docs/validation_results/model_scores_summary_<tag>.csv   players per tier (all / labelled / unlabelled)
"""

import json
import logging
import time
from datetime import datetime, timezone
from pathlib import Path

import joblib
import numpy as np
import pandas as pd
import sklearn

from src.common.config import REPO_ROOT, build_arg_parser, load_config
from src.common.logging_setup import log_duration, setup_logging
from src.model.calibrate import fit_platt
from src.model.dataset import FAMILIES, TIME_CLASSES, build_table, population_rows
from src.model.predict import TIERS, load_bundle, players_from_raw, raw_scores
from src.model.train import MAIN_FEATURES, TRAIN_SETS, design_matrix, make_model, model_version, player_level

STEP = "model_export"
MODEL = "gboost"
TRAIN = "random+high_anomaly"
OOF_FILE = "data/model/oof_gboost_random_high_anomaly.parquet"

log = logging.getLogger(STEP)


def fit_final(table: pd.DataFrame, features: list[str]):
    """The main model refitted on every labelled row of the training samples."""
    train = table["sample_source"].isin(TRAIN_SETS[TRAIN])
    return make_model(MODEL).fit(design_matrix(table[train], features), table.loc[train, "y"]), int(train.sum())


def main() -> None:
    parser = build_arg_parser("Workstream D: final model file and lake/scores/player")
    parser.add_argument("--tag", default="2026-10")
    args = parser.parse_args()
    cfg = load_config(args.config, args.months)
    setup_logging(STEP, cfg["paths"]["log_dir"])
    t_start = time.perf_counter()
    version = model_version(args.tag)
    features = FAMILIES[MAIN_FEATURES]

    table = build_table(cfg)
    with log_duration(log, "fit final model"):
        model, n_train = fit_final(table, features)

    oof = pd.read_parquet(REPO_ROOT / OOF_FILE)
    cal_players = player_level(oof[oof["sample_source"] == "random"])
    calibrator = fit_platt(cal_players["score"].values, cal_players["y"].values)
    log.info("calibrator fitted on %d random players (%d flagged)", len(cal_players), cal_players["y"].sum())

    meta = {"model_version": version, "features": features, "time_classes": list(TIME_CLASSES),
            "tiers": TIERS, "sklearn_version": sklearn.__version__,
            "trained_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "train_samples": TRAIN_SETS[TRAIN], "n_train_rows": n_train,
            "n_train_positive_rows": int(table.loc[table["sample_source"].isin(TRAIN_SETS[TRAIN]), "y"].sum()),
            "calibration": "Platt on out-of-fold player-level scores of random players",
            "player_score": "highest raw score over the player's time classes, then calibrated"}
    model_dir = REPO_ROOT / "models"
    model_dir.mkdir(exist_ok=True)
    path = model_dir / f"player_risk_{version}.joblib"
    joblib.dump({**meta, "model": model, "calibrator": calibrator}, path, compress=3)
    (model_dir / f"player_risk_{version}.json").write_text(json.dumps(meta, indent=2))
    log.info("model -> %s (%.1f MB)", path, path.stat().st_size / 1e6)

    # reload check: the saved file must reproduce the in-memory model's scores exactly
    bundle = load_bundle(path)
    check = table.sample(n=min(5000, len(table)), random_state=0)
    if not np.allclose(raw_scores(bundle, check), model.predict_proba(design_matrix(check, features))[:, 1]):
        raise ValueError("reloaded model does not reproduce the scores")

    trained_players = set(table.loc[table["sample_source"].isin(TRAIN_SETS[TRAIN]), "player_id"])
    labelled = table[["player_id", "time_class"] + features]
    del table, oof, model, check
    with log_duration(log, "score the population (one time class at a time, to keep memory low)"):
        raw, n_checked = [], 0
        for tc in TIME_CLASSES:
            rows = population_rows(cfg, [tc])
            # consistency check: labelled rows must have exactly the features they were trained with
            both = labelled[labelled["time_class"] == tc].merge(rows[["player_id", "time_class"] + features],
                                                                 on=["player_id", "time_class"], suffixes=("", "_p"))
            if len(both) != (labelled["time_class"] == tc).sum() or not all(
                    both[f].equals(both[f + "_p"]) for f in features):
                raise ValueError(f"population rows differ from the modelling table ({tc})")
            n_checked += len(both)
            raw.append(rows[["player_id", "time_class"]].assign(raw_score=raw_scores(bundle, rows)))
            del rows, both
        scores = players_from_raw(bundle, pd.concat(raw, ignore_index=True))
    log.info("consistency check passed on %d labelled rows", n_checked)
    scores["in_training"] = scores["player_id"].isin(trained_players)
    scores["scored_at"] = pd.Timestamp.now(tz="UTC").tz_localize(None)  # UTC, tz-naive like the rest of the lake
    scores = scores[["player_id", "score", "tier", "raw_score", "top_time_class", "n_time_classes",
                     "in_training", "model_version", "scored_at"]]
    if scores["player_id"].duplicated().any():
        raise ValueError("duplicate player_id in scores/player")

    out_dir = Path(cfg["paths"]["lake_dir"]) / "scores" / "player"
    out_dir.mkdir(parents=True, exist_ok=True)
    for old in out_dir.glob("*.parquet"):  # idempotent: a rerun replaces the table
        old.unlink()
    scores.to_parquet(out_dir / "part-00000.parquet", index=False, compression="zstd")

    summary = []
    for group, part in (("all", scores), ("labelled (in training)", scores[scores["in_training"]]),
                        ("unlabelled", scores[~scores["in_training"]])):
        for name, _ in TIERS:
            n = int((part["tier"] == name).sum())
            summary.append({"players": group, "tier": name, "n": n, "share": round(n / max(1, len(part)), 4)})
    pd.DataFrame(summary).to_csv(REPO_ROOT / "docs" / "validation_results" / f"model_scores_summary_{args.tag}.csv",
                                 index=False)
    log.info("scores/player: %d players (%d in training) -> %s; tiers: %s; total %.1f s", len(scores),
             scores["in_training"].sum(), out_dir, scores["tier"].value_counts().to_dict(),
             time.perf_counter() - t_start)


if __name__ == "__main__":
    main()
