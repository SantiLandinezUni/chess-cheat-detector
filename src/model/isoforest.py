"""Workstream D, step 4b: Isolation Forest as an unsupervised baseline and as an input feature (feedback 4.2).

Run from the repo root with the venv active:
    PYTHONPATH=. python -m src.model.isoforest --config config/local.yaml [--tag 2026-10]

Design (write it in the report):
  - Isolation Forest (IF) on the same features as the main model (MAIN_FEATURES), missing values filled
    with the training median. One IF per time class, because "normal" move times differ a lot between
    bullet and rapid. It never sees labels.
  - Fitted inside the cross-validation: for test fold k, the IF is fitted on the random players of the
    other folds (a sample of the real population, so "anomalous" means unusual for the population).
    Its score = -score_samples (higher = more anomalous).
  - A second IF uses only workstream B's z-scores (deviation from the player's rating band x time class),
    so that being unusual but innocent (very high rating, many games, slow play) is not "anomalous".
  - Unsupervised baselines, ranked directly: both IF scores, and workstream B's combined anomaly_score.
  - Two-stage model: each IF score added as one more feature of the supervised model; PR-AUC with vs
    without it. A sequence model over windows of moves is left as further work.
  - Evaluated on random players only, at both levels.
Outputs:
  docs/validation_results/model_isoforest_<tag>.csv
  data/model/oof_isoforest.parquet   out-of-fold IF scores (hashed ids only, git-ignored)
"""

import logging
import time

import numpy as np
import pandas as pd
from sklearn.ensemble import IsolationForest
from sklearn.impute import SimpleImputer

from src.common.config import REPO_ROOT, build_arg_parser, load_config
from src.common.logging_setup import log_duration, setup_logging
from src.model.dataset import FAMILIES, N_FOLDS, SEED, TIME_CLASSES, build_table
from src.model.train import (LEVELS, MAIN_FEATURES, TRAIN_SETS, cross_validate, design_matrix,
                             make_model, player_level, summarise_oof)

STEP = "model_isoforest"
MODEL = "gboost"
TRAIN = "random+high_anomaly"
IF_FIT_SOURCES = ["random"]
# workstream B's robust z-scores (timing and accuracy vs the player's rating band x time class)
Z_FEATURES = [c for c in FAMILIES[MAIN_FEATURES] if c.startswith("z_")]

log = logging.getLogger(STEP)


def isoforest_scores(table: pd.DataFrame, features: list[str], fit_rows: pd.Series) -> pd.Series:
    """Anomaly score for every row of `table` from one IF per time class fitted on `fit_rows` only."""
    out = pd.Series(np.nan, index=table.index)
    for tc in TIME_CLASSES:
        in_tc = table["time_class"] == tc
        fit = in_tc & fit_rows
        imputer = SimpleImputer(strategy="median", keep_empty_features=True).fit(table.loc[fit, features])
        forest = IsolationForest(n_estimators=300, max_samples=256, random_state=SEED, n_jobs=-1)
        forest.fit(imputer.transform(table.loc[fit, features]))
        out[in_tc] = -forest.score_samples(imputer.transform(table.loc[in_tc, features]))
    return out


def cross_fitted_isoforest(table: pd.DataFrame, features: list[str]) -> pd.DataFrame:
    """IF score per fold: `if_oof` (row of fold k scored by the IF fitted without fold k) and, for the
    two-stage model, `if_fold_<j>` = the scores of every row from the IF fitted without fold j."""
    cols = {}
    for k in range(N_FOLDS):
        fit_rows = (table["fold"] != k) & table["sample_source"].isin(IF_FIT_SOURCES)
        cols[f"if_fold_{k}"] = isoforest_scores(table, features, fit_rows)
    scores = pd.DataFrame(cols)
    scores["if_oof"] = [scores.at[i, f"if_fold_{f}"] for i, f in zip(table.index, table["fold"])]
    return scores


def two_stage_oof(table: pd.DataFrame, features: list[str], scores: pd.DataFrame) -> pd.DataFrame:
    """Supervised model with the IF score as an extra feature. For test fold k, training and test rows
    both get the score of the IF fitted without fold k, so fold k never influences its own features."""
    parts = []
    for k in range(N_FOLDS):
        t = table.assign(if_score=scores[f"if_fold_{k}"])
        oof_k = cross_validate_one_fold(t, features + ["if_score"], k)
        parts.append(oof_k)
    return pd.concat(parts).loc[table.index]


def cross_validate_one_fold(table: pd.DataFrame, features: list[str], k: int) -> pd.DataFrame:
    """Out-of-fold scores of fold k only (same training rule as train.cross_validate)."""
    x = design_matrix(table, features)
    train = (table["fold"] != k) & table["sample_source"].isin(TRAIN_SETS[TRAIN])
    test = table["fold"] == k
    model = make_model(MODEL).fit(x[train], table.loc[train, "y"])
    return table.loc[test, ["player_id", "time_class", "fold", "sample_source", "y"]].assign(
        score=model.predict_proba(x[test])[:, 1])


def main() -> None:
    parser = build_arg_parser("Workstream D: Isolation Forest baseline and two-stage model")
    parser.add_argument("--tag", default="2026-10")
    args = parser.parse_args()
    cfg = load_config(args.config, args.months)
    setup_logging(STEP, cfg["paths"]["log_dir"])
    model_dir = REPO_ROOT / "data" / "model"

    table = build_table(cfg)
    features = FAMILIES[MAIN_FEATURES]
    keys = table[["player_id", "time_class", "fold", "sample_source", "y"]]

    with log_duration(log, "cross-fitted isolation forests (model features)"):
        scores = cross_fitted_isoforest(table, features)
    # Second IF on workstream B's z-scores only: deviations from the player's own rating band x time class,
    # so being unusual but innocent (very high rating, many games, slow play) does not count as anomalous.
    with log_duration(log, "cross-fitted isolation forests (B z-scores)"):
        scores_z = cross_fitted_isoforest(table, Z_FEATURES)
    keys.assign(score=scores["if_oof"].values, score_z=scores_z["if_oof"].values).to_parquet(
        model_dir / "oof_isoforest.parquet", index=False)

    # name -> (IF input features, run)
    runs = {
        "isolation_forest (unsupervised)": (MAIN_FEATURES, lambda: keys.assign(score=scores["if_oof"].values)),
        "isolation_forest on z-scores (unsupervised)": ("z_scores", lambda: keys.assign(score=scores_z["if_oof"].values)),
        # 0.2% of rows have no combined score (no feature could be scored); they rank last
        "B anomaly_score (unsupervised)": ("-", lambda: keys.assign(score=table["anomaly_score"].fillna(0).values)),
        "gboost without IF": ("-", lambda: cross_validate(table, MODEL, TRAIN_SETS[TRAIN], features)),
        "gboost with IF score (two-stage)": (MAIN_FEATURES, lambda: two_stage_oof(table, features, scores)),
        "gboost with z-score IF (two-stage)": ("z_scores", lambda: two_stage_oof(table, features, scores_z)),
    }
    results = []
    for name, (if_features, run) in runs.items():
        t0 = time.perf_counter()
        with log_duration(log, name):
            oof = run()
        for level in LEVELS:
            scored = oof if level == "player_time_class" else player_level(oof)
            row = summarise_oof(scored, ["random"], variant=name, features=MAIN_FEATURES,
                            if_features=if_features, eval_set="random", level=level)
            row["fit_seconds"] = round(time.perf_counter() - t0, 1)
            results.append(row)
            log.info("%s / %s: PR-AUC %.4f ± %.4f", name, level, row["pr_auc_mean"], row["pr_auc_sd"])

    out = REPO_ROOT / "docs" / "validation_results" / f"model_isoforest_{args.tag}.csv"
    pd.DataFrame(results).to_csv(out, index=False)
    log.info("results -> %s", out)


if __name__ == "__main__":
    main()
