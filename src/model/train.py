"""Workstream D, step 2: cross-validated models and the main results table (model_results.csv).

Run from the repo root with the venv active (after the inputs of src/model/dataset.py are in place):
    PYTHONPATH=. python -m src.model.train --config config/local.yaml [--tag 2026-10]
(src/model/baseline_heldout.py is the group's earlier single-split baseline, kept as a confirmation.)

Design (write it in the report):
  - 5-fold cross-validation with folds assigned per player (src/model/dataset.py), so a player is never
    in training and test at the same time.
  - The main metrics use test folds of `random` players only: they keep the population's base rate.
    The same models are also scored on the held-out rows of both samples together ("mixed"), reported
    separately, because the high-anomaly players were chosen for looking anomalous.
  - Two training sets: random only, and random + high_anomaly (about 3x more positives).
  - Class imbalance: class_weight="balanced" (each positive weighs n_neg / n_pos times a negative).
  - Models: logistic regression (median imputation + missing-value indicators, standardised) and
    histogram gradient boosting (handles missing values natively).
  - Features: timing + engine evaluations + context (MAIN_FEATURES). Step 3 (src/model/families.py)
    showed that adding B's anomaly score ("full") does not change the results, so it is left out.
  - Two levels: one row per player x time class (the modelling grain), and one row per player (score =
    the player's highest score over their time classes, label = the account label), which is the grain
    of lake/scores/player and of the account-level labels. Players with a single time class (no
    "extra chances" from the max) score the same as the others (check in the PR).
  - Every PR-AUC has a bootstrap 95% interval (players resampled within each test fold, 1,000 resamples;
    src/model/metrics.py).
Outputs:
  docs/validation_results/model_results.csv   long format of data dictionary §11 (M1), read by the dashboard:
                                              one row per setting x time class x level x model x metric;
                                              value = mean over the 5 test folds, CI for pr_auc
  data/serving/model_results.csv              same table, the path in config/serving.yaml
  docs/validation_results/model_training_sets_<tag>.csv
                                              random-only vs random + high_anomaly training (wide format)
  data/model/oof_<model>_<train_set>.parquet  out-of-fold scores (player_id, time_class, fold,
                                              sample_source, y, score): input of the next steps,
                                              hashed ids only, git-ignored, never committed
"""

import logging
import time

import numpy as np
import pandas as pd
from sklearn.ensemble import HistGradientBoostingClassifier
from sklearn.impute import SimpleImputer
from sklearn.linear_model import LogisticRegression
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler

from src.common.config import REPO_ROOT, build_arg_parser, load_config
from src.common.logging_setup import log_duration, setup_logging
from src.model.dataset import FAMILIES, N_FOLDS, SEED, TIME_CLASSES, build_table
from src.model.metrics import bootstrap_pr_auc_ci, ranking_metrics
from src.model.predict import model_matrix

STEP = "model_train"
TRAIN_SETS = {"random": ["random"], "random+high_anomaly": ["random", "high_anomaly"]}
EVAL_SETS = {"random": ["random"], "mixed": ["random", "high_anomaly"]}
# Step 3 (src/model/families.py): timing + eval + context scores the same as "full" (B's anomaly score
# adds nothing) with fewer features and no dependency on B's heuristic. ACPL's gain also holds when
# training and testing only on rows that have ACPL, so it is not the missingness of ACPL (check in the PR).
MAIN_FEATURES = "timing_eval"
MAIN_TRAIN = "random+high_anomaly"
# names used in model_results.csv (same vocabulary as src/model/baseline_heldout.py)
MODEL_LABEL = {"gboost": "hgb", "logreg": "logreg"}
FEATURE_LABEL = {"timing_eval": "timing+engine"}
SETTING = {"random": "random_test", "mixed": "mixed_test_optimistic"}


def model_version(tag: str) -> str:
    """Version string of the main model (model_results.csv, model file, lake/scores/player)."""
    return f"hgb-timing-engine-v2-{tag}"
# Rows are player x time class; "player" takes each player's highest score (the grain of lake/scores/player).
LEVELS = ("player_time_class", "player")

log = logging.getLogger(STEP)


def make_model(name: str, class_weight: str | None = "balanced"):
    """A fresh, unfitted model. Balanced class weights by default (None for the undersampling runs)."""
    if name == "logreg":
        return make_pipeline(
            SimpleImputer(strategy="median", add_indicator=True),
            StandardScaler(),
            LogisticRegression(class_weight=class_weight, max_iter=3000, C=1.0),
        )
    if name == "gboost":
        return HistGradientBoostingClassifier(
            class_weight=class_weight, learning_rate=0.05, max_iter=300, max_leaf_nodes=31,
            min_samples_leaf=50, l2_regularization=1.0, early_stopping=False, random_state=SEED,
        )
    raise ValueError(name)


def design_matrix(table: pd.DataFrame, features: list[str]) -> pd.DataFrame:
    """Feature columns plus one indicator per time class (all models see which time class a row is).

    Same function as the saved model uses when scoring (src/model/predict.py), so both always match.
    """
    return model_matrix(table, features, TIME_CLASSES)


def cross_validate(table: pd.DataFrame, model_name: str, train_sources: list[str], features: list[str],
                   train_filter: pd.Series | None = None, class_weight: str | None = "balanced") -> pd.DataFrame:
    """Out-of-fold scores for every row: for fold k, train on the other folds' rows of `train_sources`.

    `train_filter` (optional boolean Series on `table`) further restricts the training rows, e.g. to
    undersample negatives. Test rows are never filtered.
    """
    x_all = design_matrix(table, features)
    oof = pd.Series(np.nan, index=table.index)
    for k in range(N_FOLDS):
        train = (table["fold"] != k) & table["sample_source"].isin(train_sources)
        if train_filter is not None:
            train &= train_filter
        model = make_model(model_name, class_weight).fit(x_all[train], table.loc[train, "y"])
        test = table["fold"] == k
        oof[test] = model.predict_proba(x_all[test])[:, 1]
    return table[["player_id", "time_class", "fold", "sample_source", "y"]].assign(score=oof.values)


def player_level(oof: pd.DataFrame) -> pd.DataFrame:
    """One row per player: the highest score over the player's time classes (folds are per player)."""
    return (oof.groupby(["player_id", "fold", "sample_source"], as_index=False)
               .agg(y=("y", "max"), score=("score", "max")))


def fold_metrics(oof: pd.DataFrame, eval_sources: list[str]) -> pd.DataFrame:
    """Metrics per test fold, on the rows of `eval_sources` only."""
    rows = []
    for k in range(N_FOLDS):
        part = oof[(oof["fold"] == k) & oof["sample_source"].isin(eval_sources)]
        m = ranking_metrics(part["y"].values, part["score"].values)
        rows.append({"fold": k, "n_test_rows": len(part), "n_test_positive": int(part["y"].sum()), **m})
    return pd.DataFrame(rows)


def summarise_oof(oof: pd.DataFrame, eval_sources: list[str], **keys) -> dict:
    """summarise() of the per-fold metrics plus the bootstrap 95% interval of the fold-mean PR-AUC."""
    out = summarise(fold_metrics(oof, eval_sources), **keys)
    out["pr_auc_ci_low"], out["pr_auc_ci_high"] = bootstrap_pr_auc_ci(oof[oof["sample_source"].isin(eval_sources)])
    return out


def long_rows(oof: pd.DataFrame, eval_sources: list[str], version: str, **keys) -> list[dict]:
    """model_results.csv rows (long format, one per metric) for one model on one set of test rows."""
    per_fold = fold_metrics(oof, eval_sources)
    ci = bootstrap_pr_auc_ci(oof[oof["sample_source"].isin(eval_sources)])
    base = {"model_version": version, **keys, "n_test": int(per_fold["n_test_rows"].sum()),
            "n_test_positive": int(per_fold["n_test_positive"].sum())}
    rows = []
    for metric in per_fold.columns.drop(["fold", "n_test_rows", "n_test_positive"]):
        lo, hi = ci if metric == "pr_auc" else ("", "")
        rows.append({**base, "metric": metric, "value": round(float(per_fold[metric].mean()), 6),
                     "ci_low": lo, "ci_high": hi, "sd_over_folds": round(float(per_fold[metric].std(ddof=1)), 6)})
    return rows


def summarise(per_fold: pd.DataFrame, **keys) -> dict:
    """Mean and sd over folds of every metric, plus the summed test sizes."""
    out = dict(keys)
    out["n_test_rows"] = int(per_fold["n_test_rows"].sum())
    out["n_test_positive"] = int(per_fold["n_test_positive"].sum())
    for col in per_fold.columns.drop(["fold", "n_test_rows", "n_test_positive"]):
        out[f"{col}_mean"] = round(float(per_fold[col].mean()), 4)
        out[f"{col}_sd"] = round(float(per_fold[col].std(ddof=1)), 4)
    return out


def main() -> None:
    parser = build_arg_parser("Workstream D: cross-validated models and model_results.csv")
    parser.add_argument("--tag", default="2026-10", help="data month(s) of the inputs, used in output names")
    args = parser.parse_args()
    cfg = load_config(args.config, args.months)
    setup_logging(STEP, cfg["paths"]["log_dir"])
    model_dir = REPO_ROOT / "data" / "model"
    model_dir.mkdir(parents=True, exist_ok=True)

    table = build_table(cfg)
    if (table.groupby("player_id")["fold"].nunique() > 1).any():
        raise ValueError("a player is in more than one fold")
    features = FAMILIES[MAIN_FEATURES]
    version = model_version(args.tag)
    long, wide = [], []
    for model_name in ("logreg", "gboost"):
        for train_name, sources in TRAIN_SETS.items():
            t0 = time.perf_counter()
            with log_duration(log, f"{model_name} trained on {train_name}"):
                oof = cross_validate(table, model_name, sources, features)
            oof.to_parquet(model_dir / f"oof_{model_name}_{train_name.replace('+', '_')}.parquet", index=False)
            fit_seconds = round(time.perf_counter() - t0, 1)
            for level in LEVELS:
                scored = oof if level == "player_time_class" else player_level(oof)
                for eval_name, eval_sources in EVAL_SETS.items():
                    row = summarise_oof(scored, eval_sources, model=model_name, train_set=train_name,
                                        features=MAIN_FEATURES, eval_set=eval_name, level=level)
                    row["fit_seconds"] = fit_seconds
                    wide.append(row)
                    log.info("%s / train=%s / eval=%s / %s: PR-AUC %.4f [%.4f, %.4f] (prevalence %.4f)", model_name,
                             train_name, eval_name, level, row["pr_auc_mean"], row["pr_auc_ci_low"],
                             row["pr_auc_ci_high"], row["prevalence_mean"])
            if train_name != MAIN_TRAIN:
                continue
            # model_results.csv: the main training set; all classes together and per time class (row level),
            # and the player level
            keys = {"train_time_class": "all", "feature_set": FEATURE_LABEL[MAIN_FEATURES],
                    "model": MODEL_LABEL[model_name]}
            for eval_name, eval_sources in EVAL_SETS.items():
                for tc in ["all"] + list(TIME_CLASSES):
                    part = oof if tc == "all" else oof[oof["time_class"] == tc]
                    long += long_rows(part, eval_sources, version, setting=SETTING[eval_name], time_class=tc,
                                      level="player_time_class", **keys)
                long += long_rows(player_level(oof), eval_sources, version, setting=SETTING[eval_name],
                                  time_class="all", level="player", **keys)

    cols = ["model_version", "setting", "train_time_class", "time_class", "feature_set", "model", "n_test",
            "n_test_positive", "metric", "value", "ci_low", "ci_high", "level", "sd_over_folds"]
    res = pd.DataFrame(long)[cols]
    out = REPO_ROOT / "docs" / "validation_results" / "model_results.csv"
    res.to_csv(out, index=False)
    serving = REPO_ROOT / "data" / "serving"
    serving.mkdir(parents=True, exist_ok=True)
    res.to_csv(serving / "model_results.csv", index=False)
    pd.DataFrame(wide).to_csv(REPO_ROOT / "docs" / "validation_results" / f"model_training_sets_{args.tag}.csv",
                              index=False)
    log.info("results -> %s (%d rows), %s and model_training_sets_%s.csv", out, len(res),
             serving / "model_results.csv", args.tag)

if __name__ == "__main__":
    main()
