"""Workstream D, step 4a: class weights vs undersampling (professor feedback 4.3).

Run from the repo root with the venv active:
    PYTHONPATH=. python -m src.model.imbalance --config config/local.yaml [--tag 2026-10]

Design (write it in the report):
  - Same model, features, folds and training set as the main model (train.py: gradient boosting,
    MAIN_FEATURES, random + high_anomaly).
  - Variants: balanced class weights (the main model); no imbalance handling at all (reference);
    random undersampling of the training negatives to 1, 5 and 10 negatives per positive, without
    class weights. Only training rows are undersampled; test folds are never touched.
  - Evaluated on random players only, at both levels (player x time class, player).
Output:
  docs/validation_results/model_imbalance_<tag>.csv
"""

import logging
import time

import numpy as np
import pandas as pd

from src.common.config import REPO_ROOT, build_arg_parser, load_config
from src.common.logging_setup import log_duration, setup_logging
from src.model.dataset import FAMILIES, SEED, build_table
from src.model.train import (LEVELS, MAIN_FEATURES, TRAIN_SETS, cross_validate, player_level,
                             summarise_oof)

STEP = "model_imbalance"
MODEL = "gboost"
TRAIN = "random+high_anomaly"
RATIOS = (1, 5, 10)

log = logging.getLogger(STEP)


def undersample_mask(table: pd.DataFrame, sources: list[str], ratio: int, seed: int = SEED) -> pd.Series:
    """Keep every positive and a random `ratio` x n_positive negatives among the rows of `sources`.

    Built once over all folds; each fold's training part keeps about the same ratio. Rows outside
    `sources` stay True (cross_validate already excludes them from training).
    """
    pool = table["sample_source"].isin(sources)
    neg = table.index[pool & (table["y"] == 0)]
    n_keep = min(len(neg), ratio * int((pool & (table["y"] == 1)).sum()))
    keep = np.random.default_rng(seed).choice(neg, size=n_keep, replace=False)
    mask = pd.Series(True, index=table.index)
    mask[neg] = False
    mask[keep] = True
    return mask


def main() -> None:
    parser = build_arg_parser("Workstream D: class weights vs undersampling")
    parser.add_argument("--tag", default="2026-10")
    args = parser.parse_args()
    cfg = load_config(args.config, args.months)
    setup_logging(STEP, cfg["paths"]["log_dir"])

    table = build_table(cfg)
    features = FAMILIES[MAIN_FEATURES]
    sources = TRAIN_SETS[TRAIN]
    variants = {"class_weights": (None, "balanced"), "none": (None, None)}
    for r in RATIOS:
        variants[f"undersample_1to{r}"] = (undersample_mask(table, sources, r), None)

    results = []
    for name, (mask, class_weight) in variants.items():
        n_train = int((table["sample_source"].isin(sources) & (True if mask is None else mask)).sum())
        t0 = time.perf_counter()
        with log_duration(log, name):
            oof = cross_validate(table, MODEL, sources, features, train_filter=mask, class_weight=class_weight)
        fit_seconds = round(time.perf_counter() - t0, 1)
        for level in LEVELS:
            scored = oof if level == "player_time_class" else player_level(oof)
            row = summarise_oof(scored, ["random"], model=MODEL, train_set=TRAIN, features=MAIN_FEATURES,
                            imbalance=name, n_train_rows_all_folds=n_train, eval_set="random", level=level)
            row["fit_seconds"] = fit_seconds
            results.append(row)
            log.info("%s / %s: PR-AUC %.4f ± %.4f", name, level, row["pr_auc_mean"], row["pr_auc_sd"])

    out = REPO_ROOT / "docs" / "validation_results" / f"model_imbalance_{args.tag}.csv"
    pd.DataFrame(results).to_csv(out, index=False)
    log.info("results -> %s", out)


if __name__ == "__main__":
    main()
