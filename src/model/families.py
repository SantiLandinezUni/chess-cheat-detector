"""Workstream D, step 3: which signals carry the detection? Timing vs engine evaluations vs both.

Run from the repo root with the venv active:
    PYTHONPATH=. python -m src.model.families --config config/local.yaml [--tag 2026-10]

Design (write it in the report):
  - Same cross-validation, folds and training set as the best setup of step 2 (random + high_anomaly),
    evaluated on random players only.
  - Feature sets: context only (rating, band), timing, eval, timing + eval,
    full (adds B's anomaly score), timing / eval WITHOUT context, to see each signal on its own, and a
    leak checks (the main set + share_games_with_evals, + activity counts; activity counts alone).
  - Timing + context is also the lower bound of the main model: the eval features are computed only on
    games someone asked to analyse, which may be a player's most suspicious games (selection bias);
    timing exists for every game and has no such bias.
  - Two evaluation populations: all rows, and only rows where the player has at least one game with
    engine evaluations (the comparison that is fair to the eval features).
Output:
  docs/validation_results/model_families_<tag>.csv   one row per model x feature set x evaluation population
"""

import logging
import time

import pandas as pd

from src.common.config import REPO_ROOT, build_arg_parser, load_config
from src.common.logging_setup import log_duration, setup_logging
from src.model.dataset import ACTIVITY_LEAK, CONTEXT, EVAL, FAMILIES, LEAK_CHECK, TIMING, build_table
from src.model.train import TRAIN_SETS, cross_validate, summarise_oof

STEP = "model_families"
FEATURE_SETS = {
    "context_only": CONTEXT,
    "timing_no_context": TIMING,
    "eval_no_context": EVAL,
    **FAMILIES,  # timing, eval, timing_eval, full (all include context)
    # leak checks: the main feature set plus each excluded leak (see dataset.py)
    "timing_eval + share_games_with_evals (leak check)": FAMILIES["timing_eval"] + LEAK_CHECK,
    "timing_eval + activity counts (leak check)": FAMILIES["timing_eval"] + ACTIVITY_LEAK,
    "activity counts only (leak check)": ACTIVITY_LEAK,
}
TRAIN = "random+high_anomaly"

log = logging.getLogger(STEP)


def main() -> None:
    parser = build_arg_parser("Workstream D: feature-family comparison")
    parser.add_argument("--tag", default="2026-10")
    parser.add_argument("--models", default="gboost,logreg")
    args = parser.parse_args()
    cfg = load_config(args.config, args.months)
    setup_logging(STEP, cfg["paths"]["log_dir"])

    table = build_table(cfg)
    has_eval = table["n_games_with_evals"] > 0
    log.info("rows with >= 1 evaluated game: %d of %d (%.1f%%)", has_eval.sum(), len(table), 100 * has_eval.mean())
    results = []
    for model_name in args.models.split(","):
        for set_name, features in FEATURE_SETS.items():
            t0 = time.perf_counter()
            with log_duration(log, f"{model_name} / {set_name}"):
                oof = cross_validate(table, model_name, TRAIN_SETS[TRAIN], features)
            for pop_name, mask in (("all_rows", None), ("rows_with_evals", has_eval)):
                part = oof if mask is None else oof[mask.values]
                row = summarise_oof(part, ["random"], model=model_name, train_set=TRAIN,
                                features=set_name, n_features=len(features), eval_set="random",
                                population=pop_name)
                row["fit_seconds"] = round(time.perf_counter() - t0, 1)
                results.append(row)
                log.info("%s / %s / %s: PR-AUC %.4f ± %.4f", model_name, set_name, pop_name,
                         row["pr_auc_mean"], row["pr_auc_sd"])

    out = REPO_ROOT / "docs" / "validation_results" / f"model_families_{args.tag}.csv"
    pd.DataFrame(results).to_csv(out, index=False)
    log.info("results -> %s", out)


if __name__ == "__main__":
    main()
