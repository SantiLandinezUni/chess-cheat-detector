"""Workstream D, step 5: generalisation across time classes (the group's choice of generalisation test).

Run from the repo root with the venv active:
    PYTHONPATH=. python -m src.model.generalise --config config/local.yaml [--tag 2026-10] [--zscores]

Design (write it in the report):
  - Question: does what the model learns about flagged players in some time controls carry over to a
    time control it never saw in training?
  - Same model, features and training samples as the main model (train.py: gradient boosting, balanced
    class weights, MAIN_FEATURES, random + high_anomaly); evaluated on random players only.
  - Training sets: each single time class; the others (leave one time class out); all of them (the
    main model). Every training set is scored on every time class.
  - No player leakage: the player-level folds still apply, so the rows of test fold k (any time class)
    are scored by a model trained on the other folds only. A player who plays blitz and rapid is never
    in training through blitz and in the test set through rapid.
  - Base rates differ by time class (rapid about 2.0%, the others about 1.3%), so the table also gives
    lift = PR-AUC / base rate.
  - --zscores: the same test with workstream B's z-scores (deviation from the player's own rating band x
    time class) instead of the raw timing and accuracy features, to see whether poor transfer comes from
    the different scales of the time classes (step 5c).
Outputs:
  docs/validation_results/model_generalisation_<tag>.csv   one row per training set x test time class
  docs/figures/model_generalisation_time_class.png         heatmap of PR-AUC (with --zscores: *_zscores.png)
"""

import logging

import numpy as np
import pandas as pd
from matplotlib.colors import LinearSegmentedColormap

from src.common.config import REPO_ROOT, build_arg_parser, load_config
from src.common.logging_setup import log_duration, setup_logging
from src.model.dataset import CONTEXT, FAMILIES, TIME_CLASSES, build_table
from src.model.figstyle import BLUE, GREY, apply_style, plt
from src.model.train import MAIN_FEATURES, TRAIN_SETS, cross_validate, summarise_oof

STEP = "model_generalise"
MODEL = "gboost"
TRAIN = "random+high_anomaly"

log = logging.getLogger(STEP)


def training_sets() -> dict[str, list[str]]:
    """Name -> time classes used for training: each class alone, leave-one-out, and all of them."""
    sets = {f"{tc} only": [tc] for tc in TIME_CLASSES}
    sets.update({f"all except {tc}": [c for c in TIME_CLASSES if c != tc] for tc in TIME_CLASSES})
    sets["all (main model)"] = list(TIME_CLASSES)
    return sets


def transfer_table(table: pd.DataFrame, features: list[str], feature_label: str) -> pd.DataFrame:
    """Metrics of every training set on every test time class (random players, row level)."""
    rows = []
    for name, classes in training_sets().items():
        with log_duration(log, f"train on {name}"):
            oof = cross_validate(table, MODEL, TRAIN_SETS[TRAIN], features,
                                 train_filter=table["time_class"].isin(classes))
        for tc in TIME_CLASSES:
            row = summarise_oof(oof[oof["time_class"] == tc], ["random"], features=feature_label,
                            train_on=name, n_train_classes=len(classes), test_on=tc,
                            seen_in_training=tc in classes, eval_set="random")
            row["lift_mean"] = round(row["pr_auc_mean"] / row["prevalence_mean"], 2)
            rows.append(row)
            log.info("train %s -> test %s: PR-AUC %.4f ± %.4f (lift %.1f)", name, tc, row["pr_auc_mean"],
                     row["pr_auc_sd"], row["lift_mean"])
    return pd.DataFrame(rows)


def heatmap(res: pd.DataFrame, path, title: str) -> None:
    """PR-AUC per training set (rows) x test time class (columns); held-out cells outlined."""
    apply_style()
    order = list(training_sets())
    grid = res.pivot(index="train_on", columns="test_on", values="pr_auc_mean").loc[order, TIME_CLASSES]
    sd = res.pivot(index="train_on", columns="test_on", values="pr_auc_sd").loc[order, TIME_CLASSES]
    seen = res.pivot(index="train_on", columns="test_on", values="seen_in_training").loc[order, TIME_CLASSES]
    pos = res.drop_duplicates("test_on").set_index("test_on").loc[TIME_CLASSES]

    cmap = LinearSegmentedColormap.from_list("blue", ["#ffffff", BLUE])
    fig, ax = plt.subplots(figsize=(7.4, 6.4))
    ax.imshow(grid.values, cmap=cmap, vmin=0, vmax=0.6, aspect="auto")
    ax.grid(False)
    for i in range(len(order)):
        for j in range(len(TIME_CLASSES)):
            v = grid.values[i, j]
            ax.text(j, i, f"{v:.2f}\n±{sd.values[i, j]:.2f}", ha="center", va="center", fontsize=9,
                    color="white" if v > 0.38 else "#222222", fontweight="normal" if seen.values[i, j] else "bold")
    for i in range(len(order)):  # separate the three groups of rows
        if order[i].startswith("all except") and not order[i - 1].startswith("all except"):
            ax.axhline(i - 0.5, color=GREY, linewidth=1.2)
        if order[i].startswith("all (main"):
            ax.axhline(i - 0.5, color=GREY, linewidth=1.2)
    ax.set_xticks(range(len(TIME_CLASSES)), [f"{tc}\n{int(p)} flagged\nbase {b:.1%}" for tc, p, b in
                                            zip(TIME_CLASSES, pos["n_test_positive"], pos["prevalence_mean"])],
                  fontsize=9)
    ax.set_yticks(range(len(order)), [f"train: {o}" for o in order], fontsize=9)
    ax.tick_params(length=0)
    for s in ax.spines.values():
        s.set_visible(False)
    ax.set_xlabel("Test time class (random players)")
    ax.set_title(title)
    fig.text(0.01, -0.02, "PR-AUC, mean ± sd over 5 player-level folds. Bold = time class not seen in training. "
             "Gradient boosting, timing + eval features.", fontsize=8, color=GREY)
    fig.savefig(path)
    plt.close(fig)


def main() -> None:
    parser = build_arg_parser("Workstream D: generalisation across time classes")
    parser.add_argument("--tag", default="2026-10")
    parser.add_argument("--zscores", action="store_true", help="use B's z-scores (+ context) instead (step 5c)")
    args = parser.parse_args()
    cfg = load_config(args.config, args.months)
    setup_logging(STEP, cfg["paths"]["log_dir"])

    table = build_table(cfg)
    if args.zscores:
        features = CONTEXT + [c for c in FAMILIES[MAIN_FEATURES] if c.startswith("z_")]
        label, suffix = "z_scores", "_zscores"
    else:
        features, label, suffix = FAMILIES[MAIN_FEATURES], MAIN_FEATURES, ""
    res = transfer_table(table, features, label)

    out = REPO_ROOT / "docs" / "validation_results" / f"model_generalisation{suffix}_{args.tag}.csv"
    res.to_csv(out, index=False)
    fig = REPO_ROOT / "docs" / "figures" / f"model_generalisation_time_class{suffix}.png"
    heatmap(res, fig, "Generalisation across time classes" + (" (z-score features)" if args.zscores else ""))
    log.info("results -> %s, %s", out, fig)


if __name__ == "__main__":
    main()
