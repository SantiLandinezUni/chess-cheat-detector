"""Workstream D, step 6c: report figures for the model chapter (PR curves, feature importance).

Run from the repo root with the venv active, after src.model.train and src.model.isoforest:
    PYTHONPATH=. python -m src.model.figures --config config/local.yaml [--tag 2026-10]

Design (write it in the report):
  - PR curves at player level (each player's highest score), random players, out-of-fold scores pooled
    over the 5 folds. The legend gives the mean PR-AUC over folds, the number used in the tables.
  - Permutation importance of the main model: model trained on folds 1-4, measured on the random rows
    of fold 0 as the drop in PR-AUC when a column is shuffled (5 repeats). Correlated features share
    their importance (shuffling one leaves its twin), so it is also measured per feature GROUP
    (timing, eval, context, time class), shuffling all columns of the group together.
Outputs:
  docs/figures/model_pr_curves.png
  docs/figures/model_feature_importance.png
  docs/validation_results/model_feature_importance_<tag>.csv   (feature or group, drop in PR-AUC, sd)
"""

import logging

import numpy as np
import pandas as pd
from sklearn.metrics import average_precision_score, precision_recall_curve

from src.common.config import REPO_ROOT, build_arg_parser, load_config
from src.common.logging_setup import log_duration, setup_logging
from src.model.dataset import CONTEXT, EVAL, FAMILIES, SEED, TIME_CLASSES, TIMING, build_table
from src.model.figstyle import AQUA, BLUE, GREY, ORANGE, YELLOW, apply_style, plt
from src.model.train import (MAIN_FEATURES, TRAIN_SETS, cross_validate, design_matrix, fold_metrics, make_model,
                             player_level)

STEP = "model_figures"
TRAIN = "random+high_anomaly"
N_REPEATS = 5
TOP_N = 15

log = logging.getLogger(STEP)


def feature_group(col: str) -> str:
    """Group of a design-matrix column."""
    if col.startswith("tc_"):
        return "time class"
    if col in EVAL:
        return "eval"
    if col in CONTEXT:
        return "context"
    if col in TIMING:
        return "timing"
    raise ValueError(col)


def permutation_drop(model, x: pd.DataFrame, y: np.ndarray, cols: list[str], rng: np.random.Generator) -> list[float]:
    """Drop in PR-AUC when the columns `cols` are shuffled together (same row permutation), per repeat."""
    base = average_precision_score(y, model.predict_proba(x)[:, 1])
    drops = []
    for _ in range(N_REPEATS):
        xp = x.copy()
        idx = rng.permutation(len(xp))
        xp[cols] = x[cols].values[idx]
        drops.append(base - average_precision_score(y, model.predict_proba(xp)[:, 1]))
    return drops


def pr_curves(curves: dict[str, tuple[pd.DataFrame, float, str, str]], base: float, path) -> None:
    """PR curve per method (pooled out-of-fold player scores); legend = mean PR-AUC over folds."""
    apply_style()
    fig, ax = plt.subplots(figsize=(6.6, 5.2))
    for name, (players, ap, colour, style) in curves.items():
        precision, recall, _ = precision_recall_curve(players["y"], players["score"])
        ax.plot(recall, precision, color=colour, linestyle=style, linewidth=2, label=f"{name} (PR-AUC {ap:.2f})")
    ax.axhline(base, color=GREY, linestyle=":", linewidth=1.2, label=f"chance (base rate {base:.3f})")
    ax.set_xlim(0, 1), ax.set_ylim(0, 1.02)
    ax.set_xlabel("Recall (share of flagged accounts found)")
    ax.set_ylabel("Precision (share of alerts that are flagged)")
    ax.set_title("Precision-recall at player level")
    ax.legend(loc="upper right", fontsize=9)
    fig.text(0.01, -0.02, "Random players, out-of-fold scores pooled over 5 player-level folds; "
             "PR-AUC = mean over folds.", fontsize=8, color=GREY)
    fig.savefig(path)
    plt.close(fig)


def importance_plot(groups: pd.DataFrame, feats: pd.DataFrame, path) -> None:
    """Left: importance per feature group. Right: the TOP_N single features."""
    apply_style()
    colour = {"timing": BLUE, "eval": ORANGE, "context": AQUA, "time class": YELLOW}
    fig, (a1, a2) = plt.subplots(1, 2, figsize=(11, 5.4), gridspec_kw={"width_ratios": [1, 1.6]})
    g = groups.sort_values("drop_mean")
    a1.barh(g["name"], g["drop_mean"], xerr=g["drop_sd"], color=[colour[n] for n in g["name"]], height=0.6,
            error_kw={"ecolor": GREY, "capsize": 3})
    a1.set_title("Per feature group")
    a1.set_xlabel("Drop in PR-AUC when shuffled")
    top = feats.sort_values("drop_mean", ascending=False).head(TOP_N).iloc[::-1]
    a2.barh(top["name"], top["drop_mean"], xerr=top["drop_sd"], color=[colour[x] for x in top["group"]],
            height=0.6, error_kw={"ecolor": GREY, "capsize": 3})
    a2.set_title(f"Top {TOP_N} single features")
    a2.set_xlabel("Drop in PR-AUC when shuffled")
    a2.tick_params(axis="y", labelsize=8)
    handles = [plt.Rectangle((0, 0), 1, 1, color=c) for c in colour.values()]
    a2.legend(handles, list(colour), loc="lower right", fontsize=9)
    for a in (a1, a2):
        a.grid(axis="y", visible=False)
    fig.suptitle("What drives the player risk model (permutation importance)", fontweight="bold")
    fig.text(0.01, -0.02, "Model trained on folds 1-4, measured on random rows of fold 0, mean ± sd over "
             f"{N_REPEATS} shuffles. Correlated features share importance, so single values understate them.",
             fontsize=8, color=GREY)
    fig.tight_layout()
    fig.savefig(path)
    plt.close(fig)


def main() -> None:
    parser = build_arg_parser("Workstream D: report figures")
    parser.add_argument("--tag", default="2026-10")
    args = parser.parse_args()
    cfg = load_config(args.config, args.months)
    setup_logging(STEP, cfg["paths"]["log_dir"])
    table = build_table(cfg)
    keys = table[["player_id", "time_class", "fold", "sample_source", "y"]]
    mdir = REPO_ROOT / "data" / "model"

    # --- PR curves
    with log_duration(log, "context-only model (for the PR curves)"):
        context_oof = cross_validate(table, "gboost", TRAIN_SETS[TRAIN], CONTEXT)
    sources = {
        "Gradient boosting (main)": (pd.read_parquet(mdir / "oof_gboost_random_high_anomaly.parquet"), BLUE, "-"),
        "Logistic regression": (pd.read_parquet(mdir / "oof_logreg_random_high_anomaly.parquet"), ORANGE, "-"),
        "B anomaly score (no labels)": (keys.assign(score=table["anomaly_score"].fillna(0).values), AQUA, "-"),
        "Isolation Forest on z-scores (no labels)": (
            pd.read_parquet(mdir / "oof_isoforest.parquet").drop(columns="score").rename(columns={"score_z": "score"}),
            YELLOW, "-"),
        "Context only (rating, band)": (context_oof, GREY, "--"),
    }
    curves = {}
    for name, (oof, colour, style) in sources.items():
        players = player_level(oof[oof["sample_source"] == "random"])
        ap = fold_metrics(players, ["random"])["pr_auc"].mean()
        curves[name] = (players, ap, colour, style)
        log.info("%s: player-level PR-AUC %.4f", name, ap)
    base = float(next(iter(curves.values()))[0]["y"].mean())
    pr_curves(curves, base, REPO_ROOT / "docs" / "figures" / "model_pr_curves.png")

    # --- permutation importance
    features = FAMILIES[MAIN_FEATURES]
    x = design_matrix(table, features)
    train = (table["fold"] != 0) & table["sample_source"].isin(TRAIN_SETS[TRAIN])
    test = (table["fold"] == 0) & (table["sample_source"] == "random")
    with log_duration(log, "permutation importance"):
        model = make_model("gboost").fit(x[train], table.loc[train, "y"])
        xt, yt = x[test].reset_index(drop=True), table.loc[test, "y"].values
        rng = np.random.default_rng(SEED)
        rows = []
        for col in x.columns:
            d = permutation_drop(model, xt, yt, [col], rng)
            rows.append({"kind": "feature", "name": col, "group": feature_group(col),
                         "drop_mean": float(np.mean(d)), "drop_sd": float(np.std(d, ddof=1))})
        for grp in ("timing", "eval", "context", "time class"):
            cols = [c for c in x.columns if feature_group(c) == grp]
            d = permutation_drop(model, xt, yt, cols, rng)
            rows.append({"kind": "group", "name": grp, "group": grp, "n_columns": len(cols),
                         "drop_mean": float(np.mean(d)), "drop_sd": float(np.std(d, ddof=1))})
    imp = pd.DataFrame(rows)
    imp[["drop_mean", "drop_sd"]] = imp[["drop_mean", "drop_sd"]].round(4)
    imp.to_csv(REPO_ROOT / "docs" / "validation_results" / f"model_feature_importance_{args.tag}.csv", index=False)
    log.info("groups:\n%s", imp[imp["kind"] == "group"].to_string(index=False))
    importance_plot(imp[imp["kind"] == "group"], imp[imp["kind"] == "feature"],
                    REPO_ROOT / "docs" / "figures" / "model_feature_importance.png")
    log.info("figures -> docs/figures/model_pr_curves.png, docs/figures/model_feature_importance.png")


if __name__ == "__main__":
    main()
