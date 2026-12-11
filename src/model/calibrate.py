"""Workstream D, steps 4c + 4d: calibrated probabilities, reliability plot and risk tiers (feedback 4.3).

Run from the repo root with the venv active, after src.model.train (it reads that step's out-of-fold scores):
    PYTHONPATH=. python -m src.model.calibrate --config config/local.yaml [--tag 2026-10] [--oof <file>]

Design (write it in the report):
  - Why: with balanced class weights (and high-anomaly players in training) the model's scores rank
    well but are not probabilities: they are far above the real share of flagged accounts.
  - Calibrated on RANDOM players only, so a calibrated 0.10 means "about 10% of players with this
    score are flagged" in the real population.
  - Cross-fitted: the calibrator for test fold k is fitted on the out-of-fold scores of the random
    players in the other folds, then applied to fold k. No player's own label calibrates their score.
  - Methods: none (raw score), Platt (logistic regression on the logit of the score) and isotonic
    regression. Measured with Brier score, log loss and expected calibration error (ECE, 10 bins with
    equal numbers of players); PR-AUC is reported to show that ranking quality is kept.
  - Level: player (each player's highest score over their time classes), the grain of lake/scores/player.
  - Risk tiers: fixed thresholds on the calibrated probability, chosen before looking at the results:
    low < 2% (around the base rate) ≤ elevated < 10% ≤ high < 50% ≤ very high. Tiers say "risk", never
    that a player cheats: labels are proxies.
Outputs:
  docs/validation_results/model_calibration_<tag>.csv   one row per method: mean and sd over folds
  docs/validation_results/model_risk_tiers_<tag>.csv    one row per tier (pooled over folds)
  docs/figures/model_reliability.png                    reliability plot (predicted vs observed)
  data/model/oof_player_calibrated.parquet              player_id, fold, y, score, probability, tier
"""

import logging

import numpy as np
import pandas as pd
from sklearn.isotonic import IsotonicRegression
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import average_precision_score, brier_score_loss, log_loss

from src.common.config import REPO_ROOT, build_arg_parser, load_config
from src.common.logging_setup import setup_logging
from src.model.dataset import N_FOLDS
from src.model.figstyle import BLUE, GREY, ORANGE, AQUA, apply_style, plt
from src.model.predict import EPS, TIERS, assign_tier, logit
from src.model.train import player_level

STEP = "model_calibrate"
METHODS = ("none", "platt", "isotonic")
N_BINS = 10
PLOT_QUANTILES = (0, 0.30, 0.50, 0.70, 0.85, 0.93, 0.97, 0.99, 0.995, 0.998, 1.0)
# EPS, TIERS (risk tiers), assign_tier and logit live in src/model/predict.py (shared with the export)

log = logging.getLogger(STEP)


def fit_platt(score: np.ndarray, y: np.ndarray) -> LogisticRegression:
    """Platt scaling: logistic regression on the logit of the score (practically unpenalised)."""
    return LogisticRegression(C=1e6, max_iter=1000).fit(logit(score), y)


def fit_calibrator(method: str, score: np.ndarray, y: np.ndarray):
    """A function mapping raw scores to calibrated probabilities, fitted on (score, y)."""
    if method == "none":
        return lambda s: np.asarray(s, dtype=float)
    if method == "platt":
        lr = fit_platt(score, y)
        return lambda s: lr.predict_proba(logit(np.asarray(s, dtype=float)))[:, 1]
    if method == "isotonic":
        iso = IsotonicRegression(y_min=0.0, y_max=1.0, out_of_bounds="clip").fit(score, y)
        return lambda s: iso.predict(np.asarray(s, dtype=float))
    raise ValueError(method)


def cross_fit(players: pd.DataFrame, method: str) -> pd.Series:
    """Calibrated probability per player: fold k uses a calibrator fitted on the other folds."""
    out = pd.Series(np.nan, index=players.index)
    for k in range(N_FOLDS):
        fit = players["fold"] != k
        f = fit_calibrator(method, players.loc[fit, "score"].values, players.loc[fit, "y"].values)
        out[~fit] = f(players.loc[~fit, "score"].values)
    return out


def expected_calibration_error(y: np.ndarray, p: np.ndarray, n_bins: int = N_BINS) -> float:
    """Weighted mean |observed rate - mean predicted| over bins holding equal numbers of players."""
    order = np.argsort(p, kind="stable")
    err = 0.0
    for idx in np.array_split(order, n_bins):
        if len(idx):
            err += len(idx) / len(p) * abs(y[idx].mean() - p[idx].mean())
    return float(err)


def calibration_metrics(y: np.ndarray, p: np.ndarray) -> dict[str, float]:
    """Calibration metrics of probabilities p (plus PR-AUC, to check that ranking is kept)."""
    pc = np.clip(p, EPS, 1 - EPS)
    return {"brier": float(brier_score_loss(y, pc)), "log_loss": float(log_loss(y, pc, labels=[0, 1])),
            "ece": expected_calibration_error(y, pc), "mean_predicted": float(pc.mean()),
            "observed_rate": float(y.mean()), "pr_auc": float(average_precision_score(y, p))}


def tier_table(players: pd.DataFrame) -> pd.DataFrame:
    """Players, flagged accounts and observed flag rate per tier (pooled over the out-of-fold scores)."""
    n_pos = int(players["y"].sum())
    rows = []
    for name, lower in TIERS:
        part = players[players["tier"] == name]
        rows.append({"tier": name, "probability_from": lower, "players": len(part),
                     "share_of_players": round(len(part) / len(players), 4),
                     "flagged_players": int(part["y"].sum()),
                     "observed_flag_rate": round(float(part["y"].mean()), 4) if len(part) else None,
                     "mean_probability": round(float(part["probability"].mean()), 4) if len(part) else None,
                     "share_of_all_flagged": round(int(part["y"].sum()) / n_pos, 4)})
    return pd.DataFrame(rows)


def reliability_plot(players: pd.DataFrame, probs: dict[str, pd.Series], path) -> None:
    """Mean predicted vs observed flag rate per bin, log scales (most players are near 0).

    Bins are quantiles of each method's probabilities (PLOT_QUANTILES), finer at the top, where the
    high-risk tiers are; equal-count bins would put the whole top 10% in one point.
    """
    apply_style()
    fig, ax = plt.subplots(figsize=(6.2, 5.2))
    lims = [5e-4, 1.0]
    ax.plot(lims, lims, color=GREY, linewidth=1, linestyle="--", label="perfect calibration")
    colour = {"none": ORANGE, "platt": BLUE, "isotonic": AQUA}
    label = {"none": "raw score (class-weighted)", "platt": "Platt", "isotonic": "isotonic"}
    y = players["y"].values
    for method, p in probs.items():
        order = np.argsort(p.values, kind="stable")
        cuts = (np.array(PLOT_QUANTILES[1:-1]) * len(order)).astype(int)
        pts = [(p.values[i].mean(), y[i].mean()) for i in np.split(order, cuts)]
        xs, ys = zip(*pts)
        ax.plot(xs, np.maximum(ys, lims[0]), marker="o", markersize=5, linewidth=2, color=colour[method],
                label=label[method])
    ax.set_xscale("log"), ax.set_yscale("log"), ax.set_xlim(lims), ax.set_ylim(lims)
    ax.set_xlabel("Mean predicted probability (bin)")
    ax.set_ylabel("Observed share of flagged accounts (bin)")
    ax.set_title("Reliability of the player risk score")
    ax.legend(loc="upper left")
    fig.text(0.01, -0.03, "Random players, out-of-fold scores. Bins = quantiles 0-30-50-70-85-93-97-99-99.5-99.8-100%.\n"
             "Log scales; a bin with no flagged accounts is drawn on the bottom edge.", fontsize=8, color=GREY)
    fig.savefig(path)
    plt.close(fig)


def main() -> None:
    parser = build_arg_parser("Workstream D: calibration and risk tiers")
    parser.add_argument("--tag", default="2026-10")
    parser.add_argument("--oof", default="data/model/oof_gboost_random_high_anomaly.parquet",
                        help="out-of-fold scores of the final model (relative to the repo root)")
    parser.add_argument("--method", default=None, help="calibration method for the tiers (default: lowest log loss)")
    args = parser.parse_args()
    cfg = load_config(args.config, args.months)
    setup_logging(STEP, cfg["paths"]["log_dir"])

    oof = pd.read_parquet(REPO_ROOT / args.oof)
    players = player_level(oof[oof["sample_source"] == "random"]).reset_index(drop=True)
    log.info("random players: %d, flagged: %d (%.2f%%)", len(players), players["y"].sum(), 100 * players["y"].mean())

    probs = {m: cross_fit(players, m) for m in METHODS}
    rows = []
    for m, p in probs.items():
        per_fold = pd.DataFrame([calibration_metrics(players.loc[players["fold"] == k, "y"].values,
                                                     p[players["fold"] == k].values) for k in range(N_FOLDS)])
        row = {"method": m, "level": "player", "eval_set": "random", "n_players": len(players)}
        for c in per_fold.columns:
            row[f"{c}_mean"] = round(float(per_fold[c].mean()), 5)
            row[f"{c}_sd"] = round(float(per_fold[c].std(ddof=1)), 5)
        rows.append(row)
        log.info("%s: Brier %.5f, log loss %.4f, ECE %.4f, mean predicted %.4f vs observed %.4f, PR-AUC %.4f",
                 m, row["brier_mean"], row["log_loss_mean"], row["ece_mean"], row["mean_predicted_mean"],
                 row["observed_rate_mean"], row["pr_auc_mean"])
    cal = pd.DataFrame(rows)
    out_dir = REPO_ROOT / "docs" / "validation_results"
    cal.to_csv(out_dir / f"model_calibration_{args.tag}.csv", index=False)

    method = args.method or cal[cal["method"] != "none"].sort_values("log_loss_mean")["method"].iloc[0]
    players["probability"] = probs[method].values
    players["tier"] = assign_tier(players["probability"].values)
    tiers = tier_table(players).assign(method=method)
    tiers.to_csv(out_dir / f"model_risk_tiers_{args.tag}.csv", index=False)
    log.info("risk tiers (calibration: %s)\n%s", method, tiers.to_string(index=False))

    reliability_plot(players, probs, REPO_ROOT / "docs" / "figures" / "model_reliability.png")
    players.to_parquet(REPO_ROOT / "data" / "model" / "oof_player_calibrated.parquet", index=False)
    log.info("outputs -> %s, docs/figures/model_reliability.png", out_dir)


if __name__ == "__main__":
    main()
