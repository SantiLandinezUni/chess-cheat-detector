"""Workstream D: held-out baseline (single player-level split), kept as a confirmation of the main
cross-validated results of src/model/train.py (data dictionary §11).

Run inside a Slurm job (it reads the lake; never on the login node), from the repo root:
    srun -p interactive --cpus-per-task=8 --mem=32G --time=00:30:00 \\
        python -m src.model.baseline_heldout --config config/cluster.yaml

Inputs (hashed ids only): lake/labels (workstream C: one row per labelled player, with sample_source),
lake/features/player (L9) and lake/anomaly/player (L11), both one row per (player_id, time_class).
Both feature tables are filtered to the labelled players while reading, so the rest fits in pandas.

Design (write it in the report, chapter 12):
  - Unit: one row per (player, time_class) with >= 5 games (the rows that have anomaly z-scores);
    bullet, blitz and rapid only (the other classes have too few positives). Label = the player's
    account-level label; "unknown" is dropped. Labels are weak supervision, not ground truth.
  - Split by player, never by row: 30% of the random-sample players (stratified by label) are the test
    set; of the other random players, 20% are a validation set (model choice and calibration); training
    uses the remaining random players plus ALL high-anomaly players. The high-anomaly players were
    selected on the anomaly score (a feature), which leaves P(label | features) unbiased but inflates the
    training prevalence; the test and validation sets are random players only, so their prevalence is
    the population's. A second, "mixed" split (30% of all players held out) is reported separately and
    is optimistic, because its test set contains high-anomaly players.
  - Leakage: first_game_at / last_game_at, activity counts (n_games, total_moves, n_sessions) and eval
    availability (n_games_with_evals) are NOT model features. Accounts closed for a terms-of-service
    violation stop playing, and Lichess analyses (adds evals to) games of reported players, so these
    columns partly encode the label's outcome. Their effect is measured as diagnostics.
  - Metrics: PR-AUC (average precision) with the test prevalence as the no-skill line, precision at the
    top 1% and top 100, recall at precision 0.10 and 0.25, bootstrap 95% CI for PR-AUC. No accuracy.

Outputs (aggregates only; no player-level score leaves the cluster):
  docs/validation_results/model_results_heldout.csv, model_feature_families_heldout.csv,
  model_generalisation_heldout.csv, model_tiers_heldout.csv;
  docs/figures/11_model_pr_curves_heldout.png, 12_model_reliability_heldout.png.
"""

import logging
import math
import os
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow.compute as pc
import pyarrow.dataset as ds
from sklearn.ensemble import HistGradientBoostingClassifier, IsolationForest
from sklearn.impute import SimpleImputer
from sklearn.isotonic import IsotonicRegression
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import average_precision_score, brier_score_loss, precision_recall_curve
from sklearn.model_selection import train_test_split
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler

from src.common.config import build_arg_parser, load_config
from src.common.logging_setup import log_duration, setup_logging

STEP = "model_train"
MODEL_VERSION = "d-baseline-v1"  # same version: only file names changed
SEED = 42
TIME_CLASSES = ["bullet", "blitz", "rapid"]
MIN_TEST_POSITIVES = 30  # a time class with fewer random test positives is skipped
N_BOOT = 1000
TIERS = [(0.0, 0.01, "low"), (0.01, 0.03, "elevated"), (0.03, 0.10, "high"), (0.10, 1.01, "very high")]

GAME_TIMING = ["n_moves", "move_time_mean_s", "move_time_sd_s", "move_time_cv", "move_time_p10_s",
               "move_time_median_s", "move_time_p90_s", "share_moves_under_2s", "share_low_clock",
               "move_time_mean_low_clock_s", "move_time_cv_low_clock"]
TIMING_RAW = ([f"avg_{f}" for f in GAME_TIMING] + [f"sd_{f}" for f in GAME_TIMING]
              + ["avg_games_per_session", "avg_session_move_time_cv", "mean_elo", "band_id"])
TIMING_Z = ["z_avg_move_time_cv", "z_avg_move_time_cv_low_clock", "z_avg_share_moves_under_2s",
            "z_avg_session_move_time_cv", "z_avg_move_time_mean_s", "z_avg_move_time_median_s",
            "z_avg_share_low_clock", "z_avg_n_moves"]
ENGINE = ["avg_acpl", "sd_acpl", "z_avg_acpl"]
ANOMALY = ["anomaly_score", "anomaly_pct"]
FEATURE_SETS = {
    # main models: timing + anomaly; no ACPL, whose missingness would encode eval availability
    "timing+anomaly": TIMING_RAW + TIMING_Z + ANOMALY,
    "relative_only": TIMING_Z + ANOMALY + ["band_id"],  # band-relative z-scores only (generalisation)
    "timing": TIMING_RAW + TIMING_Z,                    # feature families (eval subset)
    "engine": ENGINE + ["mean_elo", "band_id"],
    "timing+engine": TIMING_RAW + TIMING_Z + ENGINE,
    "diag_activity": ["n_games", "total_moves", "n_sessions", "n_multi_game_sessions", "active_days"],
    "diag_eval_availability": ["n_games_with_evals", "share_games_with_evals"],
}

log = logging.getLogger(STEP)


# ---------------------------------------------------------------- data
def load_table(lake: str) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Labelled players (no unknown) and their (player, time_class) rows with features and anomaly z-scores."""
    labels = (ds.dataset(f"{lake}/labels", format="parquet")
              .to_table(columns=["player_id", "label", "sample_source"]).to_pandas())
    n_unknown = int((labels.label == "unknown").sum())
    labels = labels[labels.label != "unknown"].copy()
    labels["y"] = (labels.label == "positive").astype(int)
    ids = labels.player_id.tolist()
    log.info("labels: %d players after dropping %d unknown; %s", len(labels), n_unknown,
             labels.groupby(["sample_source", "label"]).size().to_dict())

    in_scope = pc.field("player_id").isin(ids) & pc.field("time_class").isin(TIME_CLASSES)
    feat = (ds.dataset(f"{lake}/features/player", format="parquet").to_table(filter=in_scope).to_pandas())
    z_cols = ["player_id", "time_class"] + TIMING_Z + ["z_avg_acpl"] + ANOMALY
    anom = ds.dataset(f"{lake}/anomaly/player", format="parquet").to_table(columns=z_cols, filter=in_scope).to_pandas()
    rows = feat.merge(anom, on=["player_id", "time_class"], how="inner")  # >= 5 games (rows with z-scores)
    rows = rows.merge(labels[["player_id", "y", "sample_source"]], on="player_id", how="inner")
    rows["active_days"] = (rows.last_game_at - rows.first_game_at).dt.total_seconds() / 86400
    rows["share_games_with_evals"] = rows.n_games_with_evals / rows.n_games
    rows = rows.drop(columns=["first_game_at", "last_game_at"])
    log.info("rows (player x time_class, >= 5 games): features %d, anomaly %d, joined %d", len(feat), len(anom), len(rows))
    return labels, rows


def split_players(labels: pd.DataFrame) -> dict[str, set]:
    """Player-level splits. main: random test 30% / random val 20% of the rest / train = rest + high_anomaly.
    mixed: 30% of all labelled players (stratified by source and label) held out."""
    rnd = labels[labels.sample_source == "random"]
    hi = labels[labels.sample_source == "high_anomaly"]
    rest, test = train_test_split(rnd, test_size=0.30, stratify=rnd.y, random_state=SEED)
    train_r, val = train_test_split(rest, test_size=0.20, stratify=rest.y, random_state=SEED)
    strata = labels.sample_source + "_" + labels.label
    m_train, m_test = train_test_split(labels, test_size=0.30, stratify=strata, random_state=SEED)
    s = {"train": set(train_r.player_id) | set(hi.player_id), "val": set(val.player_id),
         "test": set(test.player_id), "train_random": set(train_r.player_id),
         "mixed_train": set(m_train.player_id), "mixed_test": set(m_test.player_id)}
    log.info("players: %s", {k: len(v) for k, v in s.items()})
    assert not (s["train"] & s["test"]) and not (s["train"] & s["val"]) and not (s["val"] & s["test"])
    assert not (s["mixed_train"] & s["mixed_test"])
    return s


# ---------------------------------------------------------------- models
def make_model(kind: str):
    """Unfitted model of one kind."""
    if kind == "logreg":
        return make_pipeline(SimpleImputer(strategy="median"), StandardScaler(),
                             LogisticRegression(class_weight="balanced", max_iter=5000))
    if kind == "hgb":
        return HistGradientBoostingClassifier(class_weight="balanced", learning_rate=0.05, max_iter=300,
                                              min_samples_leaf=40, l2_regularization=1.0, random_state=SEED)
    if kind == "hgb_unweighted":
        return HistGradientBoostingClassifier(learning_rate=0.05, max_iter=300, min_samples_leaf=40,
                                              l2_regularization=1.0, random_state=SEED)
    raise ValueError(kind)


def fit_predict(kind: str, train: pd.DataFrame, cols: list[str], *others: pd.DataFrame):
    """Fit one model on train[cols] and return it with its scores for each frame in others."""
    model = make_model(kind).fit(train[cols], train.y)
    return model, [model.predict_proba(o[cols])[:, 1] for o in others]


def fit_iforest(train_random: pd.DataFrame, cols: list[str]):
    """Isolation Forest on the features alone, fitted on random training players (population-like)."""
    model = make_pipeline(SimpleImputer(strategy="median"),
                          IsolationForest(n_estimators=300, random_state=SEED, n_jobs=-1))
    return model.fit(train_random[cols])


def iforest_score(model, df: pd.DataFrame, cols: list[str]) -> np.ndarray:
    """Higher = more anomalous."""
    return -model.decision_function(df[cols])


def undersample(train: pd.DataFrame, ratio: int, seed: int = SEED) -> pd.DataFrame:
    """Keep every positive and `ratio` random negatives per positive."""
    pos, neg = train[train.y == 1], train[train.y == 0]
    neg = neg.sample(n=min(len(neg), ratio * len(pos)), random_state=seed)
    return pd.concat([pos, neg])


# ---------------------------------------------------------------- metrics
def recall_at_precision(y: np.ndarray, s: np.ndarray, p_min: float) -> float:
    prec, rec, _ = precision_recall_curve(y, s)
    ok = prec >= p_min
    return float(rec[ok].max()) if ok.any() else 0.0


def precision_at_k(y: np.ndarray, s: np.ndarray, k: int) -> float:
    k = max(1, min(k, len(y)))
    top = np.argsort(-s, kind="stable")[:k]
    return float(y[top].mean())


def bootstrap_ap(y: np.ndarray, s: np.ndarray, rng: np.random.Generator) -> tuple[float, float]:
    vals = []
    n = len(y)
    for _ in range(N_BOOT):
        i = rng.integers(0, n, n)
        if y[i].sum() == 0:
            continue
        vals.append(average_precision_score(y[i], s[i]))
    return float(np.percentile(vals, 2.5)), float(np.percentile(vals, 97.5))


def evaluate(y, s, rng, ci: bool = True) -> dict:
    """All ranking metrics of one score on one test set."""
    y, s = np.asarray(y), np.asarray(s, dtype=float)
    if np.isnan(s).any():  # e.g. a null anomaly_score: rank it below every scored row
        s = np.where(np.isnan(s), np.nanmin(s) - 1.0, s)
    out = {"pr_auc": average_precision_score(y, s), "prevalence": y.mean(),
           "precision_at_top_1pct": precision_at_k(y, s, math.ceil(0.01 * len(y))),
           "precision_at_top_100": precision_at_k(y, s, 100),
           "recall_at_precision_0.10": recall_at_precision(y, s, 0.10),
           "recall_at_precision_0.25": recall_at_precision(y, s, 0.25)}
    out["_ci"] = bootstrap_ap(y, s, rng) if ci else (np.nan, np.nan)
    out["_n"], out["_pos"] = len(y), int(y.sum())
    return out


def result_rows(setting: str, time_class: str, feature_set: str, model: str, m: dict, train_class: str = "") -> list[dict]:
    """Long format: one row per metric."""
    base = {"model_version": MODEL_VERSION, "setting": setting, "train_time_class": train_class or time_class,
            "time_class": time_class, "feature_set": feature_set, "model": model,
            "n_test": m["_n"], "n_test_positive": m["_pos"]}
    rows = []
    for k, v in m.items():
        if k.startswith("_"):
            continue
        lo, hi = m["_ci"] if k == "pr_auc" else (np.nan, np.nan)
        rows.append({**base, "metric": k, "value": round(float(v), 6),
                     "ci_low": round(lo, 6) if not np.isnan(lo) else "", "ci_high": round(hi, 6) if not np.isnan(hi) else ""})
    return rows


# ---------------------------------------------------------------- main
def main() -> None:
    parser = build_arg_parser("Workstream D: baseline model and evaluation")
    parser.add_argument("--lake-dir", help="lake folder; default: paths.lake_dir of the config")
    parser.add_argument("--out-dir", default="docs/validation_results")
    parser.add_argument("--fig-dir", default="docs/figures")
    args = parser.parse_args()
    cfg = load_config(args.config, args.months)
    setup_logging(STEP, cfg["paths"]["log_dir"])
    lake = args.lake_dir or cfg["paths"]["lake_dir"]
    out_dir, fig_dir = Path(args.out_dir), Path(args.fig_dir)
    rng = np.random.default_rng(SEED)
    log.info("lake=%s model_version=%s threads=%s", lake, MODEL_VERSION, os.environ.get("OMP_NUM_THREADS"))

    with log_duration(log, "load"):
        labels, rows = load_table(lake)
    splits = split_players(labels)
    part = {k: rows[rows.player_id.isin(v)] for k, v in splits.items()}

    results, families, general, tiers = [], [], [], []
    curves, reliability, val_ap, held = {}, {}, {}, {}
    main_cols = FEATURE_SETS["timing+anomaly"]
    if_cols = TIMING_RAW + TIMING_Z

    for tc in TIME_CLASSES:
        tr, va, te = (part[k][part[k].time_class == tc] for k in ("train", "val", "test"))
        tr_r = part["train_random"][part["train_random"].time_class == tc]
        log.info("%s: train %d rows (%d pos), val %d (%d pos), test %d (%d pos)", tc, len(tr), tr.y.sum(),
                 len(va), va.y.sum(), len(te), te.y.sum())
        if te.y.sum() < MIN_TEST_POSITIVES:
            log.warning("%s skipped: %d test positives < %d", tc, te.y.sum(), MIN_TEST_POSITIVES)
            continue
        with log_duration(log, f"models {tc}"):
            scores, vscores = {}, {}
            scores["rank_anomaly_score"], vscores["rank_anomaly_score"] = te.anomaly_score.values, va.anomaly_score.values
            for kind in ("logreg", "hgb", "hgb_unweighted"):
                _, (vs, ts) = fit_predict(kind, tr, main_cols, va, te)
                scores[kind], vscores[kind] = ts, vs
            # undersampling instead of class weights (feedback 4.3)
            for ratio in (1, 5):
                _, (vs, ts) = fit_predict("hgb_unweighted", undersample(tr, ratio), main_cols, va, te)
                scores[f"hgb_undersampled_1to{ratio}"], vscores[f"hgb_undersampled_1to{ratio}"] = ts, vs
            # Isolation Forest alone, and as a feature of the gradient boosting (feedback 4.2)
            iso = fit_iforest(tr_r, if_cols)
            scores["isolation_forest"], vscores["isolation_forest"] = iforest_score(iso, te, if_cols), iforest_score(iso, va, if_cols)
            tr2, va2, te2 = (d.assign(iforest_score=iforest_score(iso, d, if_cols)) for d in (tr, va, te))
            _, (vs, ts) = fit_predict("hgb", tr2, main_cols + ["iforest_score"], va2, te2)
            scores["hgb+iforest"], vscores["hgb+iforest"] = ts, vs
            for name, s in scores.items():
                fs = "timing+anomaly" + ("+iforest" if name == "hgb+iforest" else "")
                fs = {"rank_anomaly_score": "anomaly_score", "isolation_forest": "timing"}.get(name, fs)
                results += result_rows("random_test", tc, fs, name, evaluate(te.y, s, rng))
                val_ap.setdefault(name, {})[tc] = average_precision_score(va.y, np.nan_to_num(vscores[name], nan=-1e9))
            curves[tc] = {k: (te.y.values, scores[k]) for k in ("rank_anomaly_score", "logreg", "hgb", "hgb+iforest")}
            held[tc] = (tr, va, te, scores, vscores, iso)

            # leakage diagnostics: what activity counts and eval availability alone would "predict"
            for fs in ("diag_activity", "diag_eval_availability"):
                _, (ts,) = fit_predict("hgb", tr, FEATURE_SETS[fs], te)
                results += result_rows("random_test", tc, fs, "hgb", evaluate(te.y, ts, rng))

            # mixed split: test set includes high-anomaly players -> optimistic
            mtr, mte = (part[k][part[k].time_class == tc] for k in ("mixed_train", "mixed_test"))
            results += result_rows("mixed_test_optimistic", tc, "anomaly_score", "rank_anomaly_score",
                                   evaluate(mte.y, mte.anomaly_score.values, rng))
            for kind in ("logreg", "hgb"):
                _, (ts,) = fit_predict(kind, mtr, main_cols, mte)
                results += result_rows("mixed_test_optimistic", tc, "timing+anomaly", kind, evaluate(mte.y, ts, rng))

            # feature families on the players with eval features (ACPL present) in train and test
            e_tr, e_te = tr[tr.avg_acpl.notna()], te[te.avg_acpl.notna()]
            for fam in ("timing", "engine", "timing+engine"):
                for kind in ("logreg", "hgb"):
                    _, (ts,) = fit_predict(kind, e_tr, FEATURE_SETS[fam], e_te)
                    m = evaluate(e_te.y, ts, rng)
                    families.append({"model_version": MODEL_VERSION, "time_class": tc, "feature_family": fam, "model": kind,
                                     "n_train": len(e_tr), "n_train_positive": int(e_tr.y.sum()), "n_test": m["_n"],
                                     "n_test_positive": m["_pos"], "prevalence": round(m["prevalence"], 6),
                                     "pr_auc": round(m["pr_auc"], 6), "pr_auc_ci_low": round(m["_ci"][0], 6),
                                     "pr_auc_ci_high": round(m["_ci"][1], 6),
                                     "precision_at_top_100": round(m["precision_at_top_100"], 6)})

    # generalisation across time classes: train on blitz, test on bullet and rapid (random test players)
    with log_duration(log, "generalisation"):
        for fs in ("timing+anomaly", "relative_only"):
            for kind in ("logreg", "hgb"):
                blitz_model = make_model(kind).fit(held["blitz"][0][FEATURE_SETS[fs]], held["blitz"][0].y)
                for tc in ("bullet", "blitz", "rapid"):
                    tr, _, te, *_ = held[tc]
                    in_class = make_model(kind).fit(tr[FEATURE_SETS[fs]], tr.y)
                    for train_tc, model in (("blitz", blitz_model), (tc, in_class)):
                        if tc == "blitz" and train_tc == "blitz" and model is in_class:
                            continue
                        m = evaluate(te.y, model.predict_proba(te[FEATURE_SETS[fs]])[:, 1], rng)
                        general.append({"model_version": MODEL_VERSION, "train_time_class": train_tc, "test_time_class": tc,
                                        "feature_set": fs, "model": kind, "n_test": m["_n"], "n_test_positive": m["_pos"],
                                        "prevalence": round(m["prevalence"], 6), "pr_auc": round(m["pr_auc"], 6),
                                        "pr_auc_ci_low": round(m["_ci"][0], 6), "pr_auc_ci_high": round(m["_ci"][1], 6),
                                        "precision_at_top_100": round(m["precision_at_top_100"], 6)})

    # calibration of the best model (chosen on validation PR-AUC, averaged over the time classes)
    with log_duration(log, "calibration and tiers"):
        candidates = ["logreg", "hgb", "hgb+iforest", "hgb_undersampled_1to1", "hgb_undersampled_1to5"]
        best = max(candidates, key=lambda k: np.mean(list(val_ap[k].values())))
        log.info("validation PR-AUC (mean over classes): %s -> best %s",
                 {k: round(float(np.mean(list(val_ap[k].values()))), 4) for k in candidates}, best)
        for tc, (tr, va, te, scores, vscores, _) in held.items():
            iso_reg = IsotonicRegression(out_of_bounds="clip", y_min=0.0, y_max=1.0).fit(vscores[best], va.y)
            p = iso_reg.predict(scores[best])
            y = te.y.values
            for name, prob in (("uncalibrated", scores[best]), ("isotonic", p)):
                results.append({"model_version": MODEL_VERSION, "setting": "random_test", "train_time_class": tc,
                                "time_class": tc, "feature_set": "timing+anomaly", "model": f"{best} ({name})",
                                "n_test": len(y), "n_test_positive": int(y.sum()), "metric": "brier",
                                "value": round(float(brier_score_loss(y, prob)), 6), "ci_low": "", "ci_high": ""})
            reliability[tc] = (y, p)
            for lo, hi, tier in TIERS:
                sel = (p >= lo) & (p < hi)
                tiers.append({"model_version": MODEL_VERSION, "model": f"{best} + isotonic", "time_class": tc,
                              "tier": tier, "p_min": lo, "p_max": min(hi, 1.0), "n_test": int(sel.sum()),
                              "share_of_test": round(float(sel.mean()), 6), "n_positive": int(y[sel].sum()),
                              "observed_positive_rate": round(float(y[sel].mean()), 6) if sel.any() else "",
                              "mean_predicted": round(float(p[sel].mean()), 6) if sel.any() else ""})

    out_dir.mkdir(parents=True, exist_ok=True)
    for name, data in (("model_results_heldout", results), ("model_feature_families_heldout", families),
                       ("model_generalisation_heldout", general), ("model_tiers_heldout", tiers)):
        pd.DataFrame(data).to_csv(out_dir / f"{name}.csv", index=False)
        log.info("wrote %s (%d rows)", out_dir / f"{name}.csv", len(data))
    plot_pr_curves(curves, fig_dir / "11_model_pr_curves_heldout.png")
    plot_reliability(reliability, best, fig_dir / "12_model_reliability_heldout.png")


# ---------------------------------------------------------------- figures
def plot_pr_curves(curves: dict, out: Path) -> None:
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    colours = {"rank_anomaly_score": "#999999", "logreg": "#257de0", "hgb": "#f47230", "hgb+iforest": "#00b894"}
    labels = {"rank_anomaly_score": "anomaly score (no training)", "logreg": "logistic regression",
              "hgb": "gradient boosting", "hgb+iforest": "gradient boosting + Isolation Forest"}
    fig, axes = plt.subplots(1, len(curves), figsize=(4.6 * len(curves), 4.4), dpi=200, sharey=True)
    for ax, (tc, d) in zip(np.atleast_1d(axes), curves.items()):
        for k, (y, s) in d.items():
            prec, rec, _ = precision_recall_curve(y, np.nan_to_num(s, nan=-1e9))
            ax.plot(rec, prec, color=colours[k], lw=1.6,
                    label=f"{labels[k]} ({average_precision_score(y, np.nan_to_num(s, nan=-1e9)):.3f})")
        ax.axhline(y.mean(), color="#191919", ls="--", lw=1, label=f"no skill = prevalence ({y.mean():.3f})")
        ax.set_title(f"{tc} (random test players)", fontweight="bold")
        ax.set_xlabel("recall")
        ax.set_ylim(0, 1)
        ax.grid(color="#e6e6e6", lw=0.8)
        ax.legend(fontsize=7.5, frameon=False, loc="upper right")
        for side in ("top", "right"):
            ax.spines[side].set_visible(False)
    np.atleast_1d(axes)[0].set_ylabel("precision")
    fig.suptitle("Precision-recall on random test players, October 2026 (PR-AUC in brackets)", fontweight="bold")
    fig.tight_layout()
    out.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(out, facecolor="white")
    log.info("wrote %s", out)


def plot_reliability(rel: dict, best: str, out: Path) -> None:
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    colours = {"bullet": "#257de0", "blitz": "#f47230", "rapid": "#00b894"}
    fig, ax = plt.subplots(figsize=(6.4, 5.4), dpi=200)
    floor = 1e-3  # log axes: a bin with no positives is drawn at the floor
    for lo, _, tier in TIERS[1:]:
        ax.axvline(lo, color="#cccccc", lw=0.8, zorder=0)
        ax.text(lo * 1.06, 0.75, tier, fontsize=8, color="#666666", rotation=90, va="top")
    for tc, (y, p) in rel.items():
        order = np.argsort(p, kind="stable")
        bins = np.array_split(order, 20)  # 20 equal-count bins of the calibrated probability
        mp = np.array([p[b].mean() for b in bins if len(b)])
        ob = np.array([y[b].mean() for b in bins if len(b)])
        ax.plot(np.maximum(mp, floor), np.maximum(ob, floor), marker="o", color=colours[tc], lw=1.2, ms=4, label=tc)
    ax.plot([floor, 1], [floor, 1], color="#999999", ls="--", lw=1, label="perfect calibration")
    ax.set_xscale("log")
    ax.set_yscale("log")
    ax.set_xlim(floor, 1)
    ax.set_ylim(floor, 1)
    ax.set_xlabel("mean predicted probability (20 equal-size bins of test players)")
    ax.set_ylabel("observed share flagged")
    ax.set_title(f"Reliability after isotonic calibration\n{best}, random test players", fontweight="bold", fontsize=11)
    ax.grid(color="#e6e6e6", lw=0.8)
    ax.legend(frameon=False, fontsize=9)
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    fig.tight_layout()
    fig.savefig(out, facecolor="white")
    log.info("wrote %s", out)


if __name__ == "__main__":
    main()
