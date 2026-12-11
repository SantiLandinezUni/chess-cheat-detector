"""Ranking metrics for an imbalanced detector (workstream D). Accuracy is never used.

All metrics take y (1 = positive label) and a score where higher means more suspicious. Metric names are
the ones of model_results.csv (data dictionary §11, shared with src/model/baseline_heldout.py).
"""

import numpy as np
import pandas as pd
from sklearn.metrics import average_precision_score, precision_recall_curve, roc_auc_score

K_FIXED = 100
TOP_SHARE = 0.01
TARGET_PRECISIONS = (0.10, 0.25, 0.50)
N_BOOT = 1000
SEED = 2026


def precision_at_k(y: np.ndarray, score: np.ndarray, k: int) -> float:
    """Share of positives among the k highest scores: what a moderator reviewing k cases would find."""
    k = max(1, min(k, len(y)))
    top = np.argsort(-score, kind="stable")[:k]
    return float(y[top].mean())


def recall_at_precision(y: np.ndarray, score: np.ndarray, target: float) -> float:
    """Largest recall over all thresholds whose precision is at least `target` (0 if none reaches it)."""
    precision, recall, _ = precision_recall_curve(y, score)
    ok = precision >= target
    return float(recall[ok].max()) if ok.any() else 0.0


def ranking_metrics(y: np.ndarray, score: np.ndarray) -> dict[str, float]:
    """The metrics reported for every model. `prevalence` is the PR-AUC of a random ranking (no skill)."""
    y = np.asarray(y).astype(int)
    score = np.asarray(score, dtype=float)
    out = {
        "prevalence": float(y.mean()),
        "pr_auc": float(average_precision_score(y, score)),
        "roc_auc": float(roc_auc_score(y, score)),
        f"precision_at_top_{K_FIXED}": precision_at_k(y, score, K_FIXED),
        "precision_at_top_1pct": precision_at_k(y, score, int(np.ceil(TOP_SHARE * len(y)))),
    }
    for t in TARGET_PRECISIONS:
        out[f"recall_at_precision_{t:.2f}"] = recall_at_precision(y, score, t)
    return out


# ------------------------------------------------------------ bootstrap confidence interval of PR-AUC
class _SortedFold:
    """One test fold, sorted by score once, so a bootstrap resample only needs new row weights."""

    def __init__(self, y: np.ndarray, score: np.ndarray, player: np.ndarray):
        order = np.argsort(-score, kind="stable")
        self.y = y[order].astype(float)
        s = score[order]
        self.ends = np.r_[np.flatnonzero(np.diff(s) != 0), len(s) - 1]  # last row of each tied score
        _, self.player_idx = np.unique(player[order], return_inverse=True)
        self.n_players = int(self.player_idx.max()) + 1

    def ap(self, w: np.ndarray) -> float:
        """Average precision with row weights w (same definition as sklearn's average_precision_score)."""
        tp = np.cumsum(w * self.y)[self.ends]
        fp = np.cumsum(w * (1 - self.y))[self.ends]
        if tp[-1] == 0:
            return np.nan
        precision = tp / np.maximum(tp + fp, 1e-12)
        recall = tp / tp[-1]
        return float(np.sum(np.diff(np.r_[0.0, recall]) * precision))


def bootstrap_pr_auc_ci(oof: pd.DataFrame, n_boot: int = N_BOOT, seed: int = SEED) -> tuple[float, float]:
    """95% interval of the fold-mean PR-AUC: players are resampled with replacement within each test fold
    (all rows of a resampled player come together, since a player's rows share one label), the PR-AUC of
    every fold is recomputed and averaged; 2.5 and 97.5 percentiles over `n_boot` resamples.

    `oof` needs columns fold, player_id, y, score (already restricted to the evaluated rows).
    """
    rng = np.random.default_rng(seed)
    folds = [_SortedFold(g["y"].to_numpy(), g["score"].to_numpy(dtype=float), g["player_id"].to_numpy())
             for _, g in oof.groupby("fold")]
    means = np.empty(n_boot)
    for b in range(n_boot):
        aps = []
        for f in folds:
            counts = rng.multinomial(f.n_players, np.full(f.n_players, 1.0 / f.n_players))
            aps.append(f.ap(counts[f.player_idx].astype(float)))
        means[b] = np.nanmean(aps)
    lo, hi = np.nanpercentile(means, [2.5, 97.5])
    return round(float(lo), 4), round(float(hi), 4)
