"""Workstream D: load the saved player-risk model and score players (no training code, light imports).

The model file (models/player_risk_<version>.joblib, written by src/model/export.py) is a dict:
    model          fitted HistGradientBoostingClassifier (balanced class weights) on player x time class rows
    calibrator     Platt scaling (LogisticRegression on the logit of the player-level score), fitted on
                   random players, so `score` is a probability for the real population
    features       input columns, in order (time-class indicators are added by design_matrix)
    time_classes   time classes the model was trained on
    tiers          [(tier name, lower bound of the calibrated probability), ...]
    model_version  string written to every score row
    sklearn_version, trained_at, n_train_rows, n_train_positive_rows

Use (e.g. from the streaming scorer, workstream E1):
    bundle = load_bundle("models/player_risk_<version>.joblib")
    players = score_players(bundle, rows)   # rows: one per (player_id, time_class) with bundle["features"]
"""

from pathlib import Path

import joblib
import numpy as np
import pandas as pd

EPS = 1e-6
# Risk tiers on the calibrated probability (fixed before looking at results, step 4d): (name, lower bound)
TIERS = [("low", 0.0), ("elevated", 0.02), ("high", 0.10), ("very_high", 0.50)]


def logit(p: np.ndarray) -> np.ndarray:
    """Log-odds as one column (the input of the Platt calibrator)."""
    p = np.clip(np.asarray(p, dtype=float), EPS, 1 - EPS)
    return np.log(p / (1 - p)).reshape(-1, 1)


def assign_tier(p: np.ndarray, tiers: list[tuple[str, float]] = TIERS) -> np.ndarray:
    """Tier name per probability, from the lower bounds in `tiers`."""
    bounds = [b for _, b in tiers[1:]]
    names = np.array([n for n, _ in tiers])
    return names[np.searchsorted(bounds, np.asarray(p, dtype=float), side="right")]


def load_bundle(path: str | Path) -> dict:
    """The saved model dict (see module docstring)."""
    return joblib.load(path)


def model_matrix(rows: pd.DataFrame, features: list[str], time_classes: list[str]) -> pd.DataFrame:
    """Feature columns plus one indicator per time class, as in training (train.design_matrix)."""
    x = rows[features].astype("float64")
    for tc in time_classes:
        x[f"tc_{tc}"] = (rows["time_class"] == tc).astype("float64")
    return x


def raw_scores(bundle: dict, rows: pd.DataFrame) -> np.ndarray:
    """Uncalibrated model score per (player_id, time_class) row."""
    x = model_matrix(rows, bundle["features"], bundle["time_classes"])
    return bundle["model"].predict_proba(x)[:, 1]


def calibrate(bundle: dict, raw_player_score: np.ndarray) -> np.ndarray:
    """Calibrated probability from player-level raw scores (the highest over the player's time classes)."""
    return bundle["calibrator"].predict_proba(logit(raw_player_score))[:, 1]


def score_players(bundle: dict, rows: pd.DataFrame) -> pd.DataFrame:
    """One row per player: raw score (max over time classes), calibrated score, tier, top time class."""
    return players_from_raw(bundle, rows[["player_id", "time_class"]].assign(raw_score=raw_scores(bundle, rows)))


def players_from_raw(bundle: dict, r: pd.DataFrame) -> pd.DataFrame:
    """Player-level scores from row-level raw scores (columns player_id, time_class, raw_score)."""
    top = r.sort_values("raw_score", ascending=False, kind="stable").drop_duplicates("player_id")
    n_tc = r.groupby("player_id").size().rename("n_time_classes")
    out = top.rename(columns={"time_class": "top_time_class"}).merge(n_tc, on="player_id")
    out["score"] = calibrate(bundle, out["raw_score"].values)
    out["tier"] = assign_tier(out["score"].values, bundle["tiers"])
    out["model_version"] = bundle["model_version"]
    return out[["player_id", "score", "tier", "raw_score", "top_time_class", "n_time_classes", "model_version"]]
