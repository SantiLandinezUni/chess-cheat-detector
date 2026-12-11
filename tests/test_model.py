"""Light tests for workstream D (no Spark, no data files): metrics, player-level folds, player-level scores."""

import numpy as np
import pandas as pd
from sklearn.metrics import average_precision_score

from src.model.dataset import N_FOLDS, assign_folds
from src.model.metrics import precision_at_k, ranking_metrics, recall_at_precision
from src.model.train import player_level


def test_precision_at_k():
    y = np.array([1, 0, 1, 0, 0])
    score = np.array([0.9, 0.8, 0.7, 0.1, 0.2])
    assert precision_at_k(y, score, 1) == 1.0
    assert precision_at_k(y, score, 2) == 0.5
    assert precision_at_k(y, score, 100) == 0.4  # k larger than n: all rows


def test_recall_at_precision():
    y = np.array([1, 0, 1, 0, 0])
    score = np.array([0.9, 0.8, 0.7, 0.1, 0.2])
    assert recall_at_precision(y, score, 1.0) == 0.5   # only the top row is clean
    assert recall_at_precision(y, score, 0.6) == 1.0   # top 3: 2/3 precision, all positives
    assert recall_at_precision(np.array([0, 1]), np.array([0.9, 0.1]), 0.9) == 0.0  # no threshold reaches 0.9


def test_ranking_metrics_matches_sklearn():
    rng = np.random.default_rng(0)
    y = (rng.random(500) < 0.1).astype(int)
    score = rng.random(500) + y
    m = ranking_metrics(y, score)
    assert abs(m["pr_auc"] - average_precision_score(y, score)) < 1e-12
    assert abs(m["prevalence"] - y.mean()) < 1e-12
    assert "accuracy" not in m


def test_folds_are_per_player():
    rng = np.random.default_rng(1)
    players = [f"p{i}" for i in range(200)]
    y_player = {p: int(rng.random() < 0.2) for p in players}
    rows = [(p, tc) for p in players for tc in ("bullet", "blitz", "rapid")[: rng.integers(1, 4)]]
    table = pd.DataFrame(rows, columns=["player_id", "time_class"])
    table["y"] = table["player_id"].map(y_player)
    table["sample_source"] = np.where(table["player_id"].str[-1].isin(list("01234")), "random", "high_anomaly")
    table["fold"] = assign_folds(table)
    assert table.groupby("player_id")["fold"].nunique().max() == 1
    assert set(table["fold"]) == set(range(N_FOLDS))


def test_player_level_takes_max_score():
    oof = pd.DataFrame({"player_id": ["a", "a", "b"], "fold": [0, 0, 1], "sample_source": ["random"] * 3,
                        "y": [1, 1, 0], "score": [0.2, 0.7, 0.4]})
    out = player_level(oof).set_index("player_id")
    assert len(out) == 2
    assert out.loc["a", "score"] == 0.7 and out.loc["a", "y"] == 1


def test_undersample_keeps_positives_and_ratio():
    from src.model.imbalance import undersample_mask
    t = pd.DataFrame({"y": [1] * 10 + [0] * 200 + [0] * 50,
                      "sample_source": ["random"] * 210 + ["other"] * 50})
    m = undersample_mask(t, ["random"], ratio=5)
    pool = t["sample_source"] == "random"
    assert m[t["y"] == 1].all()                                   # every positive kept
    assert int((m & pool & (t["y"] == 0)).sum()) == 50            # 5 negatives per positive
    assert m[~pool].all()                                         # rows outside the pool untouched


def test_tiers_and_ece():
    from src.model.calibrate import TIERS, assign_tier, expected_calibration_error
    p = np.array([0.0, 0.019, 0.02, 0.099, 0.10, 0.49, 0.50, 0.99])
    assert list(assign_tier(p)) == ["low", "low", "elevated", "elevated", "high", "high", "very_high", "very_high"]
    assert [n for n, _ in TIERS] == ["low", "elevated", "high", "very_high"]
    y = np.array([0, 1] * 50)
    assert expected_calibration_error(y, np.full(100, 0.5)) < 1e-12   # perfectly calibrated
    assert abs(expected_calibration_error(y, np.full(100, 0.9)) - 0.4) < 1e-12


def test_generalisation_training_sets():
    from src.model.dataset import TIME_CLASSES
    from src.model.generalise import training_sets
    sets = training_sets()
    assert len(sets) == 2 * len(TIME_CLASSES) + 1
    for tc in TIME_CLASSES:
        assert sets[f"{tc} only"] == [tc]
        assert tc not in sets[f"all except {tc}"] and len(sets[f"all except {tc}"]) == len(TIME_CLASSES) - 1
    assert sets["all (main model)"] == list(TIME_CLASSES)


def test_cross_validation_never_trains_on_a_test_player(monkeypatch):
    """Santi's check 3: for every test fold, no training row belongs to a player of that fold (in any time
    class), high_anomaly players are only ever used for training, and the main metrics use random rows only."""
    import src.model.train as train

    rng = np.random.default_rng(3)
    players = [f"p{i}" for i in range(300)]
    rows = [(p, tc) for p in players for tc in ("bullet", "blitz", "rapid")[: rng.integers(1, 4)]]
    table = pd.DataFrame(rows, columns=["player_id", "time_class"])
    table["y"] = table["player_id"].map({p: int(rng.random() < 0.2) for p in players})
    table["sample_source"] = np.where(table["player_id"].str[-1].isin(list("0123456")), "random", "high_anomaly")
    table["fold"] = assign_folds(table)
    table["f1"] = rng.random(len(table))

    seen = []

    class Recorder:
        def fit(self, x, y):
            seen.append(set(table.loc[x.index, "player_id"]))
            return self

        def predict_proba(self, x):
            return np.column_stack([np.zeros(len(x)), np.full(len(x), 0.5)])

    monkeypatch.setattr(train, "make_model", lambda name, class_weight="balanced": Recorder())
    oof = train.cross_validate(table, "gboost", ["random", "high_anomaly"], ["f1"])
    for k, train_players in enumerate(seen):
        test_players = set(table.loc[table["fold"] == k, "player_id"])
        assert not (train_players & test_players)
    per_fold = train.fold_metrics(oof, ["random"])
    assert per_fold["n_test_rows"].sum() == (table["sample_source"] == "random").sum()


def test_bootstrap_ci_matches_sklearn_ap():
    from src.model.metrics import _SortedFold, bootstrap_pr_auc_ci
    rng = np.random.default_rng(4)
    y = (rng.random(2000) < 0.05).astype(int)
    s = np.round(rng.random(2000) + 0.5 * y, 2)          # rounded: many ties
    players = np.array([f"p{i // 2}" for i in range(2000)])
    w = rng.integers(0, 3, 2000).astype(float)
    f = _SortedFold(y, s, players)
    order = np.argsort(-s, kind="stable")
    assert abs(f.ap(w[order]) - average_precision_score(y, s, sample_weight=w)) < 1e-12
    df = pd.DataFrame({"fold": np.arange(2000) % 5, "player_id": players, "y": y, "score": s})
    lo, hi = bootstrap_pr_auc_ci(df, n_boot=200)
    point = np.mean([average_precision_score(g.y, g.score) for _, g in df.groupby("fold")])
    assert lo < point < hi
