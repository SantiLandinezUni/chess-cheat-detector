"""Export the product's baselines: the level "game" rows of lake/baselines (L10) as one small Parquet file.

Run once, inside srun (it reads the lake), from the repo root:
    srun -p interactive --cpus-per-task=2 --mem=8G --time=00:15:00 \
        python -m product.export_baselines --config config/cluster.yaml \
        --source ~/chess-cheat-detector/data/lake/baselines --month 2026-10

Writes product/baselines/game_baselines_<month>.parquet and product/baselines/manifest.json (months,
row count, sha256, columns, usable scorer cells), both committed: the product runs on a laptop without
the lake. Refuses any ID-like column (data dictionary §12). Layout and percentiles as in L10.
"""

import hashlib
import json
import re
import sys
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from src.common.config import build_arg_parser, load_config
from src.common.logging_setup import setup_logging
from src.streaming.scorer import BASELINE_LEVEL, MIN_CELL_GAMES, RULE_VERSION, SCORED, load_baselines

STEP = "product_export_baselines"
OUT_DIR = Path(__file__).resolve().parent / "baselines"
# L10 columns, in order; anything else is refused
COLUMNS = ["level", "band_id", "time_class", "feature", "n", "mean", "sd",
           "p01", "p05", "p10", "p25", "p50", "p75", "p90", "p95", "p99", "computed_at"]
ID_LIKE = re.compile(r"(_id|_key|^id|^key)$|player|game|user|name|site|white|black|email", re.IGNORECASE)
ALLOWED_ID = {"band_id"}


def id_like_columns(columns: list[str]) -> list[str]:
    """Columns that could identify a player or a game (band_id is a rating band, not an identifier)."""
    return [c for c in columns if c not in ALLOWED_ID and ID_LIKE.search(c)]


def sha256_of(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            h.update(block)
    return h.hexdigest()


def main() -> None:
    parser = build_arg_parser("Export the level-game rows of lake/baselines (L10) for the product")
    parser.add_argument("--source", help="baselines folder (default: paths.scorer_baselines_dir of the config)")
    parser.add_argument("--month", default="2026-10", help="month the baselines were computed from (default 2026-10)")
    parser.add_argument("--out-dir", default=str(OUT_DIR), help="output folder (default product/baselines)")
    args = parser.parse_args()
    cfg = load_config(args.config)
    log = setup_logging(STEP, cfg["paths"]["log_dir"])
    source = Path(args.source or cfg["paths"]["scorer_baselines_dir"]).expanduser()

    df = pd.read_parquet(source)
    log.info("source=%s rows=%d columns=%s", source, len(df), list(df.columns))
    bad = id_like_columns(list(df.columns))
    if bad:
        log.error("refused: ID-like columns %s", bad)
        sys.exit(1)
    extra = sorted(set(df.columns) - set(COLUMNS))
    missing = sorted(set(COLUMNS) - set(df.columns))
    if extra or missing:
        log.error("refused: columns differ from L10 (extra %s, missing %s)", extra, missing)
        sys.exit(1)

    game = (df[df["level"] == BASELINE_LEVEL][COLUMNS]
            .sort_values(["band_id", "time_class", "feature"], kind="stable").reset_index(drop=True))
    if game.duplicated(["band_id", "time_class", "feature"]).any():
        log.error("refused: duplicate (band_id, time_class, feature) rows")
        sys.exit(1)

    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    out = out_dir / f"game_baselines_{args.month}.parquet"
    table = pa.Table.from_pandas(game, preserve_index=False)
    pq.write_table(table, out, compression="zstd")
    cells = load_baselines(str(out))  # what the product's scorer will use
    log.info("wrote %s rows=%d usable scorer cells=%d", out, len(game), len(cells))

    manifest = {
        "file": out.name,
        "source": "lake/baselines (data dictionary L10), rows with level = game",
        "months": [args.month],
        "rows": len(game),
        "sha256": sha256_of(out),
        "columns": {f.name: str(f.type) for f in table.schema},
        "computed_at": {"min": str(game["computed_at"].min()), "max": str(game["computed_at"].max())},
        "features": sorted(game["feature"].unique().tolist()),
        "time_classes": sorted(game["time_class"].unique().tolist()),
        "band_ids": sorted(int(b) for b in game["band_id"].unique()),
        "scorer": {"rule_version": RULE_VERSION, "scored_features": list(SCORED),
                   "min_cell_games": MIN_CELL_GAMES, "usable_cells": len(cells)},
        "exported_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    }
    (out_dir / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    log.info("wrote %s", out_dir / "manifest.json")


if __name__ == "__main__":
    main()
