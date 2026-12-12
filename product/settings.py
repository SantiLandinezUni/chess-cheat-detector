"""Settings of the product prototype: config/product.yaml, paths resolved from the repo root."""

from functools import lru_cache
from pathlib import Path
from typing import Any

import yaml

REPO_ROOT = Path(__file__).resolve().parents[1]
CONFIG_PATH = REPO_ROOT / "config" / "product.yaml"


def repo_path(path: str) -> Path:
    """A config path made absolute from the repo root (absolute paths are kept)."""
    p = Path(path)
    return p if p.is_absolute() else REPO_ROOT / p


@lru_cache(maxsize=1)
def load_settings() -> dict[str, Any]:
    """config/product.yaml as a dict (read once per process)."""
    with open(CONFIG_PATH, encoding="utf-8") as f:
        return yaml.safe_load(f)
