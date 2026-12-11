"""Product front end: our JavaScript passes `node --check` (skipped without node); vendored libraries ship
with their licence and are listed in product/static/vendor/README.md."""

import shutil
import subprocess
from pathlib import Path

import pytest

STATIC = Path(__file__).resolve().parents[1] / "product" / "static"
JS = sorted(p for p in STATIC.rglob("*.js") if "vendor" not in p.parts) if STATIC.exists() else []


@pytest.mark.skipif(shutil.which("node") is None, reason="node not installed")
@pytest.mark.skipif(not JS, reason="no front-end JavaScript yet")
@pytest.mark.parametrize("path", JS, ids=[p.name for p in JS])
def test_node_check(path):
    result = subprocess.run(["node", "--check", str(path)], capture_output=True, text=True)
    assert result.returncode == 0, result.stderr


VENDORED = {"swagger-ui": ("swagger-ui-bundle.js", "LICENSE"), "chart.js": ("chart.umd.min.js", "LICENSE.md")}


@pytest.mark.parametrize("folder", sorted(VENDORED))
def test_vendored_library_has_its_licence(folder):
    lib, licence = VENDORED[folder]
    assert (STATIC / "vendor" / folder / lib).is_file()
    assert (STATIC / "vendor" / folder / licence).is_file()
    assert f"`{folder}/`" in (STATIC / "vendor" / "README.md").read_text(encoding="utf-8")
