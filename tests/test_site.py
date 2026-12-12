"""The static dashboard builds from the committed snapshot and evaluation files."""

import json
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]


@pytest.mark.skipif(not (ROOT / "docs/snapshot/run.json").exists(), reason="no snapshot yet")
def test_site_embeds_the_data(tmp_path):
    import importlib.util

    spec = importlib.util.spec_from_file_location("build_site", ROOT / "scripts/build_site.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    index = mod.build(tmp_path)
    html = index.read_text(encoding="utf-8")
    assert "/*__DATA__*/null" not in html
    payload = html.split("const DATA = ", 1)[1].split(";\n", 1)[0]
    data = json.loads(payload)
    assert data["run"]["summary"]["events"] == len(data["run"]["events"])
    assert "standard" in data["evaluation"]["scenarios"]
    assert (tmp_path / "detection_limits.png").exists() and (tmp_path / ".nojekyll").exists()
    assert "<script src=" not in html          # no external scripts
