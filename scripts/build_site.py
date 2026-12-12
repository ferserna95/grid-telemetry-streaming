"""Build the public dashboard (GitHub Pages) into _site/.

    python scripts/build_site.py

Inputs, all in the repository: docs/snapshot/run.json (one full pipeline run), docs/evaluation/metrics.json
and latency.json (detection quality), docs/figures/detection_limits.png. The page is static: no server,
no external scripts.
"""

from __future__ import annotations

import json
import shutil
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "_site"


def build(out: Path = OUT) -> Path:
    data = {
        "run": json.loads((ROOT / "docs/snapshot/run.json").read_text(encoding="utf-8")),
        "evaluation": json.loads((ROOT / "docs/evaluation/metrics.json").read_text(encoding="utf-8")),
        "latency": json.loads((ROOT / "docs/evaluation/latency.json").read_text(encoding="utf-8")),
    }
    for sc in data["evaluation"]["scenarios"].values():   # the page needs the scores, not every event
        sc.pop("events", None)
    template = (ROOT / "site/index.template.html").read_text(encoding="utf-8")
    html = template.replace("/*__DATA__*/null", json.dumps(data, separators=(",", ":")))
    out.mkdir(parents=True, exist_ok=True)
    (out / "index.html").write_text(html, encoding="utf-8")
    shutil.copy(ROOT / "docs/figures/detection_limits.png", out / "detection_limits.png")
    (out / ".nojekyll").write_text("", encoding="utf-8")
    return out / "index.html"


if __name__ == "__main__":
    print(build())
