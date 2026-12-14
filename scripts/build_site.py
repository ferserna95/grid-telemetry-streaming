"""Build the public dashboard (GitHub Pages) into _site/.

    python scripts/build_site.py                      # the committed example run
    python scripts/build_site.py --run run/run.json   # a fresh run (the weekly workflow)

Inputs, all in the repository: docs/snapshot/run.json (one full pipeline run), docs/evaluation/metrics.json
and latency.json (detection quality), docs/figures/detection_limits.png. The page is static: no server,
no external scripts.
"""

from __future__ import annotations

import argparse
import json
import shutil
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "_site"


def build(out: Path = OUT, run: Path = ROOT / "docs/snapshot/run.json") -> Path:
    data = {
        "run": json.loads(Path(run).read_text(encoding="utf-8")),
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
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--run", default=str(ROOT / "docs/snapshot/run.json"), help="snapshot JSON to show")
    ap.add_argument("--out", default=str(OUT))
    a = ap.parse_args()
    print(build(Path(a.out), Path(a.run)))
