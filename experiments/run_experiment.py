#!/usr/bin/env python3
"""Regenerate reports/runs.json, runs.csv, environment.json, sedona_repro.json."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from wrapprune.experiment import run_experiment  # noqa: E402


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--engines", default="duckdb,sedonadb,gdal,spark_sedona")
    ap.add_argument("--repeats", type=int, default=2)
    args = ap.parse_args()
    engines = [e.strip() for e in args.engines.split(",") if e.strip()]
    out = run_experiment(engines=engines, repeats=args.repeats)
    print(json.dumps(out["summary"], indent=2, sort_keys=True))
    print(
        "sedona repro:",
        out["sedona_repro"]["reproduced"],
        out["sedona_repro"]["reproduced_count"],
        out["sedona_repro"]["reproduced_by_category"],
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
