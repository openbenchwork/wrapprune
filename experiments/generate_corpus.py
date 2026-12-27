#!/usr/bin/env python3
"""Regenerate the deterministic GeoParquet corpus and reports/corpus.*."""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from wrapprune.corpus import generate_corpus  # noqa: E402


def main() -> int:
    root = Path(__file__).resolve().parents[1]
    report = generate_corpus(root / "fixtures" / "corpus", root / "reports")
    print(
        f"generated {report['n_files']} files, {report['n_cases']} cases, "
        f"{report['n_ambiguous_cases']} ambiguous"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
