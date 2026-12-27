#!/usr/bin/env python3
"""Run the bounded divergence search and emit minimized expected-answer fixtures."""

from __future__ import annotations

import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from wrapprune.search import run_search  # noqa: E402


def main() -> int:
    out = run_search()
    print(
        json.dumps(
            {
                "total_attempts": out["search"]["total_attempts"],
                "total_divergences": out["search"]["total_divergences"],
                "selected_candidates": out["search"]["selected_candidates"],
                "fixture_count": out["divergences"]["count_additional_divergences"],
            },
            indent=2,
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
