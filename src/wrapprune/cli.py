"""Command-line interface for wrapprune."""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
from pathlib import Path

import pyarrow.parquet as pq

from wrapprune import __version__
from wrapprune.corpus import generate_corpus
from wrapprune.engines import project_root
from wrapprune.experiment import run_experiment
from wrapprune.oracle import expected_contains_point_ids, expected_ids
from wrapprune.search import run_search


def _cmd_corpus(args) -> int:
    root = project_root()
    report = generate_corpus(root / args.out, root / args.reports)
    print(
        f"generated {report['n_files']} files / {report['n_cases']} cases "
        f"in {args.out} (report: {args.reports}/corpus.json)"
    )
    return 0


def _cmd_run(args) -> int:
    engines = [e.strip() for e in args.engines.split(",") if e.strip()]
    out = run_experiment(engines=engines, repeats=args.repeats)
    print(json.dumps(out["summary"], indent=2, sort_keys=True))
    print("gate-> run experiments/check_gate.py to recompute reports/gate.json")
    return 0


def _cmd_search(args) -> int:
    out = run_search()
    print(
        json.dumps(
            {
                "total_attempts": out["search"]["total_attempts"],
                "total_divergences": out["search"]["total_divergences"],
                "selected_candidates": out["search"]["selected_candidates"],
            },
            indent=2,
        )
    )
    return 0


def _cmd_gate(args) -> int:
    root = project_root()
    cmd = [sys.executable, str(root / "experiments" / "check_gate.py")]
    if args.verify_fresh:
        cmd.append("--verify-fresh")
    return subprocess.call(cmd)


def _cmd_oracle(args) -> int:
    root = project_root()
    path = Path(args.file)
    if not path.is_absolute():
        path = root / path
    tbl = pq.read_table(path)
    col = args.column
    ids = [int(v) for v in tbl["id"].to_pylist()]
    wkbs = [None if raw is None else bytes(raw) for raw in tbl[col].to_pylist()]
    if args.kind == "intersects":
        if args.box is None or len(args.box) != 4:
            print("--box xmin ymin xmax ymax is required for intersects", file=sys.stderr)
            return 2
        expected = expected_ids(ids, wkbs, tuple(float(v) for v in args.box))
    elif args.kind == "contains":
        if args.point is None or len(args.point) != 2:
            print("--point x y is required for contains", file=sys.stderr)
            return 2
        expected = expected_contains_point_ids(
            ids, wkbs, (float(args.point[0]), float(args.point[1]))
        )
    else:
        print("unknown query kind", file=sys.stderr)
        return 2
    print(json.dumps({"file": str(path), "expected_row_ids": expected}))
    return 0


def build_parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(prog="wrapprune", description=__doc__)
    ap.add_argument("--version", action="version", version=f"wrapprune {__version__}")
    sub = ap.add_subparsers(dest="command", required=True)

    p = sub.add_parser("corpus", help="generate the deterministic GeoParquet corpus")
    p.add_argument("--out", default="fixtures/corpus")
    p.add_argument("--reports", default="reports")
    p.set_defaults(func=_cmd_corpus)

    p = sub.add_parser("run", help="run pinned engines and write reports")
    p.add_argument(
        "--engines",
        default="duckdb,sedonadb,gdal,spark_sedona",
        help="comma-separated engines",
    )
    p.add_argument("--repeats", type=int, default=2)
    p.set_defaults(func=_cmd_run)

    p = sub.add_parser("search", help="run bounded divergence search and emit fixtures")
    p.set_defaults(func=_cmd_search)

    p = sub.add_parser("gate", help="run the automated gate check")
    p.add_argument("--verify-fresh", action="store_true")
    p.set_defaults(func=_cmd_gate)

    p = sub.add_parser("oracle", help="brute-force expected row IDs for one file")
    p.add_argument("--file", required=True)
    p.add_argument("--column", default="geometry")
    p.add_argument("--kind", choices=["intersects", "contains"], required=True)
    p.add_argument("--box", nargs=4, type=float)
    p.add_argument("--point", nargs=2, type=float)
    p.set_defaults(func=_cmd_oracle)
    return ap


def main(argv=None) -> int:
    ap = build_parser()
    args = ap.parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    raise SystemExit(main())
