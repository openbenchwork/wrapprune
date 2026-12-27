"""Run pinned spatial engines over the corpus and write evidence reports."""

from __future__ import annotations

import csv
import importlib.metadata
import json
import platform
from pathlib import Path

from wrapprune import __version__
from wrapprune.engines import (
    duckdb_engine,
    gdal_engine,
    project_root,
    sedonadb_engine,
    spark_engine,
)

ENGINES = {
    "duckdb": duckdb_engine,
    "sedonadb": sedonadb_engine,
    "gdal": gdal_engine,
    "spark_sedona": spark_engine,
}
ALIASES = {"spark": "spark_sedona", "sedona": "spark_sedona", "spark_sedona": "spark_sedona"}


def _version_of(pkg: str) -> str | None:
    try:
        return importlib.metadata.version(pkg)
    except Exception:
        return None


def load_corpus(root: Path) -> dict:
    return json.loads((root / "reports" / "corpus.json").read_text())


def aggregate_results(records: list[dict], corpus: dict, repeats: int) -> dict:
    cases = {c["case_id"]: c for c in corpus["cases"]}
    grouped: dict[tuple[str, str, str], list[dict]] = {}
    for rec in records:
        key = (rec["engine"], rec["case_id"], rec["pruning_mode"])
        grouped.setdefault(key, []).append(rec)
    results = []
    for key in sorted(grouped):
        engine, case_id, mode = key
        reps = sorted(grouped[key], key=lambda r: r["repeat"])
        case = cases[case_id]
        signatures = [
            (
                r["status"],
                tuple(int(v) for v in r["observed_row_ids"]),
                r["error"] or "",
            )
            for r in reps
        ]
        repeat_matches = (
            len(reps) == repeats
            and [r["repeat"] for r in reps] == list(range(1, repeats + 1))
            and len(set(signatures)) == 1
        )
        ok_reps = [r for r in reps if r["status"] == "ok"]
        observed = ok_reps[-1]["observed_row_ids"] if ok_reps else []
        if len(ok_reps) == len(reps) and all(r["status"] == "ok" for r in reps):
            matches = sorted(int(v) for v in observed) == sorted(case["expected_row_ids"])
            status = "ok"
            error = None
        else:
            matches = False
            status = "error"
            error = next((r["error"] for r in reps if r.get("error")), "engine error")
        results.append(
            {
                "engine": engine,
                "engine_version": reps[0]["engine_version"],
                "case_id": case_id,
                "file": case["file"],
                "category": case["category"],
                "pruning_mode": mode,
                "expected_row_ids": case["expected_row_ids"],
                "status": status,
                "observed_row_ids": sorted(int(v) for v in observed) if status == "ok" else [],
                "repeats": [
                    {
                        "repeat": r["repeat"],
                        "status": r["status"],
                        "observed_row_ids": r["observed_row_ids"],
                        "error": r["error"],
                    }
                    for r in reps
                ],
                "repeat_matches": bool(repeat_matches),
                "matches_oracle": bool(matches),
                "error": error,
            }
        )
    return results


def summarize_results(results: list[dict], engine_infos: dict) -> dict:
    summary = {}
    for name, info in engine_infos.items():
        rows = [r for r in results if r["engine"] == name]
        summary[name] = {
            "version": info.get("version"),
            "pruning_modes": info.get("pruning_modes"),
            "supports_pruning_toggle": info.get("supports_pruning_toggle"),
            "results": len(rows),
            "matches_oracle": sum(1 for r in rows if r["matches_oracle"]),
            "mismatches": sum(1 for r in rows if not r["matches_oracle"]),
            "errors": sum(1 for r in rows if r["status"] != "ok"),
            "repeat_2_of_2": sum(1 for r in rows if r["repeat_matches"] and len(r["repeats"]) == 2),
            "all_repeat_2_of_2": bool(rows) and all(
                r["repeat_matches"] and len(r["repeats"]) == 2 for r in rows
            ),
        }
    return summary


def sedona_repro_summary(results: list[dict], engine_infos: dict) -> dict:
    spark_rows = [r for r in results if r["engine"] == "spark_sedona"]
    # affected pinned version: apache-sedona 1.9.1 (release 2026-08-05 predates fix merge 2026-11-19)
    affected_version = "apache-sedona 1.9.1"
    by_case: dict[str, dict[str, dict]] = {}
    for r in spark_rows:
        by_case.setdefault(r["case_id"], {})[r["pruning_mode"]] = r
    reproduced = []
    for case_id, modes in sorted(by_case.items()):
        on = modes.get("on")
        off = modes.get("off")
        if not on or not off:
            continue
        category = on["category"]
        if category not in ("z_bounds", "antimeridian"):
            continue
        on_wrong = not on["matches_oracle"]
        off_right = off["matches_oracle"]
        if on_wrong and off_right:
            reproduced.append(
                {
                    "case_id": case_id,
                    "file": on["file"],
                    "category": category,
                    "expected_row_ids": on["expected_row_ids"],
                    "observed_pushdown_on": on["observed_row_ids"],
                    "status_pushdown_on": on["status"],
                    "observed_pushdown_off": off["observed_row_ids"],
                    "status_pushdown_off": off["status"],
                }
            )
    by_category = {}
    for item in reproduced:
        by_category[item["category"]] = by_category.get(item["category"], 0) + 1
    return {
        "engine": "spark_sedona",
        "pinned_version": engine_infos.get("spark_sedona", {}).get("version"),
        "affected_version": affected_version,
        "affected_release_date": "2026-08-05",
        "fix_reference": {
            "pr": "https://github.com/apache/sedona/pull/3561",
            "merge_commit": "e3cb8ed2ebb080c338d1fa87c0425b02cfe07b0e",
            "merged_at": "2026-11-19T08:12:29Z",
            "note": "Fix merged after apache-sedona 1.9.1 was released; pinned 1.9.1 is affected.",
        },
        "control": "spark.sedona.geoparquet.spatialFilterPushDown=false returns oracle row IDs on the same files",
        "reproduced": len(reproduced) >= 1,
        "reproduced_count": len(reproduced),
        "reproduced_by_category": by_category,
        "reproduced_cases": reproduced,
    }


def _sanitize_engine_infos(engine_infos: dict, root: Path) -> dict:
    """Copy engine info without machine-specific absolute runtime paths."""
    out = {}
    for name, info in engine_infos.items():
        clean = dict(info)
        for key in ("java_home", "python"):
            if isinstance(clean.get(key), str):
                val = clean[key]
                try:
                    clean[key] = str(Path(val).resolve().relative_to(root.resolve()))
                except Exception:
                    clean[key] = "$JAVA_HOME" if key == "java_home" else "<env>/" + Path(val).name
        out[name] = clean
    return out


def build_environment(root: Path, engine_infos: dict) -> dict:
    return {
        "wrapprune_version": __version__,
        "python": platform.python_version(),
        "platform": platform.platform(),
        "pinned_packages": {
            "pyarrow": _version_of("pyarrow"),
            "geoarrow-pyarrow": _version_of("geoarrow-pyarrow"),
            "duckdb": _version_of("duckdb"),
            "sedonadb": _version_of("sedonadb"),
            "shapely": _version_of("shapely"),
            "pyspark": _version_of("pyspark"),
            "apache-sedona": _version_of("apache-sedona"),
            "pytest": _version_of("pytest"),
            "ruff": _version_of("ruff"),
        },
        "engines": _sanitize_engine_infos(engine_infos, root),
        "runtime_dir": ".runtime (ignored by git; JDK, GDAL conda env, Spark Ivy jars, DuckDB extension)",
        "resource_bounds": {
            "spark_driver_memory": "1500m",
            "spark_master": "local[1]",
            "duckdb_threads": 1,
            "duckdb_memory_limit": "1GB",
            "sedonadb_memory_limit": "1GB",
            "gdal_threads": 1,
        },
    }


def run_experiment(
    engines: list[str] | None = None,
    repeats: int = 2,
    root: Path | None = None,
) -> dict:
    root = Path(root) if root is not None else project_root()
    corpus = load_corpus(root)
    if engines is None:
        engines = list(ENGINES)
    normalized = [ALIASES.get(e, e) for e in engines]
    records: list[dict] = []
    engine_infos: dict = {}
    for name in normalized:
        module = ENGINES[name]
        info = module.info()
        if not info.get("available"):
            raise RuntimeError(f"engine {name} unavailable: {info.get('error')}")
        if not info.get("supports_pruning_toggle"):
            # engine runs only its supported mode(s)
            pass
        run_records, meta = module.run_corpus(corpus, repeats=repeats)
        records.extend(run_records)
        engine_infos[name] = meta
    results = aggregate_results(records, corpus, repeats=repeats)
    summary = summarize_results(results, engine_infos)
    env = build_environment(root, engine_infos)
    sedona = sedona_repro_summary(results, engine_infos)
    reports = root / "reports"
    reports.mkdir(exist_ok=True)
    (reports / "runs.json").write_text(
        json.dumps(
            {
                "repeats": repeats,
                "engines": engine_infos,
                "summary": summary,
                "results": results,
            },
            indent=2,
            sort_keys=True,
        )
        + "\n"
    )
    with open(reports / "runs.csv", "w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(
            [
                "engine",
                "engine_version",
                "case_id",
                "file",
                "category",
                "pruning_mode",
                "expected_row_ids",
                "observed_row_ids",
                "status",
                "repeat_1",
                "repeat_2",
                "repeat_matches",
                "matches_oracle",
                "error",
            ]
        )
        for r in results:
            reps = r["repeats"]
            r1 = ";".join(str(v) for v in reps[0]["observed_row_ids"]) if len(reps) > 0 else ""
            r2 = ";".join(str(v) for v in reps[1]["observed_row_ids"]) if len(reps) > 1 else ""
            w.writerow(
                [
                    r["engine"],
                    r["engine_version"],
                    r["case_id"],
                    r["file"],
                    r["category"],
                    r["pruning_mode"],
                    ";".join(str(v) for v in r["expected_row_ids"]),
                    ";".join(str(v) for v in r["observed_row_ids"]),
                    r["status"],
                    r1,
                    r2,
                    str(r["repeat_matches"]).lower(),
                    str(r["matches_oracle"]).lower(),
                    r["error"] or "",
                ]
            )
    (reports / "environment.json").write_text(json.dumps(env, indent=2, sort_keys=True) + "\n")
    (reports / "sedona_repro.json").write_text(
        json.dumps(sedona, indent=2, sort_keys=True) + "\n"
    )
    return {
        "results": results,
        "summary": summary,
        "environment": env,
        "sedona_repro": sedona,
    }
