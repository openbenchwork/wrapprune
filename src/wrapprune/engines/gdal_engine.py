"""GDAL/OGR Parquet driver runner (pinned conda GDAL 3.12.4)."""

from __future__ import annotations

import json
import os
import subprocess
from pathlib import Path

from wrapprune.engines import project_root

SUPPORTS_PRUNING_TOGGLE = False
PRUNING_MODES = ["on"]
TOGGLE = "default OGR Parquet optimized spatial filter + row-group GeospatialStatistics pruning"


def gdal_python() -> Path | None:
    env = os.environ.get("WRAPPRUNE_GDAL_PYTHON")
    candidates = []
    if env:
        candidates.append(Path(env))
    candidates.append(project_root() / ".runtime" / "gdal" / "bin" / "python")
    for c in candidates:
        if c.exists():
            return c
    return None


def info() -> dict:
    py = gdal_python()
    if py is None:
        return {
            "name": "gdal",
            "version": None,
            "package": "conda-forge gdal=3.12.4 + libgdal-arrow-parquet",
            "pruning_modes": PRUNING_MODES,
            "supports_pruning_toggle": False,
            "pruning_toggle": TOGGLE,
            "available": False,
            "error": "GDAL python not found under .runtime/gdal",
        }
    try:
        out = subprocess.run(
            [str(py), "-c", "from osgeo import gdal; print(gdal.__version__)"],
            capture_output=True,
            text=True,
            timeout=60,
        )
        version = out.stdout.strip().splitlines()[-1] if out.stdout.strip() else None
        if out.returncode != 0 or not version:
            raise RuntimeError((out.stderr or out.stdout)[-500:])
        root = project_root()
        try:
            python_display = str(py.resolve().relative_to(root.resolve()))
        except Exception:
            python_display = f"<env>/{py.name}"
        return {
            "name": "gdal",
            "version": version,
            "package": "conda-forge gdal=3.12.4 libgdal-arrow-parquet",
            "pruning_modes": PRUNING_MODES,
            "supports_pruning_toggle": False,
            "pruning_toggle": TOGGLE,
            "available": True,
            "python": python_display,
        }
    except Exception as exc:
        return {
            "name": "gdal",
            "version": None,
            "package": "conda-forge gdal=3.12.4 libgdal-arrow-parquet",
            "pruning_modes": PRUNING_MODES,
            "supports_pruning_toggle": False,
            "pruning_toggle": TOGGLE,
            "available": False,
            "error": str(exc)[:500],
        }


def run_corpus(corpus: dict, repeats: int = 2) -> tuple[list[dict], dict]:
    meta = info()
    root = project_root()
    if not meta.get("available"):
        raise RuntimeError("GDAL runtime not available: " + str(meta.get("error")))
    cases = corpus["cases"]
    records: list[dict] = []
    payload = [
        {
            "case_id": c["case_id"],
            "abs_file": str((root / c["file"]).resolve()),
            "query_bbox": c["query_bbox"],
        }
        for c in cases
    ]
    runtime = root / ".runtime"
    runtime.mkdir(exist_ok=True)
    in_path = runtime / "gdal_cases.json"
    in_path.write_text(json.dumps(payload))
    env = os.environ.copy()
    env["PYTHONPATH"] = str(root / "src") + os.pathsep + env.get("PYTHONPATH", "")
    env["GDAL_NUM_THREADS"] = "1"
    env["OGR_PARQUET_USE_THREADS"] = "NO"
    for repeat in range(1, repeats + 1):
        out_path = runtime / f"gdal_out_{repeat}.json"
        if out_path.exists():
            out_path.unlink()
        proc = subprocess.run(
            [str(gdal_python()), "-m", "wrapprune.engines.gdal_worker", str(in_path), str(out_path)],
            capture_output=True,
            text=True,
            env=env,
            timeout=300,
        )
        if proc.returncode != 0 or not out_path.exists():
            err = f"gdal worker failed rc={proc.returncode}: {(proc.stderr or proc.stdout)[-500:]}"
            for case in cases:
                records.append(
                    {
                        "engine": "gdal",
                        "engine_version": meta["version"],
                        "pruning_mode": "on",
                        "case_id": case["case_id"],
                        "repeat": repeat,
                        "status": "error",
                        "observed_row_ids": [],
                        "error": err,
                    }
                )
            continue
        results = json.load(open(out_path))
        by_id = {r["case_id"]: r for r in results}
        for case in cases:
            r = by_id.get(case["case_id"])
            if r is None:
                records.append(
                    {
                        "engine": "gdal",
                        "engine_version": meta["version"],
                        "pruning_mode": "on",
                        "case_id": case["case_id"],
                        "repeat": repeat,
                        "status": "error",
                        "observed_row_ids": [],
                        "error": "missing result from gdal worker",
                    }
                )
                continue
            records.append(
                {
                    "engine": "gdal",
                    "engine_version": meta["version"],
                    "pruning_mode": "on",
                    "case_id": case["case_id"],
                    "repeat": repeat,
                    "status": r["status"],
                    "observed_row_ids": r["observed_row_ids"],
                    "error": r["error"],
                }
            )
    return records, meta
