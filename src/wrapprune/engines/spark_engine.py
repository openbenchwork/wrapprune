"""Spark Sedona runner: pinned apache-sedona 1.9.1 + pyspark 4.1.4 (Spark 4.1.4)."""

from __future__ import annotations

import importlib.metadata
import json
import os
import subprocess
import sys
from pathlib import Path

from wrapprune.engines import project_root

SUPPORTS_PRUNING_TOGGLE = True
PRUNING_MODES = ["on", "off"]
TOGGLE = "spark.sedona.geoparquet.spatialFilterPushDown=true/false"


def _have_module(name: str) -> bool:
    try:
        __import__(name)
        return True
    except Exception:
        return False


def _java_home() -> tuple[Path | None, str | None]:
    candidates = []
    env_jh = os.environ.get("WRAPPRUNE_JAVA_HOME") or os.environ.get("JAVA_HOME")
    if env_jh:
        candidates.append(Path(env_jh))
    candidates.append(project_root() / ".runtime" / "jdk")
    for c in candidates:
        java = c / "bin" / "java"
        if java.exists():
            try:
                out = subprocess.run(
                    [str(java), "--list-modules"],
                    capture_output=True,
                    text=True,
                    timeout=30,
                )
                if "jdk.incubator.vector" in out.stdout:
                    return c, None
                return c, "java lacks jdk.incubator.vector required by Spark 4.1"
            except Exception as exc:
                return c, str(exc)
    return None, "java not found (set WRAPPRUNE_JAVA_HOME or JAVA_HOME)"


def info() -> dict:
    base = {
        "name": "spark_sedona",
        "package": "apache-sedona==1.9.1 (sedona-spark-shaded-4.1_2.13:1.9.1, "
        "geotools-wrapper:1.9.1-33.5) + pyspark==4.1.4",
        "pruning_modes": PRUNING_MODES,
        "supports_pruning_toggle": True,
        "pruning_toggle": TOGGLE,
        "available": False,
    }
    if not _have_module("pyspark") or not _have_module("sedona"):
        base["error"] = "pyspark/apache-sedona not installed (uv sync --extra sedona)"
        return base
    if not _have_module("pyspark") or not _have_module("sedona"):
        base["error"] = "pyspark/apache-sedona not installed"
        return base
    try:
        pyspark_version = importlib.metadata.version("pyspark")
        sedona_version = importlib.metadata.version("apache-sedona")
    except Exception as exc:
        base["error"] = str(exc)
        return base
    jh, jerr = _java_home()
    if jh is None or jerr:
        base["version"] = f"apache-sedona {sedona_version} / pyspark {pyspark_version}"
        base["error"] = jerr or "invalid java home"
        return base
    root = project_root()
    try:
        java_display = str(jh.resolve().relative_to(root.resolve()))
    except Exception:
        java_display = "$JAVA_HOME"
    base.update(
        {
            "version": f"apache-sedona {sedona_version} / pyspark {pyspark_version} / Spark 4.1.4",
            "pyspark_version": pyspark_version,
            "sedona_version": sedona_version,
            "java_home": java_display,
            "available": True,
        }
    )
    return base


def _spark_env(java_home: Path) -> dict:
    env = os.environ.copy()
    env["JAVA_HOME"] = str(java_home)
    env["PATH"] = str(java_home / "bin") + os.pathsep + env.get("PATH", "")
    env["PYSPARK_PYTHON"] = sys.executable
    env["PYSPARK_DRIVER_PYTHON"] = sys.executable
    env["SPARK_LOCAL_IP"] = "127.0.0.1"
    root = project_root()
    env["PYTHONPATH"] = str(root / "src") + os.pathsep + env.get("PYTHONPATH", "")
    return env


def run_corpus(corpus: dict, repeats: int = 2) -> tuple[list[dict], dict]:
    meta = info()
    if not meta.get("available"):
        raise RuntimeError("Spark Sedona not available: " + str(meta.get("error")))
    root = project_root()
    java_home = Path(meta["java_home"])
    cases = corpus["cases"]
    payload = [
        {
            "case_id": c["case_id"],
            "abs_file": str((root / c["file"]).resolve()),
            "geometry_column": c["geometry_column"],
            "query_bbox": c["query_bbox"],
        }
        for c in cases
    ]
    runtime = root / ".runtime"
    runtime.mkdir(exist_ok=True)
    (runtime / "spark-tmp").mkdir(exist_ok=True)
    in_path = runtime / "spark_cases.json"
    in_path.write_text(json.dumps(payload))
    env = _spark_env(java_home)
    records: list[dict] = []
    for repeat in range(1, repeats + 1):
        out_path = runtime / f"spark_out_{repeat}.json"
        if out_path.exists():
            out_path.unlink()
        proc = subprocess.run(
            [sys.executable, "-m", "wrapprune.engines.spark_worker", str(in_path), str(out_path)],
            capture_output=True,
            text=True,
            env=env,
            timeout=1200,
        )
        if proc.returncode != 0 or not out_path.exists():
            (runtime / f"spark_worker_failed_{repeat}.stderr").write_text(proc.stderr or "")
            (runtime / f"spark_worker_failed_{repeat}.stdout").write_text(proc.stdout or "")
            stderr = proc.stderr or ""
            stdout = proc.stdout or ""
            err = (
                f"spark worker failed rc={proc.returncode} "
                f"java_home={java_home}; stdout_head={stdout[:600]!r}; "
                f"stderr_head={stderr[:1200]!r}; stderr_tail={stderr[-600:]!r}"
            )
            for case in cases:
                for mode in PRUNING_MODES:
                    records.append(
                        {
                            "engine": "spark_sedona",
                            "engine_version": meta["version"],
                            "pruning_mode": mode,
                            "case_id": case["case_id"],
                            "repeat": repeat,
                            "status": "error",
                            "observed_row_ids": [],
                            "error": err,
                        }
                    )
            continue
        results = json.load(open(out_path))
        by_key = {(r["case_id"], r["mode"]): r for r in results}
        for case in cases:
            for mode in PRUNING_MODES:
                r = by_key.get((case["case_id"], mode))
                if r is None:
                    records.append(
                        {
                            "engine": "spark_sedona",
                            "engine_version": meta["version"],
                            "pruning_mode": mode,
                            "case_id": case["case_id"],
                            "repeat": repeat,
                            "status": "error",
                            "observed_row_ids": [],
                            "error": "missing result from spark worker",
                        }
                    )
                else:
                    records.append(
                        {
                            "engine": "spark_sedona",
                            "engine_version": meta["version"],
                            "pruning_mode": mode,
                            "case_id": case["case_id"],
                            "repeat": repeat,
                            "status": r["status"],
                            "observed_row_ids": r["observed_row_ids"],
                            "error": r["error"],
                        }
                    )
    return records, meta
