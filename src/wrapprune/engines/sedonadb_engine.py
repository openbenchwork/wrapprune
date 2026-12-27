"""SedonaDB runner (pinned sedonadb 0.5.0)."""

from __future__ import annotations

import importlib.metadata
import warnings

from wrapprune.engines import box_polygon_wkt, project_root

SUPPORTS_PRUNING_TOGGLE = True
PRUNING_MODES = ["on", "off"]
TOGGLE = "read_parquet(options={'pruning': 'false'}) (off); default (on)"


def info() -> dict:
    import sedonadb

    version = getattr(sedonadb, "__version__", None) or importlib.metadata.version("sedonadb")
    return {
        "name": "sedonadb",
        "version": version,
        "package": "sedonadb==" + version,
        "pruning_modes": PRUNING_MODES,
        "supports_pruning_toggle": True,
        "pruning_toggle": TOGGLE,
        "available": True,
    }


def _new_ctx():
    import sedonadb

    warnings.filterwarnings("ignore", category=UserWarning, module="sedonadb")
    ctx = sedonadb.connect()
    try:
        ctx.options.memory_limit = "1GB"
        ctx.options.interactive = False
    except Exception:
        pass
    return ctx


def _run_case(ctx, view: str, case: dict) -> tuple[str, list[int] | None, str | None]:
    poly = box_polygon_wkt(case["query_bbox"])
    col = case["geometry_column"]
    sql = (
        f"SELECT id FROM {view} WHERE ST_Intersects({col}, "
        f"ST_GeomFromText('{poly}','OGC:CRS84')) ORDER BY id"
    )
    try:
        tbl = ctx.sql(sql).to_arrow_table()
        return "ok", sorted(int(v) for v in tbl["id"].to_pylist()), None
    except BaseException as exc:
        return "error", None, f"{type(exc).__name__}: {str(exc)[:500]}"


def run_corpus(corpus: dict, repeats: int = 2) -> tuple[list[dict], dict]:
    root = project_root()
    cases = corpus["cases"]
    meta = info()
    records: list[dict] = []
    # Group cases by file so each file is registered once per (repeat, mode).
    for repeat in range(1, repeats + 1):
        for mode in PRUNING_MODES:
            ctx = _new_ctx()
            views: dict[str, str] = {}
            file_index = 0
            for case in cases:
                if case["file"] not in views:
                    file_index += 1
                    view = f"t_{repeat}_{mode}_{file_index}"
                    path = str(root / case["file"])
                    try:
                        if mode == "off":
                            df = ctx.read_parquet(path, options={"pruning": "false"})
                        else:
                            df = ctx.read_parquet(path)
                        df.to_view(view)
                        views[case["file"]] = view
                    except BaseException as exc:
                        views[case["file"]] = ""
                        records.append(
                            {
                                "engine": "sedonadb",
                                "engine_version": meta["version"],
                                "pruning_mode": mode,
                                "case_id": case["case_id"],
                                "repeat": repeat,
                                "status": "error",
                                "observed_row_ids": [],
                                "error": f"view error {type(exc).__name__}: {str(exc)[:500]}",
                            }
                        )
                        continue
                view = views[case["file"]]
                if not view:
                    continue
                status, observed, err = _run_case(ctx, view, case)
                records.append(
                    {
                        "engine": "sedonadb",
                        "engine_version": meta["version"],
                        "pruning_mode": mode,
                        "case_id": case["case_id"],
                        "repeat": repeat,
                        "status": status,
                        "observed_row_ids": observed if observed is not None else [],
                        "error": err,
                    }
                )
    return records, meta
