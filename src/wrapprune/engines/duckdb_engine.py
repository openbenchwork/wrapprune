"""DuckDB spatial runner (pinned DuckDB 2.0.1 + spatial extension)."""

from __future__ import annotations

from pathlib import Path

from wrapprune.engines import project_root

SUPPORTS_PRUNING_TOGGLE = True
PRUNING_MODES = ["on", "off"]
TOGGLE = "SET disabled_optimizers='filter_pushdown' (off); default optimizer (on)"


def _extension_dir() -> Path:
    d = project_root() / ".runtime" / "duckdb"
    d.mkdir(parents=True, exist_ok=True)
    return d


def _connect(disabled_filter_pushdown: bool):
    import duckdb

    cfg = {
        "extension_directory": str(_extension_dir()),
        "threads": 1,
        "memory_limit": "1GB",
    }
    con = duckdb.connect(config=cfg)
    try:
        con.execute("LOAD spatial")
    except Exception:
        con.execute("INSTALL spatial")
        con.execute("LOAD spatial")
    if disabled_filter_pushdown:
        con.execute("SET disabled_optimizers='filter_pushdown'")
    return con


def info() -> dict:
    import duckdb

    return {
        "name": "duckdb",
        "version": duckdb.__version__,
        "package": "duckdb==" + duckdb.__version__,
        "spatial_extension": "loaded from repository for v" + duckdb.__version__,
        "pruning_modes": PRUNING_MODES,
        "supports_pruning_toggle": True,
        "pruning_toggle": TOGGLE,
        "available": True,
    }


def _run_case(con, case: dict, root: Path) -> tuple[str, list[int] | None, str | None]:
    path = str(root / case["file"]).replace("'", "''")
    col = case["geometry_column"].replace('"', '""')
    xmin, ymin, xmax, ymax = case["query_bbox"]
    sql = (
        f"SELECT id FROM read_parquet('{path}') "
        f'WHERE ST_Intersects("{col}", ST_MakeEnvelope({xmin},{ymin},{xmax},{ymax})) '
        f"ORDER BY id"
    )
    try:
        rows = con.execute(sql).fetchall()
        return "ok", sorted(int(r[0]) for r in rows), None
    except BaseException as exc:  # engine errors are recorded as observed divergences
        return "error", None, f"{type(exc).__name__}: {str(exc)[:500]}"


def run_corpus(corpus: dict, repeats: int = 2) -> list[dict]:
    root = project_root()
    cases = corpus["cases"]
    records: list[dict] = []
    meta = info()
    for repeat in range(1, repeats + 1):
        for mode in PRUNING_MODES:
            con = _connect(disabled_filter_pushdown=(mode == "off"))
            try:
                # Confirm extension metadata once per connection.
                try:
                    ext = con.execute(
                        "SELECT extension_version, install_mode FROM duckdb_extensions() "
                        "WHERE extension_name='spatial'"
                    ).fetchone()
                    if ext and repeats == 1 and mode == "on":
                        meta["spatial_extension"] = f"version={ext[0]} install={ext[1]}"
                except Exception:
                    pass
                for case in cases:
                    status, observed, err = _run_case(con, case, root)
                    records.append(
                        {
                            "engine": "duckdb",
                            "engine_version": meta["version"],
                            "pruning_mode": mode,
                            "case_id": case["case_id"],
                            "repeat": repeat,
                            "status": status,
                            "observed_row_ids": observed if observed is not None else [],
                            "error": err,
                        }
                    )
            finally:
                con.close()
    # attach meta to records via a side channel attribute file later; return tuple
    return records, meta
