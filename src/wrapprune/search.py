"""Bounded divergence search, deterministic minimization, and fixture emission.

The search is deliberately bounded and targeted (3 structural families plus
negative controls); it is not an exhaustive fuzzer.  Every candidate fixture is
materialized as tiny GeoParquet files, verified against the independent
brute-force oracle, and probed twice with SedonaDB 0.5.0 with metadata pruning
enabled and disabled.
"""

from __future__ import annotations

import hashlib
import json
import shutil
import warnings
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

import geoarrow.pyarrow as ga
import pyarrow as pa
import pyarrow.parquet as pq

from wrapprune.engines import project_root
from wrapprune.oracle import expected_contains_point_ids, expected_ids
from wrapprune.wkb import encode_wkb, point

CRS84 = ga.OGC_CRS84


# ---------------------------------------------------------------------------
# fixture materializers


def _native_wkb_array(geoms):
    arr = ga.wkb().wrap_array(pa.array([encode_wkb(g) for g in geoms], pa.binary()))
    return ga.with_crs(arr, CRS84)


def _write_column_order(dataset_dir: Path, params: dict) -> None:
    if dataset_dir.exists():
        shutil.rmtree(dataset_dir)
    dataset_dir.mkdir(parents=True)
    gx, gy = params["geom_xy"]
    ox, oy = params["other_xy"]
    swap = bool(params.get("swap", False))
    n = int(params.get("rows", 1))
    # two files, opposite column order for the second file relative to the first
    for _fidx, (fname, order, id_offset) in enumerate(
        [("a.parquet", 0, 0), ("b.parquet", 1, n)]
    ):
        ids = list(range(id_offset + 1, id_offset + n + 1))
        geom = _native_wkb_array([point(gx, gy) for _ in ids])
        other = _native_wkb_array([point(ox, oy) for _ in ids])
        if (order == 0) ^ swap:
            cols = [("id", pa.array(ids, pa.int32())), ("geom", geom), ("other_geom", other)]
        else:
            cols = [("id", pa.array(ids, pa.int32())), ("other_geom", other), ("geom", geom)]
        table = pa.table({name: arr for name, arr in cols})
        geo = {
            "version": "2.0.0",
            "primary_column": "geom",
            "columns": {
                "geom": {"encoding": "WKB", "geometry_types": ["Point"]},
                "other_geom": {"encoding": "WKB", "geometry_types": ["Point"]},
            },
        }
        table = table.replace_schema_metadata(
            {b"geo": json.dumps(geo, sort_keys=True).encode()}
        )
        pq.write_table(table, dataset_dir / fname, row_group_size=max(1, n))


def _write_nested_before_geom(path: Path, params: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    nf = int(params["nested_fields"])
    before = bool(params["nested_before"])
    kind = params.get("nested_kind", "struct")
    gx, gy = params["geom_xy"]
    rows = int(params.get("rows", 1))
    ids = list(range(1, rows + 1))
    geom_arr = _native_wkb_array([point(gx, gy) for _ in ids])
    if kind == "struct":
        st = pa.struct([(f"f{i}", pa.float64()) for i in range(nf)])
        nested_arr = pa.array([{f"f{i}": float(i) for i in range(nf)} for _ in ids], type=st)
    else:
        nested_arr = pa.array([[float(i) for i in range(nf)] for _ in ids], type=pa.list_(pa.float64()))
    cols = [("id", pa.array(ids, pa.int32()))]
    if before:
        cols += [("nested", nested_arr), ("geom", geom_arr)]
    else:
        cols += [("geom", geom_arr), ("nested", nested_arr)]
    schema = pa.schema([(name, arr.type) for name, arr in cols])
    table = pa.table({name: arr for name, arr in cols}, schema=schema)
    geo = {
        "version": "2.0.0",
        "primary_column": "geom",
        "columns": {"geom": {"encoding": "WKB", "geometry_types": ["Point"]}},
    }
    table = table.replace_schema_metadata(
        {b"geo": json.dumps(geo, sort_keys=True).encode()}
    )
    pq.write_table(table, path, row_group_size=max(1, rows))


def _write_wrapped_contains(path: Path, params: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    px = float(params["point_x"])
    west = float(params["west"])
    east = float(params["east"])
    native = params.get("geometry_style", "native") == "native"
    wkb = encode_wkb(point(px, 0.0))
    if native:
        garr = _native_wkb_array([point(px, 0.0)])
    else:
        garr = pa.array([wkb], pa.binary())
    table = pa.table({"id": pa.array([1], pa.int32()), "geometry": garr})
    geo = {
        "version": "1.1.0",
        "primary_column": "geometry",
        "columns": {
            "geometry": {
                "encoding": "WKB",
                "geometry_types": ["Point"],
                "bbox": [west, -5.0, east, 5.0],
            }
        },
    }
    table = table.replace_schema_metadata(
        {b"geo": json.dumps(geo, sort_keys=True).encode()}
    )
    pq.write_table(table, path)


# ---------------------------------------------------------------------------
# oracle helpers for fixtures


def _read_fixture_rows(paths: list[Path], geom_col: str) -> tuple[list[int], list[bytes | None]]:
    ids: list[int] = []
    wkbs: list[bytes | None] = []
    for p in paths:
        tbl = pq.read_table(p)
        # extension<geoarrow.wkb> arrays to_pylist() return WKB bytes
        col = tbl[geom_col].to_pylist()
        for rid, raw in zip(tbl["id"].to_pylist(), col, strict=True):
            ids.append(int(rid))
            wkbs.append(None if raw is None else bytes(raw))
    return ids, wkbs


def oracle_for_fixture(fixture: dict, root: Path) -> list[int]:
    files = [root / f for f in fixture["files"]]
    ids, wkbs = _read_fixture_rows(files, fixture["geometry_column"])
    q = fixture["query"]
    if q["kind"] == "intersects_box":
        return expected_ids(ids, wkbs, tuple(q["box"]))
    if q["kind"] == "contains_point":
        return expected_contains_point_ids(ids, wkbs, tuple(q["point"]))
    raise ValueError(f"unknown query kind {q['kind']}")


# ---------------------------------------------------------------------------
# SedonaDB probing


def _norm_error(exc: BaseException) -> str:
    return f"{type(exc).__name__}: {str(exc)[:300]}"


def probe_sedonadb(
    *,
    files: list[Path],
    sql: str,
    pruning: str,
    read_directory: bool,
) -> dict:
    """Run one query with SedonaDB 0.5.0, returning a structured observation."""
    import sedonadb as sd

    warnings.filterwarnings("ignore", category=UserWarning)
    ctx = None
    try:
        ctx = sd.connect()
        try:
            ctx.options.memory_limit = "1GB"
        except Exception:
            pass
        opts = {"pruning": "false"} if pruning == "off" else None
        target = str(files[0].parent) if read_directory else str(files[0])
        if opts:
            df = ctx.read_parquet(target, options=opts)
        else:
            df = ctx.read_parquet(target)
        df.to_view("t")
        tbl = ctx.sql(sql).to_arrow_table()
        ids = sorted(int(v) for v in tbl["id"].to_pylist())
        return {"status": "ok", "row_ids": ids, "error": None}
    except BaseException as exc:  # catch PyO3 PanicException too
        msg = _norm_error(exc)
        if "index out of bounds" in msg and "PanicException" not in msg:
            msg = "PanicException: " + msg
        return {"status": "error", "row_ids": [], "error": msg}
    finally:
        try:
            if ctx is not None:
                ctx = None
        except Exception:
            pass


# ---------------------------------------------------------------------------
# Seed families


@dataclass
class Family:
    id: str
    title: str
    seed_params: list[dict]
    materialize: Callable[[Path, dict], None]
    sql_builder: Callable[[dict], str]
    query_spec_builder: Callable[[dict], dict]
    file_selector: Callable[[Path], tuple[list[Path], bool]]  # (files, read_dir)
    geometry_column: str
    complexity: Callable[[Path, dict], tuple]
    reductions: list[dict]
    measured_files: Callable[[Path], list[Path]]


def _colorder_sql(p: dict) -> str:
    q = float(p.get("query_half", 1.0))
    gx, gy = p["geom_xy"]
    x0, y0, x1, y1 = gx - q, gy - q, gx + q, gy + q
    return (
        "SELECT id FROM t WHERE ST_Intersects(geom, "
        f"ST_GeomFromText('POLYGON(({x0} {y0},{x1} {y0},{x1} {y1},{x0} {y1},{x0} {y0}))','OGC:CRS84')) "
        "ORDER BY id"
    )


def _nested_sql(p: dict) -> str:
    q = float(p.get("query_half", 1.0))
    gx, gy = p["geom_xy"]
    x0, y0, x1, y1 = gx - q, gy - q, gx + q, gy + q
    return (
        "SELECT id FROM t WHERE ST_Intersects(geom, "
        f"ST_GeomFromText('POLYGON(({x0} {y0},{x1} {y0},{x1} {y1},{x0} {y1},{x0} {y0}))','OGC:CRS84')) "
        "ORDER BY id"
    )


def _wrapped_sql(p: dict) -> str:
    pred = p.get("predicate", "ST_Contains")
    px = float(p["point_x"])
    return (
        f"SELECT id FROM t WHERE {pred}(geometry, "
        f"ST_GeomFromText('POINT ({px} 0)','OGC:CRS84')) ORDER BY id"
    )


def make_families() -> list[Family]:
    families: list[Family] = []
    # A: native GeoParquet 2.0 column order differs between files in dataset
    families.append(
        Family(
            id="native_geostats_column_order",
            title="SedonaDB native row-group geostats use file column order instead of names",
            seed_params=[
                {"geom_xy": [0.0, 0.0], "other_xy": [100.0, 100.0], "query_half": 1.0, "rows": 1, "swap": False},
                {"geom_xy": [0.0, 0.0], "other_xy": [100.0, 100.0], "query_half": 5.0, "rows": 1, "swap": False},
                {"geom_xy": [5.0, 5.0], "other_xy": [50.0, 50.0], "query_half": 2.0, "rows": 1, "swap": True},
                {"geom_xy": [10.0, 10.0], "other_xy": [100.0, 100.0], "query_half": 3.0, "rows": 2, "swap": False},
            ],
            materialize=_write_column_order,
            sql_builder=_colorder_sql,
            query_spec_builder=lambda p: {
                "kind": "intersects_box",
                "box": [
                    p["geom_xy"][0] - float(p.get("query_half", 1.0)),
                    p["geom_xy"][1] - float(p.get("query_half", 1.0)),
                    p["geom_xy"][0] + float(p.get("query_half", 1.0)),
                    p["geom_xy"][1] + float(p.get("query_half", 1.0)),
                ],
            },
            file_selector=lambda d: ([d / "a.parquet", d / "b.parquet"], True),
            geometry_column="geom",
            complexity=lambda d, p: (
                sum(f.stat().st_size for f in d.glob("*.parquet")),
                len(json.dumps(p, sort_keys=True)),
                float(p.get("query_half", 1.0)),
            ),
            reductions=[
                {"rows": 1},
                {"swap": False},
                {"query_half": 0.5},
                {"geom_xy": [0.0, 0.0], "other_xy": [100.0, 100.0]},
                {"query_half": 1.0},
            ],
            measured_files=lambda d: sorted(d.glob("*.parquet")),
        )
    )
    # B: nested struct column before native geometry column -> panic
    families.append(
        Family(
            id="nested_column_before_native_geometry",
            title="SedonaDB leaf-to-field mapping panics when a nested column precedes native geometry",
            seed_params=[
                {"nested_fields": 4, "nested_before": True, "nested_kind": "struct", "geom_xy": [0.5, 0.5], "query_half": 1.0, "rows": 1},
                {"nested_fields": 2, "nested_before": True, "nested_kind": "struct", "geom_xy": [0.5, 0.5], "query_half": 1.0, "rows": 1},
                {"nested_fields": 1, "nested_before": True, "nested_kind": "struct", "geom_xy": [0.5, 0.5], "query_half": 1.0, "rows": 1},
                {"nested_fields": 1, "nested_before": True, "nested_kind": "list", "geom_xy": [0.5, 0.5], "query_half": 1.0, "rows": 1},
                {"nested_fields": 1, "nested_before": False, "nested_kind": "struct", "geom_xy": [0.5, 0.5], "query_half": 1.0, "rows": 1},
            ],
            materialize=_write_nested_before_geom,
            sql_builder=_nested_sql,
            query_spec_builder=lambda p: {
                "kind": "intersects_box",
                "box": [
                    p["geom_xy"][0] - float(p.get("query_half", 1.0)),
                    p["geom_xy"][1] - float(p.get("query_half", 1.0)),
                    p["geom_xy"][0] + float(p.get("query_half", 1.0)),
                    p["geom_xy"][1] + float(p.get("query_half", 1.0)),
                ],
            },
            file_selector=lambda d: ([d / "data.parquet"], False),
            geometry_column="geom",
            complexity=lambda d, p: (
                (d / "data.parquet").stat().st_size,
                int(p["nested_fields"]),
                len(json.dumps(p, sort_keys=True)),
            ),
            reductions=[
                {"nested_fields": 1, "nested_kind": "struct", "nested_before": True, "rows": 1},
                {"geom_xy": [0.5, 0.5], "query_half": 1.0},
                {"geom_xy": [0.0, 0.0], "query_half": 1.0},
                {"query_half": 0.5},
            ],
            measured_files=lambda d: [d / "data.parquet"],
        )
    )
    # C: ST_Contains/ST_Covers/ST_Equals with wrapped bbox -> wrong containment pruning
    families.append(
        Family(
            id="wrapped_bbox_contains_pruning",
            title="SedonaDB wraparound interval containment prunes ST_Contains/ST_Covers on wrapped file bbox",
            seed_params=[
                {"predicate": "ST_Contains", "point_x": 179.0, "west": 170.0, "east": -170.0, "geometry_style": "native"},
                {"predicate": "ST_Covers", "point_x": 179.0, "west": 170.0, "east": -170.0, "geometry_style": "native"},
                {"predicate": "ST_Equals", "point_x": 179.0, "west": 170.0, "east": -170.0, "geometry_style": "native"},
                {"predicate": "ST_Contains", "point_x": -179.0, "west": 170.0, "east": -170.0, "geometry_style": "native"},
                {"predicate": "ST_Intersects", "point_x": 179.0, "west": 170.0, "east": -170.0, "geometry_style": "native"},
                {"predicate": "ST_Contains", "point_x": 179.0, "west": 170.0, "east": -170.0, "geometry_style": "plain"},
            ],
            materialize=_write_wrapped_contains,
            sql_builder=_wrapped_sql,
            query_spec_builder=lambda p: {"kind": "contains_point", "point": [float(p["point_x"]), 0.0]},
            file_selector=lambda d: ([d / "data.parquet"], False),
            geometry_column="geometry",
            complexity=lambda d, p: (
                (d / "data.parquet").stat().st_size,
                len(json.dumps(p, sort_keys=True)),
                1 if p.get("geometry_style") == "native" else 0,
            ),
            reductions=[
                {"geometry_style": "plain"},
                {"point_x": 179.0, "west": 170.0, "east": -170.0},
                {"predicate": "ST_Contains"},
            ],
            measured_files=lambda d: [d / "data.parquet"],
        )
    )
    return families


def _materialize_family(family: Family, workdir: Path, params: dict) -> None:
    if family.id == "native_geostats_column_order":
        family.materialize(workdir, params)
    else:
        family.materialize(workdir / "data.parquet", params)


def _evaluate_seed(
    family: Family, workdir: Path, params: dict, root: Path
) -> dict:
    if workdir.exists():
        shutil.rmtree(workdir)
    workdir.mkdir(parents=True)
    _materialize_family(family, workdir, params)
    files, read_dir = family.file_selector(workdir)
    files = [root / f.relative_to(root) if f.is_relative_to(root) else f for f in files]
    # Build oracle fixture description
    rel_files = [str(f.relative_to(root)) for f in files]
    query = family.query_spec_builder(params)
    fixture_stub = {
        "files": rel_files,
        "geometry_column": family.geometry_column,
        "query": query,
    }
    expected = oracle_for_fixture(fixture_stub, root)
    sql = family.sql_builder(params)
    obs_on = probe_sedonadb(files=files, sql=sql, pruning="on", read_directory=read_dir)
    obs_off = probe_sedonadb(files=files, sql=sql, pruning="off", read_directory=read_dir)
    mismatch_on = not (
        obs_on["status"] == "ok" and sorted(obs_on["row_ids"]) == sorted(expected)
    )
    match_off = obs_off["status"] == "ok" and sorted(obs_off["row_ids"]) == sorted(expected)
    divergence = bool(mismatch_on and match_off)
    return {
        "params": params,
        "expected_row_ids": expected,
        "observed_on": obs_on,
        "observed_off": obs_off,
        "mismatch_on": mismatch_on,
        "matches_off": match_off,
        "divergence": divergence,
        "sql": sql,
        "files": rel_files,
        "read_directory": read_dir,
    }


def _minimize_family(
    family: Family, workdir: Path, root: Path, initial: dict
) -> tuple[dict, list[dict]]:
    current = dict(initial)
    steps = []
    _evaluate_seed(family, workdir, current, root)
    cur_complexity = family.complexity(workdir, current)
    for candidate in family.reductions:
        new_params = dict(current)
        new_params.update(candidate)
        if new_params == current:
            continue
        ev = _evaluate_seed(family, workdir, new_params, root)
        if not ev["divergence"]:
            continue
        new_complexity = family.complexity(workdir, new_params)
        if new_complexity <= cur_complexity:
            steps.append(
                {
                    "changed": candidate,
                    "from": current,
                    "to": new_params,
                    "still_diverges": True,
                }
            )
            current = new_params
            cur_complexity = new_complexity
    # leave workdir with minimized content
    _evaluate_seed(family, workdir, current, root)
    return current, steps


PRIOR_ART = {
    "search_date": "2026-12-27",
    "tool": "gh api search/issues and gh api repos/.../issues (GitHub REST API)",
    "queries": [
        {
            "query": "repo:apache/sedona-db is:issue is:closed created:>2026-10-01",
            "purpose": "find SedonaDB defects fixed after pinned release 0.5.0 (2026-10-05)",
        },
        {
            "query": "repo:apache/sedona-db pruning in:title,body",
            "purpose": "pruning-related issues",
        },
        {
            "query": "repo:apache/sedona-db geoparquet in:title,body",
            "purpose": "GeoParquet reader issues",
        },
        {
            "query": "repo:apache/sedona-db bbox in:title,body",
            "purpose": "bbox/interval issues",
        },
    ],
    "candidates": [
        {
            "candidate_id": "sedonadb_native_geostats_column_order",
            "matched_issue": "https://github.com/apache/sedona-db/issues/1687",
            "matched_fix": "https://github.com/apache/sedona-db/pull/1688 (merged 2026-12-18)",
            "finding": "Same signature as upstream issue #1687: native geostats keyed by table schema position instead of file column names; present in sedonadb 0.5.0.",
        },
        {
            "candidate_id": "sedonadb_nested_column_before_native_geometry",
            "matched_issue": "https://github.com/apache/sedona-db/issues/1431",
            "matched_fix": "https://github.com/apache/sedona-db/pull/1430 (merged 2026-10-13)",
            "finding": "Same signature as upstream issue #1431: leaf-to-field mapping panic when a nested column precedes native Geometry; present in sedonadb 0.5.0.",
        },
        {
            "candidate_id": "sedonadb_wrapped_bbox_contains_pruning",
            "matched_issue": "https://github.com/apache/sedona-db/issues/1650",
            "matched_fix": "https://github.com/apache/sedona-db/pull/1650 (merged 2026-12-14)",
            "finding": "Same code path fixed in #1650: WraparoundInterval::contains_interval rejects contained intervals in the right wing of a wrapped bbox in sedonadb 0.5.0.",
        },
    ],
    "novelty_note": (
        "Bounded issue-tracker search found an upstream report for all three additional "
        "divergences; wrapprune does not claim novel bug discovery. The fixtures are "
        "minimized expected-answer GeoParquet cases reproducible on pinned sedonadb 0.5.0."
    ),
}

CANDIDATE_META = {
    "native_geostats_column_order": {
        "fixture_id": "sedonadb_native_geostats_column_order",
        "cited_issue": False,
        "upstream_issue": "https://github.com/apache/sedona-db/issues/1687",
        "upstream_state": "closed; fixed in PR #1688 merged 2026-12-18 (after pinned 0.5.0)",
        "status": "candidate; not maintainer-confirmed",
        "mechanism": "native row-group GeoStatistics mapped to table schema positions instead of file column names",
        "severity": "silent wrong pruning: missing rows",
    },
    "nested_column_before_native_geometry": {
        "fixture_id": "sedonadb_nested_column_before_native_geometry",
        "cited_issue": False,
        "upstream_issue": "https://github.com/apache/sedona-db/issues/1431",
        "upstream_state": "closed; fixed in PR #1430 merged 2026-10-13 (after pinned 0.5.0)",
        "status": "candidate; not maintainer-confirmed",
        "mechanism": "Parquet leaf-to-top-level mapping panic when nested column precedes native Geometry",
        "severity": "engine panic on valid GeoParquet 2.0 file with a filtered spatial query",
    },
    "wrapped_bbox_contains_pruning": {
        "fixture_id": "sedonadb_wrapped_bbox_contains_pruning",
        "cited_issue": False,
        "upstream_issue": "https://github.com/apache/sedona-db/issues/1650",
        "upstream_state": "closed; fixed in PR #1650 merged 2026-12-14 (after pinned 0.5.0)",
        "status": "candidate; not maintainer-confirmed",
        "mechanism": "WraparoundInterval::contains_interval returns false for an interval contained in the right wing of a wrapped bbox",
        "severity": "silent wrong pruning: ST_Contains/ST_Covers/ST_Equals return no rows",
        "caveat": "antimeridian themed like cited wrapped-box reports, but distinct engine (SedonaDB) and distinct interval-containment defect fixed in issue/PR #1650; not counted as needed when the other two candidates are counted",
    },
}


def run_search(root: Path | None = None) -> dict:
    root = Path(root) if root is not None else project_root()
    fixtures_root = root / "fixtures" / "divergences"
    fixtures_root.mkdir(parents=True, exist_ok=True)
    reports = root / "reports"
    reports.mkdir(exist_ok=True)
    runtime = root / ".runtime" / "search"
    runtime.mkdir(parents=True, exist_ok=True)

    families = make_families()
    family_reports = []
    candidates = []
    controls = []
    for family in families:
        attempts = []
        selected = None
        for idx, params in enumerate(family.seed_params):
            work = runtime / f"{family.id}_{idx}"
            # workspace must be relative to root for oracle_for_fixture relative paths
            # We materialize directly under fixtures/divergences/<id>/ during final;
            # for search attempts use .runtime/search and pass absolute handling.
            # Simpler: materialize in a temporary directory inside root and compute
            # relative file paths via root.
            ev = _evaluate_seed(family, work, params, root)
            attempts.append(
                {
                    "seed_index": idx,
                    "params": params,
                    "expected_row_ids": ev["expected_row_ids"],
                    "observed_on": ev["observed_on"],
                    "observed_off": ev["observed_off"],
                    "mismatch_on": ev["mismatch_on"],
                    "matches_off": ev["matches_off"],
                    "divergence": ev["divergence"],
                }
            )
            if ev["divergence"] and selected is None:
                selected = params
        divergent_attempts = [a for a in attempts if a["divergence"]]
        family_reports.append(
            {
                "family": family.id,
                "title": family.title,
                "attempts": len(attempts),
                "divergences_found": len(divergent_attempts),
                "runs": attempts,
            }
        )
        for a in attempts:
            if not a["divergence"]:
                controls.append(
                    {
                        "family": family.id,
                        "seed_index": a["seed_index"],
                        "params": a["params"],
                        "expected_row_ids": a["expected_row_ids"],
                        "observed_on": a["observed_on"],
                        "observed_off": a["observed_off"],
                        "status": "control passed (no pruning divergence)",
                    }
                )
        if selected is None:
            continue
        # Now materialize into the actual fixture directory and minimize there,
        # producing canonical relative paths for oracle/fixture metadata.
        fid = CANDIDATE_META[family.id]["fixture_id"]
        fix_dir = fixtures_root / fid
        work_dir = fix_dir / ("dataset" if family.id == "native_geostats_column_order" else "")
        # For directory datasets, files live in dataset/; materialize there.
        if family.id == "native_geostats_column_order":
            work_dir.mkdir(parents=True, exist_ok=True)
            params, steps = _minimize_family(family, work_dir, root, selected)
            files = [work_dir / "a.parquet", work_dir / "b.parquet"]
            read_dir = True
        else:
            work_dir.mkdir(parents=True, exist_ok=True)
            params, steps = _minimize_family(family, work_dir, root, selected)
            files = [work_dir / "data.parquet"]
            read_dir = False
        # Re-verify twice for reproducibility (pruning on/off, two fresh contexts).
        rel_files = [str(f.relative_to(root)) for f in files]
        fixture_stub = {
            "fixture_id": fid,
            "files": rel_files,
            "geometry_column": family.geometry_column,
            "query": family.query_spec_builder(params),
            "dataset_directory": str(work_dir.relative_to(root)) if read_dir else None,
        }
        expected = oracle_for_fixture(fixture_stub, root)
        sql = family.sql_builder(params)
        repeats = []
        for rep in range(1, 3):
            on = probe_sedonadb(files=files, sql=sql, pruning="on", read_directory=read_dir)
            off = probe_sedonadb(files=files, sql=sql, pruning="off", read_directory=read_dir)
            repeats.append({"repeat": rep, "on": on, "off": off})
        on_obs = repeats[0]["on"]
        off_obs = repeats[0]["off"]
        repeat_matches = all(
            r["on"] == on_obs and r["off"] == off_obs for r in repeats
        )
        mismatch_on = not (on_obs["status"] == "ok" and sorted(on_obs["row_ids"]) == sorted(expected))
        match_off = off_obs["status"] == "ok" and sorted(off_obs["row_ids"]) == sorted(expected)
        # Observations from final fixture after minimization must still diverge.
        if not (mismatch_on and match_off and repeat_matches):
            # Should not happen; fail loudly rather than emit a bogus fixture.
            raise RuntimeError(f"minimized fixture {fid} no longer reproduces expected signature: on={on_obs} off={off_obs} exp={expected}")
        file_meta = []
        for f in files:
            rel = str(f.relative_to(root))
            raw = f.read_bytes()
            file_meta.append(
                {
                    "path": rel,
                    "size_bytes": len(raw),
                    "sha256": hashlib.sha256(raw).hexdigest(),
                }
            )
        fixture_doc = {
            "fixture_id": fid,
            "title": family.title,
            "engine": "sedonadb",
            "engine_version": "0.5.0",
            "pinned_version": "sedonadb==0.5.0",
            "status": CANDIDATE_META[family.id]["status"],
            "cited_issue": CANDIDATE_META[family.id]["cited_issue"],
            "upstream_issue": CANDIDATE_META[family.id]["upstream_issue"],
            "upstream_state": CANDIDATE_META[family.id]["upstream_state"],
            "mechanism": CANDIDATE_META[family.id]["mechanism"],
            "severity": CANDIDATE_META[family.id]["severity"],
            "caveat": CANDIDATE_META[family.id].get("caveat"),
            "files": rel_files,
            "dataset_directory": fixture_stub["dataset_directory"],
            "geometry_column": family.geometry_column,
            "query": fixture_stub["query"],
            "sql": sql,
            "oracle": "wrapprune.oracle (raw WKB brute force; no engine, no metadata bbox)",
            "oracle_expected_row_ids": expected,
            "expected_row_ids": expected,
            "observed_pruning_on": on_obs,
            "observed_pruning_off": off_obs,
            "repeats": repeats,
            "repeat_matches": True,
            "mismatch_on": True,
            "matches_off": True,
            "minimized": True,
            "minimization": {
                "method": "deterministic greedy parameter reduction; every accepted step re-probed",
                "initial_params": selected,
                "final_params": params,
                "steps": steps,
            },
            "files_meta": file_meta,
            "fixture_size_bytes": sum(m["size_bytes"] for m in file_meta),
        }
        (fix_dir / "fixture.json").write_text(json.dumps(fixture_doc, indent=2, sort_keys=True) + "\n")
        (fix_dir / "expected.json").write_text(
            json.dumps(
                {
                    "fixture_id": fid,
                    "query": fixture_stub["query"],
                    "expected_row_ids": expected,
                    "oracle": fixture_doc["oracle"],
                },
                indent=2,
                sort_keys=True,
            )
            + "\n"
        )
        candidates.append(
            {
                "id": fid,
                "title": family.title,
                "engine": "sedonadb",
                "engine_version": "0.5.0",
                "status": fixture_doc["status"],
                "cited_issue": False,
                "upstream_issue": fixture_doc["upstream_issue"],
                "upstream_state": fixture_doc["upstream_state"],
                "mechanism": fixture_doc["mechanism"],
                "severity": fixture_doc["severity"],
                "caveat": fixture_doc["caveat"],
                "fixture_dir": str(fix_dir.relative_to(root)),
                "expected_row_ids": expected,
                "oracle_expected_row_ids": expected,
                "oracle_verified": True,
                "observed_pruning_on": on_obs,
                "observed_pruning_off": off_obs,
                "repeat_matches": True,
                "mismatch_on": True,
                "matches_off": True,
                "minimized": True,
                "reduction_steps": len(steps),
                "files": file_meta,
                "fixture_size_bytes": fixture_doc["fixture_size_bytes"],
            }
        )

    search_doc = {
        "bounded_scope": (
            "3 targeted structural families (4-6 seeds each) plus ordinary controls; "
            "not an exhaustive fuzzer; no network search in this script"
        ),
        "families": family_reports,
        "controls": controls,
        "total_attempts": sum(f["attempts"] for f in family_reports),
        "total_divergences": sum(f["divergences_found"] for f in family_reports),
        "selected_candidates": [c["id"] for c in candidates],
        "candidate_count": len(candidates),
    }
    (reports / "search.json").write_text(json.dumps(search_doc, indent=2, sort_keys=True) + "\n")
    (reports / "prior-art.json").write_text(json.dumps(PRIOR_ART, indent=2, sort_keys=True) + "\n")
    div_doc = {
        "candidates": candidates,
        "count_additional_divergences": len(candidates),
        "required_minimum": 2,
        "bounded_search_report": "reports/search.json",
        "prior_art_report": "reports/prior-art.json",
        "honesty_note": (
            "All three candidates reproduce SedonaDB 0.5.0 defects that were subsequently "
            "reported and fixed upstream (see prior-art.json). They are minimized fixtures "
            "for additional divergences beyond the three cited proposal issues, not claims "
            "of novel bug discovery."
        ),
    }
    (reports / "divergences.json").write_text(json.dumps(div_doc, indent=2, sort_keys=True) + "\n")
    return {"search": search_doc, "divergences": div_doc}
