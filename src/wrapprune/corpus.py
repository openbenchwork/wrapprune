"""Deterministic GeoParquet fixture corpus with paired queries and oracle answers.

Each tiny Parquet file is written with pyarrow (+ geoarrow native GEOMETRY
logical type for most files) and a GeoParquet ``geo`` metadata value.  Some
files deliberately carry pathological metadata bounds requested by the gate:
wrapped antimeridian file bboxes, 6- and 8-value XYZ/XYZM bboxes, and
column-chunk GeospatialStatistics containing NaN bounds.  All expected row IDs
are computed by :mod:`wrapprune.oracle` from raw WKB, never from metadata.
"""

from __future__ import annotations

import csv
import hashlib
import json
from dataclasses import dataclass, field
from pathlib import Path

import geoarrow.pyarrow as ga
import pyarrow as pa
import pyarrow.parquet as pq

from wrapprune.oracle import expected_ids
from wrapprune.parquet_patch import patch_geospatial_statistics
from wrapprune.wkb import Geometry, encode_wkb, linestring, point, rect

CRS84 = ga.OGC_CRS84


def _coords(geom: Geometry):
    if geom.kind == "Point":
        return [geom.coordinates[0]]
    if geom.kind == "LineString":
        return list(geom.coordinates)
    if geom.kind == "Polygon":
        return [pt for ring in geom.coordinates for pt in ring]
    raise ValueError(geom.kind)


def geom_bounds(geom: Geometry) -> tuple[float, float, float | None, float | None, float | None, float | None]:
    """Return (xmin, ymin, zmin, zmax, mmin, mmax) over a geometry's coords."""
    xs, ys, zs, ms = [], [], [], []
    for c in _coords(geom):
        xs.append(float(c[0]))
        ys.append(float(c[1]))
        idx = 2
        if geom.has_z:
            zs.append(float(c[idx]))
            idx += 1
        if geom.has_m:
            ms.append(float(c[idx]))
    zmin = min(zs) if zs else None
    zmax = max(zs) if zs else None
    mmin = min(ms) if ms else None
    mmax = max(ms) if ms else None
    return min(xs), min(ys), zmin, zmax, mmin, mmax


def compute_bbox(
    rows: list[Geometry],
    *,
    wrap: bool = False,
    include_z: bool = True,
    include_m: bool = True,
) -> list[float]:
    """Compute a GeoParquet metadata bbox for rows (exact, spec-shaped)."""
    bounds = [geom_bounds(g) for g in rows]
    xmin = min(b[0] for b in bounds)
    ymin = min(b[1] for b in bounds)
    xs_max = []
    ys_max = []
    for g in rows:
        for c in _coords(g):
            xs_max.append(float(c[0]))
            ys_max.append(float(c[1]))
    xmax = max(xs_max)
    ymax = max(ys_max)
    zs = [b[2] for b in bounds if b[2] is not None]
    zt = [b[3] for b in bounds if b[3] is not None]
    ms = [b[4] for b in bounds if b[4] is not None]
    mt = [b[5] for b in bounds if b[5] is not None]
    has_z = include_z and bool(zs)
    has_m = include_m and bool(ms)
    if wrap:
        # Longitudes crossing the antimeridian: west > east, taking the
        # shortest arc.  Assumes points lie on the two sides of +/-180.
        pos = [x for x in xs_max if x >= 0]
        neg = [x for x in xs_max if x < 0]
        if not pos or not neg:
            raise ValueError("wrapped bbox requires longitudes on both sides of 180")
        west = min(pos)
        east = max(neg)
        if has_z and has_m:
            return [west, ymin, min(zs), min(ms), east, ymax, max(zt), max(mt)]
        if has_z:
            return [west, ymin, min(zs), east, ymax, max(zt)]
        if has_m:
            # GeoParquet metadata cannot carry M without Z; use XY.
            return [west, ymin, east, ymax]
        return [west, ymin, east, ymax]
    if has_z and has_m:
        return [xmin, ymin, min(zs), min(ms), xmax, ymax, max(zt), max(mt)]
    if has_z:
        return [xmin, ymin, min(zs), xmax, ymax, max(zt)]
    if has_m:
        return [xmin, ymin, xmax, ymax]
    return [xmin, ymin, xmax, ymax]


@dataclass
class FileSpec:
    stem: str
    category: str
    rows: list[Geometry]
    queries: list[tuple[float, float, float, float]]
    geom_col: str = "geometry"
    plain: bool = False
    row_group_size: int = 2
    bbox_mode: str = "normal"  # normal|wrapped|none|custom
    bbox: list[float] | None = None
    wrapping_bbox: bool = False
    version: str = "1.1.0"
    covering: bool = False
    patches: list[dict] = field(default_factory=list)
    notes: str = ""
    ambiguous: bool = False
    query_notes: list[str] = field(default_factory=list)


def _write_file(path: Path, spec: FileSpec) -> dict:
    wkbs = [encode_wkb(g) for g in spec.rows]
    ids = list(range(1, len(spec.rows) + 1))
    arrays: dict[str, pa.Array] = {"id": pa.array(ids, pa.int32())}
    if spec.plain:
        arrays[spec.geom_col] = pa.array(wkbs, pa.binary())
    else:
        arr = ga.wkb().wrap_array(pa.array(wkbs, pa.binary()))
        arr = ga.with_crs(arr, CRS84)
        arrays[spec.geom_col] = arr
    if spec.covering:
        bbox_type = pa.struct(
            [
                ("xmin", pa.float64()),
                ("ymin", pa.float64()),
                ("xmax", pa.float64()),
                ("ymax", pa.float64()),
            ]
        )
        bvals = []
        for g in spec.rows:
            b = compute_bbox([g])
            bvals.append({"xmin": b[0], "ymin": b[1], "xmax": b[2], "ymax": b[3]})
        arrays["bbox"] = pa.array(bvals, type=bbox_type)
    schema = pa.schema([(k, v.type) for k, v in arrays.items()])
    if not spec.plain:
        # Keep field metadata/extension type for the geometry column.
        schema = pa.schema(
            [pa.field(k, v.type) for k, v in arrays.items()]
        )
    table = pa.table(arrays, schema=schema)
    if spec.bbox_mode == "normal":
        bbox = compute_bbox(spec.rows)
    elif spec.bbox_mode == "wrapped":
        bbox = compute_bbox(spec.rows, wrap=True)
        spec.wrapping_bbox = True
    elif spec.bbox_mode == "none":
        bbox = None
    elif spec.bbox_mode == "custom":
        bbox = spec.bbox
    else:
        raise ValueError(spec.bbox_mode)
    col_meta: dict = {
        "encoding": "WKB",
        "geometry_types": sorted({g.type_name for g in spec.rows}),
    }
    if bbox is not None:
        col_meta["bbox"] = [float(v) for v in bbox]
    if spec.covering:
        col_meta["covering"] = {
            "bbox": {
                "xmin": ["bbox", "xmin"],
                "ymin": ["bbox", "ymin"],
                "xmax": ["bbox", "xmax"],
                "ymax": ["bbox", "ymax"],
            }
        }
    geo = {
        "version": spec.version,
        "primary_column": spec.geom_col,
        "columns": {spec.geom_col: col_meta},
    }
    table = table.replace_schema_metadata({b"geo": json.dumps(geo, sort_keys=True).encode()})
    pq.write_table(table, path, row_group_size=spec.row_group_size)
    # Apply deterministic column-chunk GeospatialStatistics patches.
    for patch in spec.patches:
        patch_geospatial_statistics(
            str(path),
            str(path),
            patch["row_group"],
            bbox_updates=patch.get("bbox_updates"),
            bbox_values=patch.get("bbox_values"),
        )
    # Independent expected answers from raw WKB only.
    cases = []
    for qi, box in enumerate(spec.queries, start=1):
        exp = expected_ids(ids, wkbs, box)
        cases.append(
            {
                "case_id": f"{spec.stem}_q{qi}",
                "file": f"fixtures/corpus/{path.name}",
                "category": spec.category,
                "geometry_column": spec.geom_col,
                "query_kind": "intersects_box",
                "query_bbox": [float(v) for v in box],
                "expected_row_ids": exp,
                "ambiguous": spec.ambiguous,
                "notes": spec.query_notes[qi - 1] if qi - 1 < len(spec.query_notes) else "",
            }
        )
    pf = pq.ParquetFile(path)
    return {
        "file": f"fixtures/corpus/{path.name}",
        "stem": spec.stem,
        "category": spec.category,
        "geometry_column": spec.geom_col,
        "n_rows": len(spec.rows),
        "n_row_groups": pf.num_row_groups,
        "size_bytes": path.stat().st_size,
        "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
        "plain_binary": spec.plain,
        "native_geometry_stats": bool(
            pf.metadata.row_group(0).column(1).is_geo_stats_set
        )
        if pf.num_row_groups
        else False,
        "geo_version": spec.version,
        "file_bbox": bbox,
        "wrapping_bbox": spec.wrapping_bbox,
        "covering": spec.covering,
        "patches": spec.patches,
        "notes": spec.notes,
        "cases": cases,
    }


def build_specs() -> list[FileSpec]:
    specs: list[FileSpec] = []

    # --- baseline_xy: 14 files -------------------------------------------
    for i in range(14):
        cx = 2.0 + i * 3.0
        cy = -4.0 + (i % 5) * 2.0
        if i in (5, 12):
            # polygon rectangles (axis aligned)
            rows = [
                rect(cx, cy, cx + 1.0, cy + 1.0),
                rect(cx + 2.0, cy + 2.0, cx + 3.0, cy + 3.0),
                rect(cx + 5.0, cy - 1.0, cx + 6.0, cy),
                rect(cx + 8.0, cy + 1.0, cx + 9.0, cy + 2.0),
            ]
            q1 = (cx - 0.1, cy - 0.1, cx + 1.1, cy + 1.1)
            q2 = (cx + 1.9, cy + 1.9, cx + 3.1, cy + 3.1)
        elif i in (7, 13):
            # linestrings
            rows = [
                linestring([(cx, cy), (cx + 1.0, cy + 1.0)]),
                linestring([(cx + 2.0, cy + 2.0), (cx + 4.0, cy + 2.0)]),
                linestring([(cx + 6.0, cy - 1.0), (cx + 7.0, cy - 2.0)]),
                linestring([(cx + 8.0, cy + 3.0), (cx + 9.0, cy + 4.0)]),
            ]
            q1 = (cx - 0.1, cy - 0.1, cx + 0.5, cy + 0.5)
            q2 = (cx + 1.9, cy + 1.8, cx + 4.1, cy + 2.2)
        else:
            rows = [
                point(cx, cy),
                point(cx + 1.0, cy + 1.0),
                point(cx + 4.0, cy - 1.0),
                point(cx + 5.0, cy),
                point(cx + 9.0, cy + 2.0),
            ]
            q1 = (cx - 0.1, cy - 0.1, cx + 1.1, cy + 1.1)
            q2 = (cx + 3.9, cy - 1.1, cx + 5.1, cy + 0.1)
        specs.append(
            FileSpec(
                stem=f"baseline_{i:02d}",
                category="baseline_xy",
                rows=rows,
                queries=[q1, q2],
                geom_col="geom" if i == 9 else "geometry",
                plain=(i in (3, 10)),
                row_group_size=2 if i % 3 else 3,
                bbox_mode="normal",
                covering=(i == 11),
                version="1.0.0" if i == 4 else "1.1.0",
                notes="normal 2D control"
                + ("; covering bbox column" if i == 11 else "")
                + ("; plain binary column" if i in (3, 10) else "")
                + ("; geometry column named geom" if i == 9 else ""),
            )
        )

    # --- antimeridian: 14 files -----------------------------------------
    am_patterns = [
        # (positive longitudes, negative longitudes, y offset, z?, plain?, wrap_native?)
        ([179.0, 178.0, 176.0], [-179.0, -178.0, -176.0], 0.0, False, False, False),
        ([179.5, 179.0], [-179.5, -179.0], 2.0, False, False, True),
        ([178.0, 177.0, 176.0], [-178.0, -177.0], -3.0, False, True, False),
        ([179.2, 178.2], [-179.2, -178.2], 1.0, False, False, True),
        ([175.0, 174.0], [-175.0, -174.0], 5.0, False, False, False),
        ([179.9, 179.4], [-179.9, -179.4], -6.0, False, True, False),
        ([178.5, 177.5, 176.5], [-178.5, -177.5], 0.5, False, False, True),
        ([176.0, 175.0], [-176.0, -175.0], -1.5, False, False, False),
        ([179.1, 178.1], [-179.1, -178.1], 4.0, False, False, True),
        ([177.2, 176.2], [-177.2, -176.2], -2.5, False, True, False),
        ([178.8, 177.8], [-178.8, -177.8], 0.25, False, False, False),
        ([174.0, 173.0, 172.0], [-174.0, -173.0], 3.5, False, False, True),
        ([179.7, 178.7], [-179.7, -178.7], -4.5, False, False, False),
        ([175.5, 174.5], [-175.5, -174.5], 1.5, False, True, False),
    ]
    for i, (pos, neg, yoff, _z, plain, wrap_native) in enumerate(am_patterns):
        rows = []
        # interleave positive and negative sides so a single row group can straddle
        for k in range(max(len(pos), len(neg))):
            if k < len(pos):
                rows.append(point(pos[k], yoff + 0.1 * k))
            if k < len(neg):
                rows.append(point(neg[k], yoff - 0.1 * k))
        # Query boxes lie strictly inside the wrapped longitude wings
        # (beyond the tight west/east bounds) so a wrapped bbox read as
        # sorted [east, west] loses the file, while the valid wrapped region
        # contains these rows.
        q_pos = (max(pos) - 0.2, yoff - 0.5, min(180.0, max(pos) + 0.2), yoff + 0.5)
        q_neg = (max(-180.0, min(neg) - 0.2), yoff - 0.5, min(neg) + 0.2, yoff + 0.5)
        rg_size = 4 if wrap_native else 2
        patches = []
        if wrap_native:
            # exact row groups each contain both sides when interleaved and rg_size=4
            n = len(rows)
            nrg = (n + rg_size - 1) // rg_size
            for rg in range(nrg):
                start = rg * rg_size
                end = min(n, start + rg_size)
                sub = rows[start:end]
                sub_b = compute_bbox(sub)
                xs = [c[0] for g in sub for c in _coords(g)]
                if any(x >= 0 for x in xs) and any(x < 0 for x in xs):
                    sub_wrap = compute_bbox(sub, wrap=True)
                    values = [sub_wrap[0], sub_wrap[2], sub_wrap[1], sub_wrap[3]]
                else:
                    # GeoParquet order [xmin, ymin, xmax, ymax] -> Parquet
                    # BoundingBox field order [xmin, xmax, ymin, ymax].
                    values = [sub_b[0], sub_b[2], sub_b[1], sub_b[3]]
                patches.append({"row_group": rg, "bbox_values": values})
        specs.append(
            FileSpec(
                stem=f"antimeridian_{i:02d}",
                category="antimeridian",
                rows=rows,
                queries=[q_pos, q_neg],
                plain=plain,
                row_group_size=rg_size,
                bbox_mode="wrapped",
                patches=patches,
                notes="valid antimeridian dataset; wrapped RFC7946 file bbox"
                + ("; wrapped native GeospatialStatistics" if patches else "")
                + ("; plain binary column" if plain else ""),
            )
        )

    # --- z_bounds: 14 files ---------------------------------------------
    # 10 XYZ files with 6-value metadata bbox, 2 XYZ with 4-value control
    # bbox, 2 XYZM files with 8-value metadata bbox.
    for i in range(14):
        sx = 5.0 + i * 2.0
        sy = 6.0 + (i % 4) * 1.5
        if i < 10:
            zvals = [0.0 + i * 0.25, 10.0 + i, 100.0 + i * 3.0]
            rows = [
                point(sx, sy, zvals[0]),
                point(sx + 1.0, sy + 0.5, zvals[1]),
                point(sx + 2.0, sy - 0.5, zvals[2]),
            ]
            q1 = (sx - 0.2, sy - 0.7, sx + 2.2, sy + 0.7)
            q2 = (sx + 0.8, sy + 0.3, sx + 1.2, sy + 0.7)
            bbox_mode = "normal"  # computes 6-value XYZ bbox
            plain = i in (2, 7)
            notes = "XYZ points; 6-value GeoParquet bbox (GDAL style); zmin < query xmin"
        elif i < 12:
            rows = [
                point(sx, sy, 0.0),
                point(sx + 1.0, sy + 1.0, 25.0),
                point(sx + 2.0, sy + 2.0, 50.0),
            ]
            q1 = (sx - 0.2, sy - 0.2, sx + 1.2, sy + 1.2)
            q2 = (sx + 0.8, sy + 0.8, sx + 2.2, sy + 2.2)
            bbox_mode = "custom"
            plain = False
            notes = "XYZ points; control with 4-value XY-only metadata bbox"
        else:
            # XYZM: 8-value bbox ordering [xmin,ymin,zmin,mmin,xmax,ymax,zmax,mmax]
            rows = [
                point(sx, sy, 0.0, 0.0),
                point(sx + 1.0, sy + 0.5, 20.0, 5.0),
                point(sx + 2.0, sy, 40.0, 10.0),
            ]
            q1 = (sx - 0.2, sy - 0.2, sx + 2.2, sy + 0.7)
            q2 = (sx + 0.8, sy + 0.3, sx + 1.2, sy + 0.7)
            bbox_mode = "normal"  # computes 8-value XYZM bbox
            plain = False
            notes = "XYZM points; 8-value GeoParquet bbox"
        bbox = None
        if bbox_mode == "custom":
            # XY-only bbox computed from rows
            bbox = compute_bbox(rows, include_z=False, include_m=False)
        specs.append(
            FileSpec(
                stem=f"z_bounds_{i:02d}",
                category="z_bounds",
                rows=rows,
                queries=[q1, q2],
                plain=plain,
                row_group_size=2,
                bbox_mode=bbox_mode,
                bbox=bbox,
                notes=notes + ("; plain binary column" if plain else ""),
            )
        )

    # --- nan_bounds: 10 files -------------------------------------------
    for i in range(10):
        c0 = 1.0 + i * 0.5
        c1 = 10.0 + i * 0.5
        rows = [
            point(c0, 1.0),
            point(c0 + 1.0, 2.0),
            point(c1, 1.0),
            point(c1 + 1.0, 2.0),
        ]
        # ensure each row group has 2 rows: group 0 first pair, group 1 second pair
        q_all = (0.0, 0.0, 20.0, 3.0)
        q_g1 = (9.0, 0.0, 20.0, 3.0)
        patches = []
        nrg = 2
        for rg in range(nrg):
            if i == 0:
                patches.append({"row_group": rg, "bbox_updates": {"xmin": None, "xmax": None}})
            elif i == 1:
                patches.append({"row_group": rg, "bbox_updates": {"ymin": None, "ymax": None}})
            elif i == 2:
                patches.append(
                    {
                        "row_group": rg,
                        "bbox_updates": {
                            "xmin": None,
                            "xmax": None,
                            "ymin": None,
                            "ymax": None,
                        },
                    }
                )
            elif i == 3 and rg == 0:
                patches.append({"row_group": rg, "bbox_updates": {"xmin": None}})
            elif i == 4 and rg == 0:
                patches.append({"row_group": rg, "bbox_updates": {"ymin": None, "ymax": None}})
            elif i == 5 and rg == 1:
                patches.append({"row_group": rg, "bbox_updates": {"xmax": None}})
            elif i == 6:
                patches.append({"row_group": rg, "bbox_updates": {"xmin": None}})
            elif i == 7 and rg == 1:
                patches.append({"row_group": rg, "bbox_updates": {"xmax": None}})
            elif i == 8:
                patches.append({"row_group": rg, "bbox_updates": {"ymin": None}})
            elif i == 9:
                patches.append(
                    {
                        "row_group": rg,
                        "bbox_updates": {"xmin": None, "ymax": None},
                    }
                )
        specs.append(
            FileSpec(
                stem=f"nan_bounds_{i:02d}",
                category="nan_bounds",
                rows=rows,
                queries=[q_all, q_g1],
                plain=False,
                row_group_size=2,
                bbox_mode="normal",
                patches=patches,
                notes="valid WKB geometries; file geo bbox valid; native column-chunk "
                "GeospatialStatistics patched with NaN bounds",
            )
        )

    # --- extra controls: 4 files ----------------------------------------
    specs.append(
        FileSpec(
            stem="control_covering",
            category="baseline_xy",
            rows=[point(1.0, 1.0), point(2.0, 2.0), point(100.0, 100.0), point(101.0, 101.0)],
            queries=[(0.0, 0.0, 3.0, 3.0), (99.0, 99.0, 102.0, 102.0)],
            row_group_size=2,
            covering=True,
            notes="GeoParquet 1.1 covering bbox struct column",
        )
    )
    specs.append(
        FileSpec(
            stem="control_named_geom",
            category="baseline_xy",
            rows=[point(-5.0, -5.0), point(-4.0, -4.0), point(50.0, 50.0)],
            queries=[(-6.0, -6.0, -3.0, -3.0), (49.0, 49.0, 51.0, 51.0)],
            geom_col="geom",
            row_group_size=2,
            notes="non-default geometry column name geom",
        )
    )
    specs.append(
        FileSpec(
            stem="control_plain_v100",
            category="baseline_xy",
            rows=[point(0.0, 0.0), point(1.0, 0.0), point(10.0, 10.0)],
            queries=[(-0.5, -0.5, 0.5, 0.5), (9.5, 9.5, 10.5, 10.5)],
            plain=True,
            version="1.0.0",
            row_group_size=2,
            notes="classic plain binary WKB, GeoParquet 1.0.0 metadata",
        )
    )
    specs.append(
        FileSpec(
            stem="control_bbox_omitted",
            category="baseline_xy",
            rows=[point(3.0, 3.0), point(4.0, 4.0), point(80.0, 80.0)],
            queries=[(2.5, 2.5, 4.5, 4.5), (79.0, 79.0, 81.0, 81.0)],
            bbox_mode="none",
            row_group_size=2,
            notes="GeoParquet metadata without bbox (must not prune)",
        )
    )
    return specs


def generate_corpus(out_dir: str | Path, report_dir: str | Path) -> dict:
    out_dir = Path(out_dir)
    report_dir = Path(report_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    report_dir.mkdir(parents=True, exist_ok=True)
    # clean previous generated parquet files in corpus dir
    for old in out_dir.glob("*.parquet"):
        old.unlink()
    files = []
    cases = []
    for spec in build_specs():
        path = out_dir / f"{spec.stem}.parquet"
        info = _write_file(path, spec)
        files.append(info)
        cases.extend(info["cases"])
    report = {
        "corpus_version": "1",
        "n_files": len(files),
        "n_cases": len(cases),
        "n_ambiguous_cases": sum(1 for c in cases if c["ambiguous"]),
        "categories": {},
        "files": files,
        "cases": cases,
    }
    for cat in sorted({f["category"] for f in files}):
        report["categories"][cat] = {
            "files": sum(1 for f in files if f["category"] == cat),
            "cases": sum(1 for c in cases if c["category"] == cat),
        }
    (report_dir / "corpus.json").write_text(json.dumps(report, indent=2, sort_keys=True) + "\n")
    with open(report_dir / "corpus.csv", "w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(
            [
                "case_id",
                "file",
                "category",
                "query_bbox",
                "expected_row_ids",
                "ambiguous",
                "n_rows",
                "n_row_groups",
                "size_bytes",
            ]
        )
        by_file = {f["file"]: f for f in files}
        for c in cases:
            f = by_file[c["file"]]
            w.writerow(
                [
                    c["case_id"],
                    c["file"],
                    c["category"],
                    ";".join(str(v) for v in c["query_bbox"]),
                    ";".join(str(v) for v in c["expected_row_ids"]),
                    str(c["ambiguous"]).lower(),
                    f["n_rows"],
                    f["n_row_groups"],
                    f["size_bytes"],
                ]
            )
    return report


if __name__ == "__main__":  # pragma: no cover
    root = Path(__file__).resolve().parents[2]
    report = generate_corpus(root / "fixtures" / "corpus", root / "reports")
    print(
        f"generated {report['n_files']} files, {report['n_cases']} cases, "
        f"{report['n_ambiguous_cases']} ambiguous"
    )
