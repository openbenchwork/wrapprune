# Methodology

## 1. Corpus construction (`experiments/generate_corpus.py`)

`wrapprune.corpus.build_specs()` deterministically defines 56 tiny GeoParquet
files (total ~197 KB; every file < 7.3 KB):

| Category | Files | Cases | What it varies |
|---|---:|---:|---|
| `baseline_xy` | 18 | 36 | 2D points, axis-aligned rectangle polygons, diagonal linestrings; 2–3 row groups; classic plain-binary WKB vs native Parquet `GEOMETRY`; GeoParquet 1.0.0/1.1.0; geometry column named `geom`; GeoParquet 1.1 `covering.bbox` struct column; omitted metadata bbox |
| `antimeridian` | 14 | 28 | Valid rows on both sides of ±180°; tight RFC 7946 wrapped file bbox `[west, ymin, east, ymax]` with `west > east`; both plain-binary and native `GEOMETRY`; subset also patches native column-chunk `GeospatialStatistics.bbox` to wrapped `xmin > xmax` per Parquet Geospatial.md. Each file has one query strictly in the positive wing and one strictly in the negative wing. |
| `z_bounds` | 14 | 28 | 10 XYZ files with 6-value GeoParquet metadata bbox `[xmin,ymin,zmin,xmax,ymax,zmax]` (GDAL style; `zmin < query xmin`), 2 XYZM files with 8-value bbox `[xmin,ymin,zmin,mmin,xmax,ymax,zmax,mmax]`, and 2 XYZ control files with 4-value XY-only bbox. Query boxes are strictly 2D. |
| `nan_bounds` | 10 | 20 | Valid 2D geometries and valid file-level `geo` bbox, but native column-chunk `GeospatialStatistics` bounds patched to NaN in xmin/xmax, ymin/ymax, all four, all row groups or single row groups. |

Files are written with `pyarrow==27.0.0`; most use `geoarrow.pyarrow` WKB
arrays with CRS `OGC:CRS84` so pyarrow emits native Parquet `GEOMETRY` logical
type plus per-row-group `GeospatialStatistics`. The footer patcher
(`wrapprune/parquet_patch.py`) implements a minimal Thrift compact-protocol
reader just enough to overwrite `BoundingBox` double fields in place (same
footer size, data page offsets untouched).

### Independent oracle (`src/wrapprune/oracle.py`)

- Pure Python (`struct`, `math`) + `wrapprune.wkb`; no spatial engine imported.
- Decodes raw per-row ISO WKB (Point, LineString, Polygon; XY/Z/M/ZM) and tests
  planar intersection against the closed query rectangle (point-in-box,
  closed segment-rectangle intersection, polygon vertex/corner/edge tests).
- Never reads GeoParquet `geo` metadata or Parquet column-chunk statistics, so
  expected answers are independent of pruning metadata.
- Generation computes expected row IDs before any engine runs; `check_gate.py`
  re-reads each checked-in Parquet file's raw WKB and re-runs the oracle for all
  112 corpus cases and all 3 divergence fixtures.
- Unit tests additionally cross-check all 112 corpus answers against Shapely
  2.2.0 (test-only dependency, not part of the oracle).

### Ambiguity policy

All 112 corpus cases are planar (`edges` default `planar`), axis-aligned
boolean queries with inclusive boundaries and non-boundary-touching test
points; `ambiguous=false` for all (0% ambiguous; kill threshold is >25%).
Geodesic edge-bulge or other spec-open semantics are deliberately not scored.

## 2. Engine runners (`src/wrapprune/engines/`)

All engines run **sequentially** on one machine with bounded resources. Each
engine query is executed twice in independent engine invocations (fresh
DuckDB/SedonaDB connection or process, fresh GDAL process, fresh Spark JVM
subprocess per repeat), and results must be identical (2/2).

| Engine | Pinned version | Query path | Pruning toggle |
|---|---|---|---|
| DuckDB spatial | `duckdb==2.0.1`, repository spatial extension (hash recorded at install in `reports/environment.json` if available) | `read_parquet` + `ST_Intersects(col, ST_MakeEnvelope(...))` | on: default optimizer; off: `SET disabled_optimizers='filter_pushdown'` |
| SedonaDB | `sedonadb==0.5.0` | `ctx.read_parquet(path)` + SQL `ST_Intersects(col, ST_GeomFromText(polygon,'OGC:CRS84'))` | on: default; off: `read_parquet(..., options={"pruning": "false"})` (DataFusion Parquet `pruning` option) |
| GDAL/OGR | conda-forge `gdal=3.12.4` + `libgdal-arrow-parquet=3.12.4` | `ogr.Open` Parquet layer + `SetSpatialFilterRect` (default optimized spatial filter + GeospatialStatistics row-group pruning) | no user-visible row-group pruning toggle; default mode only |
| Spark Sedona | `apache-sedona==1.9.1` (`sedona-spark-shaded-4.1_2.13:1.9.1`, `geotools-wrapper:1.9.1-33.5`) + `pyspark==4.1.4` (Spark 4.1.4) | `spark.read.format("geoparquet")` + SQL `ST_Intersects(col, ST_GeomFromText(polygon))` | on/off via `spark.sedona.geoparquet.spatialFilterPushDown=true/false` |

Resource bounds: Spark `local[1]`, driver 1500m, shuffle partitions 1; DuckDB
`threads=1`, `memory_limit=1GB`; SedonaDB `memory_limit=1GB`; GDAL single
threaded (`GDAL_NUM_THREADS=1`, `OGR_PARQUET_USE_THREADS=NO`).

Environment: all downloaded runtimes/jars/extensions stay under ignored
`.runtime/`: `.runtime/jdk` (OpenJDK 17.0.13 from conda-forge), `.runtime/gdal`
(conda env), `.runtime/ivy2` (Spark jars), `.runtime/duckdb` (DuckDB spatial
extension). `scripts/setup-runtime.sh` recreates them.

## 3. Bounded divergence search (`src/wrapprune/search.py`)

The search is a bounded, targeted structural exploration of three seed families
(15 attempts total, 3 negative controls) against `sedonadb==0.5.0`:

1. **Native geostats column order**: two native GeoParquet 2.0 files with
   opposite column orders in one dataset; vary query/coordinates/row count.
2. **Nested column before native geometry**: struct/list column before a native
   `GEOMETRY` column; vary field count/kind/position/query.
3. **Containment predicates on wrapped bbox**: one-row file with wrapped file
   bbox; vary `ST_Contains`/`ST_Covers`/`ST_Equals`/`ST_Intersects`, point side,
   and plain vs native WKB.

For each attempt the seed is materialized under `.runtime/search/`, the oracle
computes expected row IDs from raw WKB, and SedonaDB is probed with pruning on
and off. A divergence is recorded only when pruning-on differs from the oracle
(wrong IDs or engine error) and pruning-off matches the oracle. Minimization is
a deterministic greedy parameter reduction (`_minimize_family`) that re-probes
every accepted step; final fixtures are re-probed twice and checked against the
oracle before emission to `fixtures/divergences/<id>/`.

### Additional divergences (candidate fixtures)

| Fixture | Engine / pinned | Pruning on | Pruning off | Oracle | Upstream (bounded search) |
|---|---|---|---|---|---|
| `sedonadb_native_geostats_column_order` | SedonaDB 0.5.0 | `[1]` (silently missing row 2) | `[1,2]` | `[1,2]` | issue #1687, fixed PR #1688 (merged 2026-12-18) |
| `sedonadb_nested_column_before_native_geometry` | SedonaDB 0.5.0 | panic `index out of bounds: len is 2 but index is 2` | `[1]` | `[1]` | issue #1431, fixed PR #1430 (merged 2026-10-13) |
| `sedonadb_wrapped_bbox_contains_pruning` | SedonaDB 0.5.0 | `[]` (silently missing row 1) | `[1]` | `[1]` | issue/PR #1650 (merged 2026-12-14) |

All three are **known upstream reports fixed after pinned 0.5.0**, found by
the bounded issue-tracker search recorded in `reports/prior-art.json`; they are
candidate expected-answer fixtures, not claims of novel bug discovery. The
third fixture shares the antimeridian theme of cited reports but is a distinct
SedonaDB interval-containment defect; even excluding it, two distinct
non-antimeridian/non-Z/non-NaN candidates remain.

## 4. Gate check (`experiments/check_gate.py`)

Recomputes every observation from checked-in artifacts (never hardcoded):

- S1: scans `reports/corpus.json`, validates GeoParquet `geo` metadata in all
  56 files, re-reads raw WKB, recomputes oracle expected IDs for all 112 cases,
  checks category coverage. Threshold `files_with_queries >= 50`.
- S2: scans `reports/runs.json`/`environment.json`; verifies >=2 engines,
  all corpus case × pruning mode keys present, on/off for engines with a
  toggle, and 2/2 repeat identity for all 784 results.
- S3: derives reproduced cases directly from `spark_sedona` runs (pruning on
  mismatch vs oracle AND pruning off match) for `z_bounds`/`antimeridian`,
  checks pinned version contains `apache-sedona 1.9.1`, and verifies
  `reports/sedona_repro.json` consistency.
- S4: for each candidate, verifies fixture bytes/hashes, recomputes oracle
  expected IDs from raw fixture WKB, verifies pruning-on mismatch and
  pruning-off match and 2/2 repeats, checks `cited_issue=false`, minimization,
  and prior-art presence; threshold >=2 verified candidates.
- K1–K4 derive kill triggers from the same evidence.

`python experiments/check_gate.py --verify-fresh` fails if checked-in
`reports/gate.json` differs from recomputation; CI runs this.

## 5. Reproducibility and bounded scope caveats

- Reports are deterministic JSON/CSV/Markdown generated by the scripts; no
  timestamps are embedded in gate.json.
- Scope is a bounded synthetic corpus, not an exhaustive fuzzer: 56 files
  engineered around three cited boundary classes plus controls; one bounded
  search over three SedonaDB structural families. No ClickHouse or Hardwood
  runner was built; no spherical-edge/geodesic queries were scored.
- DuckDB 2.0.1's geometry row-group pruning ignores GeoParquet 2.0
  `geospatial_statistics` when `ColumnMetaData.statistics` is absent (upstream
  issue #29707, fixed after 2.0.1); our pyarrow-native files omit that generic
  statistics field, so DuckDB returned correct answers without actually
  pruning row groups. DuckDB is still executed as a real pinned engine in both
  pruning settings (correctness control).
- GDAL 3.12.4 reads file-level geo bbox only through native geostatistics and
  exposes no row-group pruning toggle; it is run in default mode. It matched
  all 112 cases.
- SedonaDB's divergence cases are not triggered by the single-file corpus;
  they are exposed by the separate minimized fixtures and bounded search.
