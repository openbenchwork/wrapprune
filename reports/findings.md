# Findings — wrapprune v0.1.0

Snapshot generated from checked-in reports (`reports/corpus.json`,
`reports/runs.json`, `reports/sedona_repro.json`, `reports/divergences.json`,
`reports/search.json`, `reports/prior-art.json`, `reports/gate.json`) on
2026-12-27. Pinned engines: DuckDB spatial 2.0.1, SedonaDB 0.5.0, GDAL/OGR
3.12.4, Apache Sedona 1.9.1 on Spark 4.1.4 (PySpark 4.1.4).

## Gate result

`gate_passed: true`; S1–S4 all passed; kill criteria K1–K4 not triggered.
`reports/gate.json` is the machine-checked source of truth.

## Corpus (S1)

- 56 files, 112 paired `ST_Intersects` box queries, 0 semantically ambiguous
  cases (0.0% <= 25% kill threshold). Total corpus size 197,230 bytes; max
  single file 7,290 bytes.
- Categories: `baseline_xy` 18 files / 36 cases, `antimeridian` 14 / 28,
  `z_bounds` 14 / 28, `nan_bounds` 10 / 20.
- 56/56 files carry valid GeoParquet `geo` metadata (checked by `check_gate.py`)
  and 47/56 use native Parquet `GEOMETRY` logical type with per-row-group
  `GeospatialStatistics`; 9 are classic plain-binary WKB files.
- All 112 expected row IDs were computed by the pure-Python WKB oracle during
  generation and independently re-derived from raw WKB by `check_gate.py`
  (112/112 match). Unit tests cross-check all 112 against Shapely 2.2.0 with
  zero mismatches.

## Engine matrix (S2)

All results repeated 2/2 in independent invocations (784/784 engine-case-mode
results repeat identically).

| Engine | Version | Pruning modes | Results | Matches oracle | Mismatches | Errors |
|---|---|---|---:|---:|---:|---:|
| DuckDB spatial | 2.0.1 | on, off | 224 | 224 | 0 | 0 |
| SedonaDB | 0.5.0 | on, off | 224 | 224 | 0 | 0 |
| GDAL/OGR | 3.12.4 | default (no row-group toggle) | 112 | 112 | 0 | 0 |
| Spark Sedona | apache-sedona 1.9.1 / Spark 4.1.4 | on, off | 224 | 184 | 40 | 0 |

- DuckDB pruning toggle: default optimizer vs
  `SET disabled_optimizers='filter_pushdown'`.
- SedonaDB pruning toggle: default vs
  `read_parquet(options={"pruning": "false"})`.
- Spark Sedona toggle: `spark.sedona.geoparquet.spatialFilterPushDown=true/false`.
- GDAL/OGR exposes no user-visible row-group pruning toggle in 3.12.4; run in
  default mode only (`OGR_PARQUET_OPTIMIZED_SPATIAL_FILTER` default yes).

## Cited Sedona bug reproduced (S3)

On pinned affected version **apache-sedona 1.9.1** (release 2026-08-05;
PR #3561 merged 2026-11-19, merge commit
`e3cb8ed2ebb080c338d1fa87c0425b02cfe07b0e`):

- Pruning-on mismatched the oracle on **40/112** Spark queries, all with
  `spark.sedona.geoparquet.spatialFilterPushDown=true`; pruning-off matched
  **112/112**.
- 28 mismatches are on the 14 `antimeridian` files (both wing queries per
  file): wrapped `bbox` (`west > east`, e.g. `[179, 1.9, -179, 2.1]`) was
  interpreted as a sorted envelope `[east, west] = [-179, 179]`, so queries
  strictly in the wings (e.g. `[179.3, 1.5, 179.7, 2.5]`) pruned the whole
  file and returned `[]` instead of matching rows.
- 12 mismatches are on `z_bounds` files (10 XYZ 6-value bbox files + 2 XYZM
  8-value bbox files, inner queries): positions 0–3 were read as
  `(xmin, ymin, xmax, ymax)`, so `zmin` was used as `xmax` (or `mmin` as
  `ymax` for 8-value), shrinking the envelope away from the query and returning
  `[]` (e.g. expected `[2]`). The 2 XYZ controls with 4-value XY bboxes passed
  in both modes.
- The seed fixtures are valid GeoParquet files: wrapped RFC 7946 file bboxes
  cover only the antimeridian wings; XYZ bboxes follow the GeoParquet ordering
  `[xmin, ymin, zmin, xmax, ymax, zmax]`; XYZM follows the 8-value ordering
  `[xmin, ymin, zmin, mmin, xmax, ymax, zmax, mmax]` (matching PR #3561's
  description of GDAL 3.13.1 six-value bboxes and the GeoParquet 2.0 8-value
  form).

## Additional divergences (S4, candidates)

Bounded search: 3 structural families, 15 seed attempts, 3 negative controls,
12 divergences observed; three candidates minimized and checked in as
expected-answer fixtures (`fixtures/divergences/`). All are **candidate**
fixtures on pinned SedonaDB 0.5.0; a bounded GitHub issue search (2026-12-27)
found matching upstream reports for all three, fixed on `main` after 0.5.0 —
they are not claimed as novel bug discoveries (`reports/prior-art.json`).

1. `sedonadb_native_geostats_column_order` (fixture 11,440 bytes, upstream
   issue #1687 / fix PR #1688 merged 2026-12-18). A dataset of two native
   GeoParquet 2.0 files with opposite column orders (`id, geom, other_geom`
   vs `id, other_geom, geom`). Query on `geom` around `(0,0)`:
   expected `[1,2]`; pruning on `[1]` (row 2 silently dropped because
   `other_geom` stats at `(100,100)` were mapped to `geom` by schema
   position); pruning off `[1,2]`. 1 reduction step, repeats 2/2.
2. `sedonadb_nested_column_before_native_geometry` (fixture 3,544 bytes,
   upstream issue #1431 / fix PR #1430 merged 2026-10-13). One-row native
   GeoParquet 2.0 file with `id`, a nested struct/list column, then native
   `GEOMETRY`. Filtered spatial query: expected `[1]`; pruning on raises
   `PanicException: index out of bounds: the len is 2 but the index is 2`;
   pruning off `[1]`. 3 reduction steps, repeats 2/2. This is an engine crash
   on a valid file rather than a silent wrong answer.
3. `sedonadb_wrapped_bbox_contains_pruning` (fixture 1,222 bytes, upstream
   issue/PR #1650 merged 2026-12-14). One-row file with wrapped file bbox
   `[170,-5,-170,5]`, point `(179,0)`, query `ST_Contains(geometry,
   POINT(179 0))`: expected `[1]`; pruning on `[]`; pruning off `[1]`
   (`WraparoundInterval::contains_interval` rejects intervals in the right
   wrapped wing). 1 reduction step, repeats 2/2. Caveat: antimeridian-themed
   like cited wrapped-box reports, but a distinct SedonaDB mechanism; the
   other two candidates are independent of antimeridian/Z/NaN themes.

## Prior art and novelty status

- Existing public resources focus on files/geometry consistency or benchmark
  ground truth, not expected engine query answers for these edge cases:
  `apache/parquet-testing/tree/master/data/geospatial` (wraparound and
  statistics files, no expected query answers); `geoparquet-io` PR #1239
  (checks metadata boxes against geometry, not engine answers); SpatialBench
  (ground truth for standard benchmark queries); GeoParquet #256 test plan.
  Cited defects: Apache Sedona PR #3561, Hardwood #2280, Meziantou.Framework
  #8198.
- wrapprune's contribution is the small independent-answer corpus + runners +
  reproducible gate and minimized fixtures. The additional divergences are
  honest reproductions of known SedonaDB 0.5.0 issues reported upstream and
  fixed after release.

## Limitations

- Bounded synthetic corpus (56 files, 112 planar box queries); not an
  exhaustive fuzzer. No spherical/geodesic edge-bulge semantics; 0 ambiguous
  cases included.
- No ClickHouse runner and no Hardwood Java runner; four real engines were run
  (DuckDB, SedonaDB, GDAL/OGR, Spark Sedona).
- DuckDB 2.0.1 did not prune row groups of the pyarrow-native corpus files:
  pyarrow omits generic `ColumnMetaData.statistics` and DuckDB 2.0.1 ignores
  `geospatial_statistics` without it (upstream #29707, fixed after 2.0.1). Its
  on/off runs both scan without spatial pruning errors, so DuckDB acts as a
  correctness control in this corpus.
- GDAL 3.12.4 exposes no row-group pruning toggle (`OGR_PARQUET_USE_BBOX`
  only covers covering columns, and optimized spatial filter config does not
  disable GeospatialStatistics row-group pruning); run in default mode only.
- SedonaDB's three divergence fixtures are single-case minimized reproducers
  from a targeted bounded search, not results from the general corpus; the
  nested-column case produces an error (crash), not a silent wrong answer.
- Reports are from one Linux x86_64 machine with pinned versions; CI reruns
  unit/live tests and verifies gate freshness.
