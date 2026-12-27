# wrapprune

Tiny GeoParquet files with paired spatial queries and **independently computed
expected row IDs**. wrapprune exercises real spatial engines with metadata-based
row-group/file pruning and records where pruning is silently wrong for
antimeridian-crossing bounding boxes, 6/8-value XYZ/XYZM bboxes, NaN column
chunk bounds, and other GeoParquet edge cases.

- 56 small GeoParquet files, 112 paired spatial queries, 0 semantically ambiguous
  cases.
- Expected row IDs are computed by a pure-Python WKB oracle (`wrapprune.oracle`)
  that never calls a spatial engine and never reads GeoParquet metadata bounds.
- Pinned real engines: DuckDB 2.0.1 spatial, SedonaDB 0.5.0, GDAL/OGR 3.12.4,
  and Apache Sedona 1.9.1 on Spark 4.1.4 (PySpark 4.1.4).
- Pre-registered gate: **passed** (`reports/gate.json`), all criteria S1–S4 true,
  no kill trigger.

## Gate snapshot (from `reports/gate.json`)

| ID | Criterion | Observed | Passed |
|---|---|---|---|
| S1 | >=50 small GeoParquet files with paired spatial queries + brute-force expected row IDs (antimeridian, NaN, Z bounds) | 56 files / 112 cases / 14 antimeridian, 10 NaN, 14 Z files; 112/112 oracle rechecks match; 56/56 geo metadata valid | true |
| S2 | >=2 real engines with pruning on/off where supported; results repeat 2/2 | 4 engines, 784 engine-case-mode results, 784/784 repeat 2/2; on/off for DuckDB, SedonaDB, Spark Sedona; GDAL default (no row-group pruning toggle) | true |
| S3 | Reproduce cited Sedona bug on affected pinned version | Apache Sedona 1.9.1 (pre-PR #3561): 40/112 pruning-on mismatches (28 antimeridian, 12 Z-bounds), 0/112 mismatches with pushdown off | true |
| S4 | >=2 additional minimized oracle-verified divergence fixtures beyond cited issues | 3 verified candidates (SedonaDB 0.5.0), all oracle-verified, minimized, repeat 2/2, not cited issues | true |

Kill criteria K1 (all engines pass), K2 (<2 additional divergences), K3 (<2
engines) and K4 (>25% ambiguous cases) are all **not triggered** (0/112
ambiguous cases).

### What was found

1. **Cited Sedona bug reproduced on apache-sedona 1.9.1** (release 2026-08-05,
   before PR #3561 merged 2026-11-19, commit `e3cb8ed2ebb080c338d1fa87c0425b02cfe07b0e`):
   - Wrapped RFC 7946 file bbox on antimeridian files is sorted into
     `[east, west]` and prunes matching files: 28 queries across 14 files.
   - 6- and 8-value XYZ/XYZM file bboxes are read as `[xmin, ymin, xmax, ymax]`
     using `zmin` as `xmax`: 12 queries. The two 4-value control files pass.
   - With `spark.sedona.geoparquet.spatialFilterPushDown=false`, all 112/112
     Spark queries match the oracle.
2. **Three additional SedonaDB 0.5.0 divergences** (candidate fixtures, checked
   in under `fixtures/divergences/`; all were subsequently reported and fixed
   upstream after 0.5.0 — see honesty note below):
   - `sedonadb_native_geostats_column_order` (upstream #1687): a two-file native
     GeoParquet 2.0 dataset with opposite column orders silently drops row 2
     (pruning on `[1]` vs expected `[1,2]`); pruning off returns `[1,2]`.
   - `sedonadb_nested_column_before_native_geometry` (upstream #1431): a nested
     struct column before a native geometry column causes an index-out-of-bounds
     panic on a filtered spatial query (pruning off returns `[1]`).
   - `sedonadb_wrapped_bbox_contains_pruning` (upstream #1650): `ST_Contains` /
     `ST_Covers` / `ST_Equals` with a wrapped file bbox returns no rows
     (pruning on `[]`, pruning off `[1]`); a distinct interval-containment
     defect in SedonaDB, with an antimeridian caveat noted in the report.
3. DuckDB 2.0.1, SedonaDB 0.5.0 and GDAL 3.12.4 matched the oracle on all 112
   corpus queries (DuckDB/SedonaDB in both pruning modes, GDAL default).
   DuckDB 2.0.1 did not actually prune our pyarrow-native corpus files because
   pyarrow omits `ColumnMetaData.statistics` (upstream #29707, fixed after
   2.0.1); it is a correctness control in this corpus, not a pruning stress
   test. See `reports/findings.md` for details.

## Quick start

Requires Python 3.12 and `uv` (and `conda` for the local JDK/GDAL runtimes).
All downloads and runtimes live under ignored `.runtime/`.

```bash
bash scripts/setup-runtime.sh       # pinned JDK 17, GDAL 3.12.4, DuckDB spatial, Spark Sedona jars
uv sync --extra dev --extra sedona
uv run python experiments/generate_corpus.py   # regenerate fixtures/corpus + reports/corpus.*
uv run python experiments/run_experiment.py    # run 4 engines, 2 repeats, write reports/*
uv run python experiments/run_search.py        # bounded search + minimized divergence fixtures
uv run python experiments/check_gate.py        # write reports/gate.json
uv run python experiments/check_gate.py --verify-fresh
```

Tests and lint:

```bash
uv run ruff check .
uv run pytest -m "not live"        # 21 fast offline unit tests
uv run pytest                      # 26 tests incl. 5 live-engine tests
uv build
```

### CLI

```bash
uv run wrapprune oracle --file fixtures/corpus/baseline_00.parquet --kind intersects \
  --box 1.9 -4.1 3.1 -2.9
uv run wrapprune corpus --out fixtures/corpus --reports reports
uv run wrapprune run --engines duckdb,sedonadb,gdal,spark_sedona --repeats 2
uv run wrapprune search
uv run wrapprune gate --verify-fresh
```

### Python API

```python
import json, pyarrow.parquet as pq
from wrapprune.oracle import expected_ids

tbl = pq.read_table("fixtures/corpus/antimeridian_00.parquet")
wkbs = [None if v is None else bytes(v) for v in tbl["geometry"].to_pylist()]
ids = [int(v) for v in tbl["id"].to_pylist()]
expected_ids(ids, wkbs, (177.9, -0.3, 178.3, 0.3))  # [3]
```

The CLI `wrapprune run` and `experiments/run_experiment.py` invoke pinned real
engines through `wrapprune.engines.*`; no engine results are hardcoded.

## Repository layout

```
GATE.md                    pre-registered gate criteria (verbatim success/kill rules)
fixtures/corpus/           56 deterministic GeoParquet files
fixtures/divergences/      minimized expected-answer candidate fixtures + expected.json
reports/corpus.json|.csv   files, categories, WKB-sourced expected row IDs
reports/runs.json|.csv     all engine runs (pruning modes, repeats, observed IDs)
reports/environment.json   pinned versions and runtime configuration
reports/sedona_repro.json  derived S3 reproduction summary
reports/divergences.json   S4 candidate records
reports/search.json        bounded search log (attempts, divergences, controls)
reports/prior-art.json     bounded GitHub issue search log per candidate
reports/gate.json          automated gate result (recomputed by check_gate.py)
reports/findings.md        narrative findings and limitations
src/wrapprune/             oracle, WKB codec, corpus generator, search, engines
experiments/               regenerate/verify scripts
docs/methodology.md        methodology and exact engine settings
tests/                     21 unit tests + 5 live-engine tests
```

## Pinned environment

| Component | Pin |
|---|---|
| Python | 3.12 (`.python-version`) |
| pyarrow | 27.0.0 |
| geoarrow-pyarrow | 0.3.0 |
| duckdb (spatial extension from repository for 2.0.1) | 2.0.1 |
| sedonadb | 0.5.0 |
| GDAL / OGR (conda-forge) | 3.12.4 + `libgdal-arrow-parquet=3.12.4` |
| apache-sedona (Spark shaded jar `sedona-spark-shaded-4.1_2.13:1.9.1`, `geotools-wrapper:1.9.1-33.5`) | 1.9.1 |
| pyspark / Spark | 4.1.4 / 4.1.4 |
| OpenJDK (conda-forge) | 17.0.13 |
| shapely (test cross-check only), pytest, ruff | 2.2.0, 9.2.0, 0.17.8 |

## Prior art and honesty

- Closest prior art: `apache/parquet-testing/tree/master/data/geospatial`
  (wraparound/statistics test files, no expected query answers);
  `parquet-testing` geospatial generator; `geoparquet-io` PR #1239 (checks
  boxes against geometry in files, not engine answers); SpatialBench (ground
  truth for benchmark queries, not these boundary cases); GeoParquet #256 test
  plan; Apache Sedona PR #3561; Hardwood issue #2280; Meziantou.Framework
  issue #8198.
- **Additional divergences are known upstream issues, not novel discoveries.**
  A bounded GitHub issue search on 2026-12-27 matched all three SedonaDB 0.5.0
  candidates to issues #1687, #1431 and #1650, fixed on `main` after 0.5.0.
  They are documented here as minimized expected-answer fixtures reproducible
  on the pinned release; see `reports/prior-art.json`.
- The corpus is synthetic, tiny and bounded: planar query boxes, no spherical
  edge-bulge/geodesic cases (0 ambiguous cases counted), no ClickHouse or Java
  Hardwood runner. DuckDB's pruning path was not exercised by the pyarrow
  files in this corpus (upstream #29707); GDAL has no user-visible row-group
  pruning toggle and was run in default mode only. See limitations in
  `reports/findings.md` and `docs/methodology.md`.
- No external adoption, maintainer acceptance, stars, or downloads are claimed
  or required by the gate.

## License

Apache-2.0. See `LICENSE`.
