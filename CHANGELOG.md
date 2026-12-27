# Changelog

## v0.1.0 — 2026-12-27

Initial gated release.

- 56 deterministic tiny GeoParquet files and 112 paired spatial queries with
  brute-force WKB- oracled expected row IDs: antimeridian wrapped RFC 7946 file
  bboxes (14 files), 6-/8-value XYZ/XYZM bboxes (14 files), NaN column-chunk
  GeospatialStatistics bounds (10 files), normal controls (18 files).
- Real-engine runners for pinned DuckDB 2.0.1 spatial, SedonaDB 0.5.0,
  GDAL/OGR 3.12.4, and Apache Sedona 1.9.1 on Spark 4.1.4 with pruning on/off
  toggles where supported and 2/2 repeat checks.
- Reproduces the cited Apache Sedona PR #3561 bug on affected pinned 1.9.1:
  40/112 pruning-on mismatches (28 antimeridian, 12 Z bounds), 0/112 with
  pushdown disabled.
- Bounded divergence search (15 attempts, 3 passed controls) and three minimized
  expected-answer candidate fixtures for SedonaDB 0.5.0:
  native-geostats column order (#1687), nested column before native geometry
  panic (#1431), and wrapped-bbox containment pruning (#1650).
- Automated pre-registered gate (`GATE.md`, `experiments/check_gate.py`,
  `reports/gate.json`) passes all S1–S4 criteria with no kill trigger.
- 21 offline unit tests + 5 live-engine tests, pinned `uv.lock`, CI workflow,
  deterministic report regeneration scripts, and runtime setup under ignored
  `.runtime/`.
