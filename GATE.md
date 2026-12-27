# wrapprune — pre-registered gate criteria (v0.1.0)

Source: proposal `batch-05-claude.md` §3 ("wrapprune") and the parent prompt's
pre-registered gate. Criteria are copied verbatim from the prompt and are
locally decidable from checked-in evidence and real tool execution. No success
or kill criterion depends on maintainers, upstream PRs/issues, stars,
downloads, third-party adoption, or external humans. Distribution and upstream
reporting are post-release activities only and are not part of the gate.

Gate check commands:

```bash
python3 experiments/check_gate.py                  # recompute reports/gate.json from evidence
python3 experiments/check_gate.py --verify-fresh   # fail if checked-in gate.json differs from recomputation
```

Full reproduction (pinned engines installed under ignored `.runtime/`):

```bash
bash scripts/setup-runtime.sh
uv sync --extra dev
uv run python experiments/run_experiment.py
uv run python experiments/check_gate.py
```

## Success criteria (pre-registered, verbatim)

| ID | Criterion | Operational measurement / threshold | Evidence |
|---|---|---|---|
| S1 | `>=50 small GeoParquet files with paired spatial queries and independently brute-forced expected row IDs (including antimeridian, NaN, Z bounds).` | Count of generated GeoParquet files in the checked-in corpus that have at least one paired spatial query, a valid GeoParquet `geo` metadata value, a raw WKB geometry column, and expected row IDs computed by an independent Python brute-force oracle that scans the raw WKB geometries and never invokes a spatial engine or reads the metadata bbox. Threshold `>=50`, with at least one file in each of the `antimeridian`, `nan_bounds`, and `z_bounds` categories. | `reports/corpus.json`, `reports/corpus.csv`, `fixtures/corpus/` |
| S2 | `runs >=2 real engines (e.g., DuckDB spatial, GDAL/OGR, SedonaDB, ClickHouse) with pruning on/off where supported; results repeat 2/2.` | At least 2 distinct real engines executed on the full corpus, each with pinned version recorded; every case run with pruning enabled and, where the engine exposes a pruning toggle, with pruning disabled too; each (engine, case, pruning-mode) result reproduced identically in 2 independent runs (`repeat_matches == 2/2`). Threshold `engines >= 2` and `all_runs_repeat_2_of_2`. | `reports/runs.json`, `reports/runs.csv`, `reports/environment.json` |
| S3 | `reproduces the cited Sedona bug on an affected pinned version.` | A pinned **affected** Apache Sedona version (< the fix commit of PR #3561, recorded as an exact pinned release/commit) run on the corpus shows the documented failure signature on at least one seeded case in categories `z_bounds` or `antimeridian`: pruning-on returns fewer/different rows than the brute-force oracle while pruning-off/control agrees with the oracle, and a pinned fixed/control version (or documented fixed release) does not show that signature. Threshold `>=1` reproduced case on the affected pinned version. | `reports/sedona_repro.json`, `reports/findings.md` |
| S4 | `finds >=2 additional divergence cases beyond cited issues, each minimized and verified against the brute-force oracle and checked in as expected-answer fixtures (candidates, bounded search).` | At least 2 distinct candidate divergence cases NOT attributable to cited issues (Sedona PR #3561, Hardwood #2280, Meziantou.Framework #8198), each found by a pinned real engine run against the oracle, minimized by a deterministic reducer to a small GeoParquet file + query, re-verified against the brute-force oracle, and stored as a checked-in expected-answer fixture under `fixtures/divergences/`. Candidates are labelled "candidate; not maintainer-confirmed". Threshold `>=2` distinct minimized candidates. | `reports/divergences.json`, `fixtures/divergences/`, `reports/prior-art.json` |

## Kill criteria (pre-registered, verbatim)

| ID | Kill condition | Local trigger | Evidence |
|---|---|---|---|
| K1 | `all tested engines pass all specified cases` | Every engine result for every non-`unspecified` corpus case matches the brute-force oracle in both pruning modes (zero divergence cases observed across all engines). | `reports/runs.json`, `reports/corpus.json` |
| K2 | `<2 additional divergences` | Fewer than 2 verified minimized additional divergence candidates beyond the cited issues. | `reports/divergences.json` |
| K3 | `<2 real engines can be executed` | Fewer than 2 real spatial engines execute on the corpus with pinned versions recorded (e.g. installation/execution failure leaves <2 live engines). | `reports/environment.json`, `reports/runs.json` |
| K4 | `>25% of cases semantically ambiguous` | More than 25% of corpus cases (`ambiguous == true`) are tagged semantically ambiguous (e.g. geodesic edge bulge or other spec-open semantics where expected planar answer is not well-defined). | `reports/corpus.json` |

`gate_passed` is true only when S1–S4 all pass and none of K1–K4 is triggered.

## Fixed definitions

- **Independent brute-force oracle**: Python code in `src/wrapprune/oracle.py`
  reads the stored raw WKB for every row, decodes point/linestring/polygon
  geometry analytically (no spatial engine, no metadata bbox), and tests
  intersection with the query rectangle, returning sorted row IDs. Expected row
  IDs are checked into each case specification before any engine runs.
- **Pruning on/off**: for engines with an explicit pruning/statistics setting,
  pruning-on is the default metadata-pruning path and pruning-off disables
  metadata/statistics pushdown (`SET parquet_metadata_cache` etc. per engine,
  pinned settings recorded in `reports/environment.json`). Where an engine has
  no user-visible toggle, the run records `pruning_modes: ["default"]` and
  notes "where supported".
- **Repeat 2/2**: each engine × case × pruning-mode query executed in two
  independent engine invocations (fresh connection/process where feasible);
  row-ID sets must be identical in both. Repeat mismatches are reported, not
  hidden.
- **Sedona bug**: Apache Sedona PR #3561 fixed GeoParquet spatial filter
  pushdown reading only positions 0–3 of a 4/6/8-value `bbox` (taking `zmin`
  as `xmax`; also sorting wrapped antimeridian bounds wrongly). An affected
  pinned version is a release predating the fix (e.g. `apache-sedona 1.9.1`,
  whose latest release 2026-08-05 predates the PR merge 2026-11-19). The seeded
  cases are: (a) a GDAL-written XYZ file whose 6-value metadata bbox triggers
  `zmin`-as-`xmax` file pruning, and (b) a file whose 4-value metadata bbox
  wraps across the antimeridian `[170,-5,-170,5]`.
- **Additional divergence**: a mismatch between engine row IDs and
  oracle row IDs on a non-ambiguous case whose minimized reproducer is not an
  instance of the three cited issues (not Sedona PR #3561 6/8-value bbox or
  wrapped-bbox read, not Hardwood NaN column-chunk bounding box, not
  Meziantou 180/-180 row-group statistics). Each candidate is minimized
  deterministically (drop rows, drop columns, shrink metadata/query) and
  verified by rerunning the engine and the oracle. Bounded search: enumerated
  factors recorded in `reports/search.json`; candidate status is explicitly
  "candidate; not maintainer-confirmed" and prior-art search is recorded in
  `reports/prior-art.json`.
- **Semantically ambiguous**: a case whose expected answer under GeoParquet /
  OGC planar semantics is not well-defined (e.g. geodesic edge bulge or
  longitude 180 ≡ -180 across a planar query boundary). Such cases are tagged
  `ambiguous=true` and excluded from pass/fail; they still count in S1 only
  when the oracle answer is defined for the planar interpretation recorded in
  `reports/corpus.json`.

## Post-release (not gated)

- Publishing the package on PyPI, public GitHub repository, v0.1.0 release.
- Reporting candidate fixtures upstream to engine projects.
- Any external adoption, stars, downloads, or maintainer acknowledgement.
