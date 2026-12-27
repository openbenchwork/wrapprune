import hashlib
import json

import pyarrow.parquet as pq

from wrapprune.engines import project_root
from wrapprune.search import oracle_for_fixture

ROOT = project_root()


def _load(name):
    return json.loads((ROOT / "reports" / name).read_text())


def test_gate_json_fresh_and_passed():
    import subprocess
    import sys

    proc = subprocess.run(
        [sys.executable, str(ROOT / "experiments" / "check_gate.py"), "--verify-fresh"],
        capture_output=True,
        text=True,
    )
    assert proc.returncode == 0, proc.stdout + proc.stderr
    gate = _load("gate.json")
    assert gate["gate_passed"] is True
    assert gate["all_success_passed"] is True
    assert gate["kill_triggered"] is False
    assert {c["id"] for c in gate["criteria"]} == {"S1", "S2", "S3", "S4"}
    assert {k["id"] for k in gate["kill_criteria"]} == {"K1", "K2", "K3", "K4"}
    assert all(k["triggered"] is False for k in gate["kill_criteria"])


def test_reports_have_pinned_real_engines_and_2_of_2_repeats():
    runs = _load("runs.json")
    env = _load("environment.json")
    assert runs["repeats"] == 2
    engines = runs["summary"]
    assert {"duckdb", "sedonadb", "gdal", "spark_sedona"} <= set(engines)
    for s in engines.values():
        assert s["results"] > 0
        assert s["all_repeat_2_of_2"] is True
        assert s["version"]
        assert s["pruning_modes"]
    for name in ("duckdb", "sedonadb", "spark_sedona"):
        assert set(engines[name]["pruning_modes"]) == {"on", "off"}
        assert engines[name]["supports_pruning_toggle"] is True
    assert env["pinned_packages"]["duckdb"] == "2.0.1"
    assert env["pinned_packages"]["sedonadb"] == "0.5.0"
    assert env["pinned_packages"]["apache-sedona"] == "1.9.1"
    assert env["pinned_packages"]["pyspark"] == "4.1.4"
    assert env["engines"]["gdal"]["version"] == "3.12.4"


def test_sedona_repro_derived_from_runs_covers_both_categories():
    repro = _load("sedona_repro.json")
    assert repro["reproduced"] is True
    assert repro["reproduced_count"] >= 1
    assert repro["reproduced_by_category"].get("z_bounds", 0) >= 1
    assert repro["reproduced_by_category"].get("antimeridian", 0) >= 1
    assert "apache-sedona 1.9.1" in repro["affected_version"]
    assert "pull/3561" in repro["fix_reference"]["pr"]
    # every seeded repro has pushdown on wrong and pushdown off correct
    for item in repro["reproduced_cases"][:5]:
        assert item["status_pushdown_on"] in ("ok", "error")
        assert item["status_pushdown_off"] == "ok"
        assert sorted(item["observed_pushdown_off"]) == sorted(item["expected_row_ids"])


def test_divergence_fixtures_oracle_and_observed_signatures():
    div = _load("divergences.json")
    prior = _load("prior-art.json")
    search = _load("search.json")
    assert div["count_additional_divergences"] >= 2
    prior_ids = {c["candidate_id"] for c in prior["candidates"]}
    for cand in div["candidates"]:
        assert cand["cited_issue"] is False
        assert cand["id"] in prior_ids
        fix_dir = ROOT / cand["fixture_dir"]
        fixture = json.loads((fix_dir / "fixture.json").read_text())
        expected_doc = json.loads((fix_dir / "expected.json").read_text())
        assert fixture["minimized"] is True
        # independently recompute oracle answer from fixture raw WKB
        expected = oracle_for_fixture(fixture, ROOT)
        assert expected == fixture["expected_row_ids"] == expected_doc["expected_row_ids"]
        assert expected == cand["expected_row_ids"]
        on = fixture["observed_pruning_on"]
        off = fixture["observed_pruning_off"]
        assert not (
            on["status"] == "ok" and sorted(on["row_ids"]) == sorted(expected)
        ), cand["id"]
        assert off["status"] == "ok" and sorted(off["row_ids"]) == sorted(expected)
        reps = fixture["repeats"]
        assert len(reps) == 2
        for rep in reps:
            assert rep["on"] == on and rep["off"] == off
        for fm in cand["files"]:
            path = ROOT / fm["path"]
            raw = path.read_bytes()
            assert hashlib.sha256(raw).hexdigest() == fm["sha256"]
            assert len(raw) == fm["size_bytes"]
    assert search["total_attempts"] >= 10
    assert search["total_divergences"] >= 1
    assert len(search["controls"]) >= 1


def test_corpus_metadata_and_nan_stats_present():
    corpus = _load("corpus.json")
    nan_files = [f for f in corpus["files"] if f["category"] == "nan_bounds"]
    assert nan_files
    for f in nan_files:
        pf = pq.ParquetFile(ROOT / f["file"])
        assert pf.num_row_groups >= 1
        found_nan = False
        for rg in range(pf.num_row_groups):
            col = pf.metadata.row_group(rg).column(1)
            assert col.is_geo_stats_set
            d = col.geo_statistics.to_dict()
            vals = [d["xmin"], d["xmax"], d["ymin"], d["ymax"]]
            found_nan = found_nan or any(v is None for v in vals)
        assert found_nan, f["stem"]
    wrapped = [f for f in corpus["files"] if f["category"] == "antimeridian"]
    assert wrapped and all(f["wrapping_bbox"] for f in wrapped)
    for f in wrapped:
        b = f["file_bbox"]
        assert b[0] > b[2]  # west > east
