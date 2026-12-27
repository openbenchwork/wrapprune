"""Live tests against real pinned engines.

Marked ``live`` because they invoke real spatial engines (DuckDB spatial,
SedonaDB, GDAL/OGR and Spark Sedona).  CI runs them on ubuntu-latest with the
pinned stack installed; they are skipped only in environments lacking a
runtime binary/module.
"""

from __future__ import annotations

import json

import pytest

from wrapprune.engines import (
    duckdb_engine,
    gdal_engine,
    project_root,
    sedonadb_engine,
    spark_engine,
)
from wrapprune.search import probe_sedonadb

ROOT = project_root()


def _subset_corpus():
    corpus = json.loads((ROOT / "reports" / "corpus.json").read_text())
    first_by_cat = {}
    for c in corpus["cases"]:
        first_by_cat.setdefault(c["category"], []).append(c)
    cases = []
    for cat in ("baseline_xy", "antimeridian", "nan_bounds", "z_bounds"):
        cases.extend(first_by_cat[cat][:1])
    return {"cases": cases}


@pytest.mark.live
def test_live_duckdb_subset_oracle_and_pruning_modes():
    corpus = _subset_corpus()
    records, meta = duckdb_engine.run_corpus(corpus, repeats=1)
    assert meta["version"] == "2.0.1"
    seen = {}
    for r in records:
        seen.setdefault(r["case_id"], set()).add(r["pruning_mode"])
        case = next(c for c in corpus["cases"] if c["case_id"] == r["case_id"])
        assert r["status"] == "ok", r["error"]
        assert sorted(r["observed_row_ids"]) == sorted(case["expected_row_ids"])
    assert all(modes == {"on", "off"} for modes in seen.values())
    assert len(seen) == len(corpus["cases"])


@pytest.mark.live
def test_live_sedonadb_subset_oracle_and_pruning_modes():
    corpus = _subset_corpus()
    records, meta = sedonadb_engine.run_corpus(corpus, repeats=1)
    assert meta["version"] == "0.5.0"
    seen = {}
    for r in records:
        seen.setdefault(r["case_id"], set()).add(r["pruning_mode"])
        case = next(c for c in corpus["cases"] if c["case_id"] == r["case_id"])
        assert r["status"] == "ok", r["error"]
        assert sorted(r["observed_row_ids"]) == sorted(case["expected_row_ids"])
    assert all(modes == {"on", "off"} for modes in seen.values())
    assert len(seen) == len(corpus["cases"])


@pytest.mark.live
def test_live_sedonadb_divergence_fixtures_reproduce():
    div = json.loads((ROOT / "reports" / "divergences.json").read_text())
    assert len(div["candidates"]) >= 2
    for cand in div["candidates"]:
        fixture = json.loads((ROOT / cand["fixture_dir"] / "fixture.json").read_text())
        files = [ROOT / f for f in fixture["files"]]
        read_dir = fixture.get("dataset_directory") is not None
        on = probe_sedonadb(
            files=files, sql=fixture["sql"], pruning="on", read_directory=read_dir
        )
        off = probe_sedonadb(
            files=files, sql=fixture["sql"], pruning="off", read_directory=read_dir
        )
        expected = sorted(fixture["expected_row_ids"])
        assert not (on["status"] == "ok" and sorted(on["row_ids"]) == expected)
        assert off["status"] == "ok" and sorted(off["row_ids"]) == expected


@pytest.mark.live
def test_live_gdal_subset_oracle():
    info = gdal_engine.info()
    if not info.get("available"):
        pytest.skip("GDAL runtime unavailable: " + str(info.get("error")))
    corpus = _subset_corpus()
    records, meta = gdal_engine.run_corpus(corpus, repeats=1)
    assert meta["version"] == "3.12.4"
    assert len(records) == len(corpus["cases"])
    for r in records:
        case = next(c for c in corpus["cases"] if c["case_id"] == r["case_id"])
        assert r["status"] == "ok", r["error"]
        assert sorted(r["observed_row_ids"]) == sorted(case["expected_row_ids"])


@pytest.mark.live
def test_live_spark_sedona_reproduces_cited_bug_on_subset():
    info = spark_engine.info()
    if not info.get("available"):
        pytest.skip("Spark Sedona unavailable: " + str(info.get("error")))
    full = json.loads((ROOT / "reports" / "corpus.json").read_text())
    cases = [
        c
        for c in full["cases"]
        if c["case_id"] in ("z_bounds_00_q2", "antimeridian_01_q1")
    ]
    records, meta = spark_engine.run_corpus({"cases": cases}, repeats=1)
    assert "apache-sedona 1.9.1" in meta["version"]
    by = {(r["case_id"], r["pruning_mode"]): r for r in records}
    for c in cases:
        expected = sorted(c["expected_row_ids"])
        on = by[(c["case_id"], "on")]
        off = by[(c["case_id"], "off")]
        assert on["status"] == "ok", on["error"]
        assert off["status"] == "ok", off["error"]
        assert sorted(on["observed_row_ids"]) != expected, c["case_id"]
        assert sorted(off["observed_row_ids"]) == expected, c["case_id"]
