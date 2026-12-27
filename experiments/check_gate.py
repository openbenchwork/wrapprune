#!/usr/bin/env python3
"""Automated gate check for wrapprune.

Reads checked-in reports and corpus/fixture files, recomputes all observations
from real artifacts (and re-runs the independent brute-force oracle over every
corpus/fixture WKB geometry), and writes reports/gate.json.  No observed value
is hardcoded: every count is derived from the checked-in evidence on disk.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
from pathlib import Path

import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from wrapprune.oracle import (  # noqa: E402
    expected_contains_point_ids,
    expected_ids,
)

CITED_ISSUES = {
    "https://github.com/apache/sedona/pull/3561",
    "https://github.com/hardwood-hq/hardwood/issues/2280",
    "https://github.com/Meziantou/Meziantou.Framework/issues/8198",
}


def _load(path: Path):
    return json.loads(path.read_text())


def _read_ids_wkb(path: Path, geom_col: str):
    tbl = pq.read_table(path)
    ids = [int(v) for v in tbl["id"].to_pylist()]
    wkbs = []
    for raw in tbl[geom_col].to_pylist():
        wkbs.append(None if raw is None else bytes(raw))
    return ids, wkbs


def _oracle_for_query(ids, wkbs, query):
    if query["kind"] == "intersects_box":
        return expected_ids(ids, wkbs, tuple(query["box"]))
    if query["kind"] == "contains_point":
        return expected_contains_point_ids(ids, wkbs, tuple(query["point"]))
    raise ValueError(f"unknown query kind {query['kind']}")


def check_s1(corpus: dict) -> dict:
    files = corpus.get("files", [])
    cases = corpus.get("cases", [])
    files_with_cases = []
    oracle_checked = 0
    oracle_mismatches = []
    metadata_ok = 0
    category_files = {}
    category_cases = {}
    for f in files:
        path = ROOT / f["file"]
        if not path.exists():
            continue
        try:
            schema = pq.read_schema(path)
            meta = schema.metadata or {}
            geo = json.loads(meta.get(b"geo", b"{}"))
            if (
                isinstance(geo, dict)
                and "version" in geo
                and "primary_column" in geo
                and "columns" in geo
                and f["geometry_column"] in geo["columns"]
            ):
                metadata_ok += 1
            ids, wkbs = _read_ids_wkb(path, f["geometry_column"])
        except Exception:
            continue
        f_cases = [c for c in cases if c["file"] == f["file"]]
        if not f_cases:
            continue
        files_with_cases.append(f["file"])
        category_files[f["category"]] = category_files.get(f["category"], 0) + 1
        for c in f_cases:
            category_cases[c["category"]] = category_cases.get(c["category"], 0) + 1
            got = _oracle_for_query(ids, wkbs, {"kind": c["query_kind"], "box": c["query_bbox"]})
            oracle_checked += 1
            if sorted(got) != sorted(c["expected_row_ids"]):
                oracle_mismatches.append(c["case_id"])
    required_cats = ["antimeridian", "nan_bounds", "z_bounds"]
    cats_present = {c: category_files.get(c, 0) for c in required_cats}
    passed = (
        len(files_with_cases) >= 50
        and len(cases) >= 50
        and len(oracle_mismatches) == 0
        and oracle_checked == len(cases)
        and metadata_ok == len(files)
        and all(v >= 1 for v in cats_present.values())
    )
    return {
        "id": "S1",
        "description": ">=50 small GeoParquet files with paired spatial queries and independently brute-forced expected row IDs (including antimeridian, NaN, Z bounds).",
        "threshold": "files_with_queries >= 50; categories antimeridian/nan_bounds/z_bounds each >= 1 file; oracle recheck mismatches == 0",
        "observed": {
            "files": len(files),
            "files_with_queries": len(files_with_cases),
            "cases": len(cases),
            "geo_metadata_valid_files": metadata_ok,
            "oracle_rechecked_cases": oracle_checked,
            "oracle_mismatches": len(oracle_mismatches),
            "required_category_file_counts": cats_present,
            "category_file_counts": category_files,
            "category_case_counts": category_cases,
        },
        "passed": bool(passed),
    }


def _corpus_case_map(corpus: dict) -> dict:
    return {c["case_id"]: c for c in corpus["cases"]}


def check_s2(corpus: dict, runs: dict, env: dict) -> dict:
    results = runs.get("results", [])
    cases = _corpus_case_map(corpus)
    engines = {}
    for r in results:
        engines.setdefault(r["engine"], set()).add(r["engine_version"])
    engine_names = sorted(engines)
    errors = []
    toggle_engines = []
    checks = {}
    total_results = len(results)
    repeat_ok = 0
    for name in engine_names:
        engine_results = [r for r in results if r["engine"] == name]
        info = runs.get("engines", {}).get(name, {})
        modes_expected = info.get("pruning_modes", [])
        has_toggle = bool(info.get("supports_pruning_toggle"))
        if has_toggle:
            toggle_engines.append(name)
        actual_pairs = {(r["case_id"], r["pruning_mode"]) for r in engine_results}
        expected_pairs = {(cid, m) for cid in cases for m in modes_expected}
        missing = expected_pairs - actual_pairs
        extra = actual_pairs - expected_pairs
        if missing or extra:
            errors.append(f"{name}: key mismatch missing={len(missing)} extra={len(extra)}")
        if has_toggle and not {"on", "off"}.issubset(set(modes_expected)):
            errors.append(f"{name}: toggle engine lacks on/off modes")
        for r in engine_results:
            case = cases.get(r["case_id"])
            if case is None:
                errors.append(f"{name}: unknown case {r['case_id']}")
                continue
            if sorted(r["expected_row_ids"]) != sorted(case["expected_row_ids"]):
                errors.append(f"{name}/{r['case_id']}: expected ids disagree with corpus")
            if r.get("repeat_matches") and len(r.get("repeats", [])) == 2:
                repeat_ok += 1
        checks[name] = {
            "results": len(engine_results),
            "modes": modes_expected,
            "supports_pruning_toggle": has_toggle,
            "version": sorted(engines[name]),
            "all_repeat_2_of_2": all(
                r.get("repeat_matches") and len(r.get("repeats", [])) == 2
                for r in engine_results
            )
            if engine_results
            else False,
        }
    passed = (
        len(engine_names) >= 2
        and total_results > 0
        and repeat_ok == total_results
        and len(errors) == 0
    )
    return {
        "id": "S2",
        "description": "runs >=2 real engines (e.g., DuckDB spatial, GDAL/OGR, SedonaDB, ClickHouse) with pruning on/off where supported; results repeat 2/2.",
        "threshold": "engines >= 2; pruning on/off for toggle engines; all results repeat 2/2",
        "observed": {
            "engines_executed": engine_names,
            "engine_count": len(engine_names),
            "toggle_engines": toggle_engines,
            "results_total": total_results,
            "results_repeat_2_of_2": repeat_ok,
            "all_results_repeat_2_of_2": total_results > 0 and repeat_ok == total_results,
            "consistency_errors": errors,
            "engines": checks,
        },
        "passed": bool(passed),
    }


def check_s3(corpus: dict, runs: dict, sedona_report: dict) -> dict:
    cases = _corpus_case_map(corpus)
    spark_info = runs.get("engines", {}).get("spark_sedona", {})
    version = spark_info.get("version") or ""
    spark_results = [r for r in runs.get("results", []) if r["engine"] == "spark_sedona"]
    by = {}
    for r in spark_results:
        by.setdefault(r["case_id"], {})[r["pruning_mode"]] = r
    reproduced = []
    both_categories = set()
    for cid, modes in sorted(by.items()):
        case = cases.get(cid)
        if not case or case["category"] not in ("z_bounds", "antimeridian"):
            continue
        on = modes.get("on")
        off = modes.get("off")
        if not on or not off:
            continue
        on_wrong = not on["matches_oracle"]
        off_right = off["matches_oracle"]
        if on_wrong and off_right:
            reproduced.append(cid)
            both_categories.add(case["category"])
    affected_pinned = "apache-sedona 1.9.1" in version
    report_consistent = (
        bool(sedona_report.get("reproduced")) == (len(reproduced) >= 1)
        and sedona_report.get("reproduced_count") == len(reproduced)
        and sedona_report.get("pinned_version") == spark_info.get("version")
    )
    passed = affected_pinned and len(reproduced) >= 1 and report_consistent
    return {
        "id": "S3",
        "description": "reproduces the cited Sedona bug on an affected pinned version.",
        "threshold": "affected pinned Apache Sedona (apache-sedona 1.9.1, pre-PR #3561 merge); >=1 seeded z_bounds/antimeridian case wrong with pushdown on and correct with pushdown off",
        "observed": {
            "affected_pinned_version": affected_pinned,
            "spark_sedona_version": spark_info.get("version"),
            "reproduced_count": len(reproduced),
            "reproduced_cases_sample": reproduced[:10],
            "reproduced_categories": sorted(both_categories),
            "sedona_report_consistent": report_consistent,
            "reported_reproduced_count": sedona_report.get("reproduced_count"),
            "reported_categories": sedona_report.get("reproduced_by_category"),
        },
        "passed": bool(passed),
    }


def check_s4(corpus: dict, divergences: dict, search: dict, prior_art: dict) -> dict:
    candidates = divergences.get("candidates", [])
    verified = []
    errors = []
    prior_ids = {c.get("candidate_id") for c in prior_art.get("candidates", [])}
    for cand in candidates:
        cid = cand.get("id")
        fix_dir = ROOT / cand.get("fixture_dir", "")
        fixture_path = fix_dir / "fixture.json"
        expected_path = fix_dir / "expected.json"
        if not fixture_path.exists() or not expected_path.exists():
            errors.append(f"{cid}: missing fixture.json/expected.json")
            continue
        fixture = _load(fixture_path)
        expected_doc = _load(expected_path)
        files = [ROOT / f for f in fixture.get("files", [])]
        if not files or any(not f.exists() for f in files):
            errors.append(f"{cid}: missing fixture parquet")
            continue
        # Verify hashes from report
        sha_ok = True
        size_sum = 0
        for fm in cand.get("files", []):
            fp = ROOT / fm["path"]
            if not fp.exists():
                sha_ok = False
                break
            raw = fp.read_bytes()
            size_sum += len(raw)
            if hashlib.sha256(raw).hexdigest() != fm["sha256"] or len(raw) != fm["size_bytes"]:
                sha_ok = False
        if not sha_ok:
            errors.append(f"{cid}: fixture bytes changed vs candidate report")
        # Recompute oracle expected IDs from raw WKB across fixture files.
        ids, wkbs = [], []
        for f in files:
            fi, fw = _read_ids_wkb(f, fixture["geometry_column"])
            ids.extend(fi)
            wkbs.extend(fw)
        oracle_expected = _oracle_for_query(ids, wkbs, fixture["query"])
        expected_ok = (
            sorted(oracle_expected) == sorted(fixture["expected_row_ids"])
            and sorted(oracle_expected) == sorted(cand["expected_row_ids"])
            and sorted(oracle_expected) == sorted(expected_doc["expected_row_ids"])
        )
        obs_on = fixture["observed_pruning_on"]
        obs_off = fixture["observed_pruning_off"]
        mismatch_on = not (
            obs_on.get("status") == "ok"
            and sorted(obs_on.get("row_ids", [])) == sorted(oracle_expected)
        )
        match_off = (
            obs_off.get("status") == "ok"
            and sorted(obs_off.get("row_ids", [])) == sorted(oracle_expected)
        )
        reps = fixture.get("repeats", [])
        repeat_ok = (
            len(reps) == 2
            and reps[0]["on"] == obs_on
            and reps[1]["on"] == obs_on
            and reps[0]["off"] == obs_off
            and reps[1]["off"] == obs_off
        )
        not_cited = (
            cand.get("cited_issue") is False
            and cand.get("upstream_issue") not in CITED_ISSUES
            and fixture.get("cited_issue") is False
        )
        minimized = bool(cand.get("minimized")) and bool(fixture.get("minimized"))
        prior_ok = cid in prior_ids
        ok = (
            expected_ok
            and mismatch_on
            and match_off
            and repeat_ok
            and not_cited
            and minimized
            and prior_ok
            and size_sum == cand.get("fixture_size_bytes")
        )
        if not ok:
            errors.append(
                f"{cid}: expected_ok={expected_ok} mismatch_on={mismatch_on} match_off={match_off} repeat_ok={repeat_ok} not_cited={not_cited} minimized={minimized} prior_ok={prior_ok}"
            )
        else:
            verified.append(cid)
    passed = len(verified) >= 2 and len(errors) == 0
    return {
        "id": "S4",
        "description": "finds >=2 additional divergence cases beyond cited issues, each minimized and verified against the brute-force oracle and checked in as expected-answer fixtures (candidates, bounded search).",
        "threshold": ">=2 verified minimized candidates, not cited issues, oracle-verified, engine mismatch with pruning on and oracle match with pruning off, repeat 2/2",
        "observed": {
            "verified_candidates": len(verified),
            "candidate_ids": verified,
            "candidates_reported": len(candidates),
            "oracle_and_checks_errors": errors,
            "bounded_search_attempts": search.get("total_attempts"),
            "bounded_search_controls": len(search.get("controls", [])),
            "prior_art_entries": len(prior_art.get("candidates", [])),
        },
        "passed": bool(passed),
    }


def compute_gate() -> dict:
    corpus = _load(ROOT / "reports" / "corpus.json")
    runs = _load(ROOT / "reports" / "runs.json")
    env = _load(ROOT / "reports" / "environment.json")
    sedona = _load(ROOT / "reports" / "sedona_repro.json")
    divergences = _load(ROOT / "reports" / "divergences.json")
    search = _load(ROOT / "reports" / "search.json")
    prior_art = _load(ROOT / "reports" / "prior-art.json")

    s1 = check_s1(corpus)
    s2 = check_s2(corpus, runs, env)
    s3 = check_s3(corpus, runs, sedona)
    s4 = check_s4(corpus, divergences, search, prior_art)
    criteria = [s1, s2, s3, s4]

    # Kill criteria (observed from the same evidence)
    non_ambig = [c for c in corpus["cases"] if not c["ambiguous"]]
    non_ambig_ids = {c["case_id"] for c in non_ambig}
    divergence_results = [
        r
        for r in runs.get("results", [])
        if r["case_id"] in non_ambig_ids and not r["matches_oracle"]
    ]
    engine_count = s2["observed"]["engine_count"]
    k1_observed = {
        "engine_count": engine_count,
        "non_ambiguous_cases": len(non_ambig),
        "divergence_results": len(divergence_results),
        "all_tested_engines_pass_all_specified_cases": (
            engine_count > 0 and len(divergence_results) == 0
        ),
    }
    k2_observed = {
        "verified_additional_candidates": len(s4["observed"]["candidate_ids"]),
        "threshold_minimum": 2,
    }
    k3_observed = {"executed_real_engines": engine_count, "threshold_minimum": 2}
    n_cases = len(corpus["cases"])
    n_ambig = sum(1 for c in corpus["cases"] if c["ambiguous"])
    frac = (n_ambig / n_cases) if n_cases else 0.0
    k4_observed = {
        "ambiguous_cases": n_ambig,
        "total_cases": n_cases,
        "ambiguous_fraction": frac,
        "threshold_max_fraction": 0.25,
    }
    kill_criteria = [
        {
            "id": "K1",
            "description": "all tested engines pass all specified cases",
            "observed": k1_observed,
            "triggered": bool(k1_observed["all_tested_engines_pass_all_specified_cases"]),
        },
        {
            "id": "K2",
            "description": "<2 additional divergences",
            "observed": k2_observed,
            "triggered": bool(k2_observed["verified_additional_candidates"] < 2),
        },
        {
            "id": "K3",
            "description": "<2 real engines can be executed",
            "observed": k3_observed,
            "triggered": bool(k3_observed["executed_real_engines"] < 2),
        },
        {
            "id": "K4",
            "description": ">25% of cases semantically ambiguous",
            "observed": k4_observed,
            "triggered": bool(frac > 0.25),
        },
    ]
    all_success_passed = all(c["passed"] for c in criteria)
    kill_triggered = any(k["triggered"] for k in kill_criteria)
    return {
        "project": "wrapprune",
        "criteria": criteria,
        "kill_criteria": kill_criteria,
        "all_success_passed": bool(all_success_passed),
        "kill_triggered": bool(kill_triggered),
        "gate_passed": bool(all_success_passed and not kill_triggered),
    }


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--verify-fresh", action="store_true")
    args = ap.parse_args()
    gate = compute_gate()
    out_path = ROOT / "reports" / "gate.json"
    text = json.dumps(gate, indent=2, sort_keys=True) + "\n"
    if args.verify_fresh:
        if not out_path.exists():
            print("reports/gate.json missing", file=sys.stderr)
            return 1
        current = out_path.read_text()
        if current != text:
            print("reports/gate.json is stale; rerun experiments/check_gate.py", file=sys.stderr)
            return 1
        print("reports/gate.json is fresh; gate_passed =", gate["gate_passed"])
        return 0 if gate["gate_passed"] else 1
    out_path.write_text(text)
    print(json.dumps({c["id"]: c["passed"] for c in gate["criteria"]}, indent=2))
    print("kill_triggered =", gate["kill_triggered"], "gate_passed =", gate["gate_passed"])
    return 0 if gate["gate_passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
