import json

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from wrapprune.corpus import generate_corpus
from wrapprune.parquet_patch import ParseError, patch_geospatial_statistics
from wrapprune.wkb import encode_wkb, point


def _tiny_geo(path):
    import geoarrow.pyarrow as ga

    arr = ga.wkb().wrap_array(pa.array([encode_wkb(point(1, 1))], pa.binary()))
    tbl = pa.table({"id": pa.array([1], pa.int32()), "geometry": arr})
    geo = {
        "version": "1.1.0",
        "primary_column": "geometry",
        "columns": {"geometry": {"encoding": "WKB", "geometry_types": ["Point"]}},
    }
    tbl = tbl.replace_schema_metadata({b"geo": json.dumps(geo).encode()})
    pq.write_table(tbl, path)


def test_patch_geospatial_statistics_sets_nan(tmp_path):
    src = tmp_path / "src.parquet"
    dst = tmp_path / "dst.parquet"
    _tiny_geo(src)
    res = patch_geospatial_statistics(
        str(src), str(dst), 0, bbox_updates={"xmin": None, "xmax": None}
    )
    assert res["path_in_schema"] == ["geometry"]
    stats = pq.ParquetFile(dst).metadata.row_group(0).column(1).geo_statistics
    d = stats.to_dict()
    # pyarrow surfaces NaN geospatial statistics bounds as None
    assert d["xmin"] is None and d["xmax"] is None
    assert d["ymin"] == 1.0 and d["ymax"] == 1.0


def test_patch_geospatial_statistics_requires_geo_stats(tmp_path):
    path = tmp_path / "plain.parquet"
    tbl = pa.table({"id": pa.array([1], pa.int32()), "geometry": pa.array([b"x"])})
    pq.write_table(tbl, path)
    with pytest.raises(ParseError):
        patch_geospatial_statistics(str(path), str(path), 0, bbox_updates={"xmin": 0.0})


def test_corpus_generation_is_deterministic(tmp_path):
    out1 = tmp_path / "c1"
    out2 = tmp_path / "c2"
    r1 = generate_corpus(out1, tmp_path / "r1")
    r2 = generate_corpus(out2, tmp_path / "r2")
    assert r1["n_files"] == r2["n_files"] >= 50
    assert r1["n_cases"] == r2["n_cases"]
    assert {f["stem"]: f["sha256"] for f in r1["files"]} == {
        f["stem"]: f["sha256"] for f in r2["files"]
    }
    assert r1["n_ambiguous_cases"] == 0


def test_corpus_has_required_categories_and_oracle_answers():
    from wrapprune.engines import project_root
    from wrapprune.oracle import expected_ids

    root = project_root()
    corpus = json.loads((root / "reports" / "corpus.json").read_text())
    assert corpus["n_files"] >= 50
    assert corpus["n_cases"] >= 50
    cats = corpus["categories"]
    for required in ("antimeridian", "nan_bounds", "z_bounds"):
        assert cats[required]["files"] >= 1
        assert cats[required]["cases"] >= 1
    for f in corpus["files"]:
        path = root / f["file"]
        assert path.exists()
        tbl = pq.read_table(path)
        col = f["geometry_column"]
        wkbs = [None if v is None else bytes(v) for v in tbl[col].to_pylist()]
        ids = [int(v) for v in tbl["id"].to_pylist()]
        f_cases = [c for c in corpus["cases"] if c["file"] == f["file"]]
        assert f_cases
        for c in f_cases:
            got = expected_ids(ids, wkbs, tuple(c["query_bbox"]))
            assert got == c["expected_row_ids"], c["case_id"]
            assert not c["ambiguous"]


def test_corpus_oracle_matches_shapely():
    import json

    import shapely
    from shapely.geometry import box

    from wrapprune.engines import project_root

    root = project_root()
    corpus = json.loads((root / "reports" / "corpus.json").read_text())
    for f in corpus["files"]:
        tbl = pq.read_table(root / f["file"])
        geoms = shapely.from_wkb(
            [None if v is None else bytes(v) for v in tbl[f["geometry_column"]].to_pylist()]
        )
        ids = [int(v) for v in tbl["id"].to_pylist()]
        for c in [c for c in corpus["cases"] if c["file"] == f["file"]]:
            q = box(*c["query_bbox"])
            exp = [rid for rid, g in zip(ids, geoms, strict=True) if g is not None and g.intersects(q)]
            assert sorted(exp) == c["expected_row_ids"], c["case_id"]
