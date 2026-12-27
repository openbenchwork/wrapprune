"""Isolated Spark Sedona worker process for one repeat of the corpus."""

from __future__ import annotations

import json
import sys
from pathlib import Path

from wrapprune.engines import box_polygon_wkt


def main() -> int:
    cases_path, out_path = sys.argv[1], sys.argv[2]
    corpus_cases = json.load(open(cases_path))
    root = Path(__file__).resolve().parents[3]
    from pyspark.sql import SparkSession
    from sedona.spark import SedonaContext

    spark = (
        SparkSession.builder.master("local[1]")
        .appName("wrapprune-spark-worker")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.memory", "1500m")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.local.dir", str(root / ".runtime" / "spark-tmp"))
        .config("spark.jars.ivy", str(root / ".runtime" / "ivy2"))
        .config(
            "spark.jars.packages",
            "org.apache.sedona:sedona-spark-shaded-4.1_2.13:1.9.1,"
            "org.datasyslab:geotools-wrapper:1.9.1-33.5",
        )
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .config(
            "spark.kryo.registrator",
            "org.apache.sedona.core.serde.SedonaKryoRegistrator",
        )
        .config("spark.ui.port", "0")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    spark = SedonaContext.create(spark)

    # Register each file once. Views are lazy logical plans over files.
    views: dict[str, str] = {}
    load_errors: dict[str, str] = {}
    file_index = 0
    for case in corpus_cases:
        fpath = case["abs_file"]
        if fpath in views or fpath in load_errors:
            continue
        file_index += 1
        view = f"wr_{file_index}"
        try:
            df = spark.read.format("geoparquet").load(fpath)
            df.createOrReplaceTempView(view)
            views[fpath] = view
        except Exception as exc:
            load_errors[fpath] = f"{type(exc).__name__}: {str(exc)[:500]}"

    results = []
    for mode in ["on", "off"]:
        spark.conf.set(
            "spark.sedona.geoparquet.spatialFilterPushDown",
            "true" if mode == "on" else "false",
        )
        for case in corpus_cases:
            if case["abs_file"] in load_errors:
                results.append(
                    {
                        "case_id": case["case_id"],
                        "mode": mode,
                        "status": "error",
                        "observed_row_ids": [],
                        "error": "load error " + load_errors[case["abs_file"]],
                    }
                )
                continue
            view = views[case["abs_file"]]
            poly = box_polygon_wkt(case["query_bbox"])
            col = case["geometry_column"]
            sql = (
                f"SELECT id FROM {view} WHERE ST_Intersects({col}, "
                f"ST_GeomFromText('{poly}')) ORDER BY id"
            )
            try:
                rows = spark.sql(sql).collect()
                results.append(
                    {
                        "case_id": case["case_id"],
                        "mode": mode,
                        "status": "ok",
                        "observed_row_ids": sorted(int(r[0]) for r in rows),
                        "error": None,
                    }
                )
            except Exception as exc:
                results.append(
                    {
                        "case_id": case["case_id"],
                        "mode": mode,
                        "status": "error",
                        "observed_row_ids": [],
                        "error": f"{type(exc).__name__}: {str(exc)[:500]}",
                    }
                )
    spark.stop()
    with open(out_path, "w") as fh:
        json.dump(results, fh)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
