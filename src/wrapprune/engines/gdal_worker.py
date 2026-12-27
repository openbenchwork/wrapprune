"""Standalone OGR/GDAL reader executed with the conda GDAL Python."""

from __future__ import annotations

import json
import sys
import warnings

warnings.filterwarnings("ignore")


def main() -> int:
    cases_path, out_path = sys.argv[1], sys.argv[2]
    cases = json.load(open(cases_path))
    from osgeo import ogr

    results = []
    for case in cases:
        try:
            ds = ogr.Open(case["abs_file"])
            if ds is None:
                raise RuntimeError("ogr.Open returned None")
            lyr = ds.GetLayer(0)
            lyr.SetSpatialFilterRect(*[float(v) for v in case["query_bbox"]])
            ids = []
            for feat in lyr:
                ids.append(int(feat.GetField("id")))
            results.append(
                {
                    "case_id": case["case_id"],
                    "status": "ok",
                    "observed_row_ids": sorted(ids),
                    "error": None,
                }
            )
            ds = None
        except BaseException as exc:
            results.append(
                {
                    "case_id": case["case_id"],
                    "status": "error",
                    "observed_row_ids": [],
                    "error": f"{type(exc).__name__}: {str(exc)[:500]}",
                }
            )
    with open(out_path, "w") as fh:
        json.dump(results, fh)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
