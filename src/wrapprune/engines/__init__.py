"""Engine runners for the wrapprune corpus."""

from __future__ import annotations

from pathlib import Path


def project_root() -> Path:
    return Path(__file__).resolve().parents[3]


def box_polygon_wkt(box: list[float] | tuple[float, float, float, float]) -> str:
    xmin, ymin, xmax, ymax = box
    return (
        f"POLYGON(({xmin} {ymin},{xmax} {ymin},{xmax} {ymax},"
        f"{xmin} {ymax},{xmin} {ymin}))"
    )
