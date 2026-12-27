"""Independent brute-force oracle for planar rectangle intersection queries.

This module imports only the Python standard library and :mod:`wrapprune.wkb`.
It never calls a spatial engine and never reads GeoParquet metadata bounding
boxes: expected row IDs come solely from decoding each row's raw WKB geometry
and testing intersection with the query rectangle under planar (OGC) semantics.
"""

from __future__ import annotations

from wrapprune.wkb import Geometry, decode_wkb


def _in_box(x: float, y: float, box: tuple[float, float, float, float]) -> bool:
    xmin, ymin, xmax, ymax = box
    return xmin <= x <= xmax and ymin <= y <= ymax


def _orient(a, b, c) -> float:
    return (b[0] - a[0]) * (c[1] - a[1]) - (b[1] - a[1]) * (c[0] - a[0])


def _on_segment(a, b, p) -> bool:
    return (
        min(a[0], b[0]) <= p[0] <= max(a[0], b[0])
        and min(a[1], b[1]) <= p[1] <= max(a[1], b[1])
    )


def segments_intersect(a, b, c, d) -> bool:
    """Closed-segment intersection test (inclusive endpoints)."""
    o1 = _orient(a, b, c)
    o2 = _orient(a, b, d)
    o3 = _orient(c, d, a)
    o4 = _orient(c, d, b)
    if ((o1 > 0 and o2 < 0) or (o1 < 0 and o2 > 0)) and (
        (o3 > 0 and o4 < 0) or (o3 < 0 and o4 > 0)
    ):
        return True
    if o1 == 0 and _on_segment(a, b, c):
        return True
    if o2 == 0 and _on_segment(a, b, d):
        return True
    if o3 == 0 and _on_segment(c, d, a):
        return True
    if o4 == 0 and _on_segment(c, d, b):
        return True
    return False


def _segment_intersects_box(a, b, box) -> bool:
    xmin, ymin, xmax, ymax = box
    # Fast reject / accept on bounding boxes.
    if max(a[0], b[0]) < xmin or min(a[0], b[0]) > xmax:
        return False
    if max(a[1], b[1]) < ymin or min(a[1], b[1]) > ymax:
        return False
    if _in_box(a[0], a[1], box) or _in_box(b[0], b[1], box):
        return True
    corners = [
        (xmin, ymin),
        (xmax, ymin),
        (xmax, ymax),
        (xmin, ymax),
    ]
    edges = [(corners[i], corners[(i + 1) % 4]) for i in range(4)]
    return any(segments_intersect(a, b, c, d) for c, d in edges)


def _point_in_ring(x: float, y: float, ring: list[tuple[float, float]]) -> bool:
    inside = False
    n = len(ring)
    for i in range(n):
        x1, y1 = ring[i]
        x2, y2 = ring[(i + 1) % n]
        # Boundary check.
        if abs(_orient((x1, y1), (x2, y2), (x, y))) < 1e-15 and _on_segment(
            (x1, y1), (x2, y2), (x, y)
        ):
            return True
        if (y1 > y) != (y2 > y):
            x_int = x1 + (y - y1) * (x2 - x1) / (y2 - y1)
            if x < x_int:
                inside = not inside
    return inside


def _polygon_intersects_box(geom: Geometry, box: tuple[float, float, float, float]) -> bool:
    rings = geom.coordinates
    if not rings or not rings[0]:
        return False
    outer = rings[0]
    for x, y in outer:
        if _in_box(x, y, box):
            return True
    xmin, ymin, xmax, ymax = box
    # A query corner inside the polygon (including boundary).
    for corner in [(xmin, ymin), (xmax, ymin), (xmax, ymax), (xmin, ymax)]:
        if _point_in_ring(corner[0], corner[1], outer):
            # Respect holes: if corner is inside a hole, not inside polygon.
            inside_hole = any(
                _point_in_ring(corner[0], corner[1], hole) and not _on_ring(corner, hole)
                for hole in rings[1:]
            )
            if not inside_hole:
                return True
    # Edge intersection with box.
    for ring in rings:
        n = len(ring)
        for i in range(n - 1):
            if _segment_intersects_box(ring[i], ring[i + 1], box):
                return True
    return False


def _on_ring(p, ring) -> bool:
    n = len(ring)
    for i in range(n - 1):
        if abs(_orient(ring[i], ring[i + 1], p)) < 1e-15 and _on_segment(
            ring[i], ring[i + 1], p
        ):
            return True
    return False


def intersects_box(geom: Geometry, box: tuple[float, float, float, float]) -> bool:
    """Planar ST_Intersects(geom, closed axis-aligned query box)."""
    xmin, ymin, xmax, ymax = box
    if xmin > xmax or ymin > ymax:
        return False
    if geom.kind == "Point":
        x, y = geom.coordinates[0][:2]
        return _in_box(x, y, box)
    if geom.kind == "LineString":
        pts = geom.coordinates
        if len(pts) == 1:
            return _in_box(pts[0][0], pts[0][1], box)
        return any(_segment_intersects_box(pts[i], pts[i + 1], box) for i in range(len(pts) - 1))
    if geom.kind == "Polygon":
        return _polygon_intersects_box(geom, box)
    raise ValueError(f"unsupported geometry kind: {geom.kind}")


def expected_ids(
    row_ids: list[int],
    wkb_values: list[bytes | None],
    box: tuple[float, float, float, float],
) -> list[int]:
    """Brute-force expected row IDs for ST_Intersects(geometry, query_box).

    Null WKB rows never intersect.  Z and M coordinates are ignored (the
    predicate and query polygon are 2D).
    """
    out = []
    for row_id, raw in zip(row_ids, wkb_values, strict=True):
        if raw is None:
            continue
        geom = decode_wkb(bytes(raw))
        if intersects_box(geom, box):
            out.append(int(row_id))
    return sorted(out)


def expected_hasz_ids(
    row_ids: list[int], wkb_values: list[bytes | None]
) -> list[int]:
    """Brute-force expected row IDs for ST_HasZ(geometry)."""
    from wrapprune.wkb import has_z_wkb

    return sorted(
        int(row_id)
        for row_id, raw in zip(row_ids, wkb_values, strict=True)
        if raw is not None and has_z_wkb(bytes(raw))
    )


def geometry_contains_point(geom: Geometry, px: float, py: float) -> bool:
    """Planar ST_Contains(geom, POINT(px py)) for point/polygon geometries."""
    if geom.kind == "Point":
        x, y = geom.coordinates[0][:2]
        return x == px and y == py
    if geom.kind == "Polygon":
        rings = geom.coordinates
        if not rings or not _point_in_ring(px, py, rings[0]):
            return False
        # ST_Contains excludes the boundary of the polygon; points on a hole
        # boundary are also not contained.
        if _on_ring((px, py), rings[0]):
            return False
        for hole in rings[1:]:
            if _point_in_ring(px, py, hole):
                return False
        return True
    if geom.kind == "LineString":
        pts = geom.coordinates
        for i in range(len(pts) - 1):
            a, b = pts[i], pts[i + 1]
            if abs(_orient(a, b, (px, py))) < 1e-15 and _on_segment(a, b, (px, py)):
                # A line's interior does not contain its endpoints; for the
                # fixture use only interior points if any.
                if (px, py) not in (a, b):
                    return True
        return False
    return False


def expected_contains_point_ids(
    row_ids: list[int], wkb_values: list[bytes | None], point: tuple[float, float]
) -> list[int]:
    out = []
    for row_id, raw in zip(row_ids, wkb_values, strict=True):
        if raw is None:
            continue
        if geometry_contains_point(decode_wkb(bytes(raw)), point[0], point[1]):
            out.append(int(row_id))
    return sorted(out)
