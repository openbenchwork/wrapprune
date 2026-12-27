"""Tiny, dependency-free ISO WKB encoder/decoder for the corpus geometries.

Only the geometry types used by wrapprune are supported: Point, LineString,
Polygon (2D, Z, M, ZM).  Keeping this self-contained ensures the oracle never
depends on a spatial engine.
"""

from __future__ import annotations

import struct
from dataclasses import dataclass

WKB_POINT = 1
WKB_LINESTRING = 2
WKB_POLYGON = 3

_DIM_OFFSETS = {0: 0, 1: 1000, 2: 2000, 3: 3000}


@dataclass(frozen=True)
class Geometry:
    kind: str  # "Point" | "LineString" | "Polygon"
    has_z: bool
    has_m: bool
    # Point: [(x,y)]; LineString: [(x,y),...]; Polygon: [ring=[(x,y),...], ...]
    # Only XY are retained for the 2D oracle; Z/M are kept in the WKB type only.
    coordinates: object

    @property
    def dims_code(self) -> int:
        return (1000 if self.has_z else 0) + (2000 if self.has_m else 0)

    @property
    def type_name(self) -> str:
        suffix = ""
        if self.has_z and self.has_m:
            suffix = " ZM"
        elif self.has_z:
            suffix = " Z"
        elif self.has_m:
            suffix = " M"
        return f"{self.kind}{suffix}"


def _encode_coords(coords: list[tuple], has_z: bool, has_m: bool) -> bytes:
    out = bytearray()
    for c in coords:
        out += struct.pack("<" + "d" * (2 + int(has_z) + int(has_m)), *[float(v) for v in c])
    return bytes(out)


def encode_wkb(geom: Geometry) -> bytes:
    """Encode a Geometry as ISO WKB (little-endian)."""
    dims = geom.dims_code
    if geom.kind == "Point":
        base = WKB_POINT + dims
        return struct.pack("<BI", 1, base) + _encode_coords(
            geom.coordinates, geom.has_z, geom.has_m
        )
    if geom.kind == "LineString":
        base = WKB_LINESTRING + dims
        coords = geom.coordinates
        return (
            struct.pack("<BII", 1, base, len(coords))
            + _encode_coords(coords, geom.has_z, geom.has_m)
        )
    if geom.kind == "Polygon":
        base = WKB_POLYGON + dims
        rings = geom.coordinates
        body = struct.pack("<BII", 1, base, len(rings))
        for ring in rings:
            body += struct.pack("<I", len(ring)) + _encode_coords(
                ring, geom.has_z, geom.has_m
            )
        return body
    raise ValueError(f"unsupported geometry kind: {geom.kind}")


def decode_wkb(data: bytes) -> Geometry:
    """Decode little-endian ISO WKB into a Geometry (ignores Z/M values)."""
    if not data:
        raise ValueError("empty WKB")
    byte_order = data[0]
    if byte_order != 1:
        raise ValueError("unsupported WKB byte order")
    (raw_type,) = struct.unpack_from("<I", data, 1)
    pos = 5
    dims = raw_type // 1000
    base = raw_type % 1000
    if dims not in (0, 1, 2, 3):
        raise ValueError(f"unsupported WKB type {raw_type}")
    has_z = dims in (1, 3)
    has_m = dims in (2, 3)
    stride = 2 + int(has_z) + int(has_m)

    def read_points(pos: int, n: int):
        pts = []
        for _ in range(n):
            vals = struct.unpack_from("<" + "d" * stride, data, pos)
            pos += 8 * stride
            pts.append(vals)  # keep full tuple for caller to slice XY
        return pts, pos

    if base == WKB_POINT:
        pts, pos = read_points(pos, 1)
        return Geometry("Point", has_z, has_m, [pts[0][:2]])
    if base == WKB_LINESTRING:
        (n,) = struct.unpack_from("<I", data, pos)
        pos += 4
        pts, pos = read_points(pos, n)
        return Geometry("LineString", has_z, has_m, [p[:2] for p in pts])
    if base == WKB_POLYGON:
        (nr,) = struct.unpack_from("<I", data, pos)
        pos += 4
        rings = []
        for _ in range(nr):
            (n,) = struct.unpack_from("<I", data, pos)
            pos += 4
            pts, pos = read_points(pos, n)
            rings.append([p[:2] for p in pts])
        return Geometry("Polygon", has_z, has_m, rings)
    raise ValueError(f"unsupported WKB base type {base}")


def has_z_wkb(data: bytes | None) -> bool:
    """Return True when WKB is non-null and uses Z (XYZ or XYZM)."""
    if data is None:
        return False
    if len(data) < 5:
        return False
    (raw_type,) = struct.unpack_from("<I", data, 1)
    return (raw_type // 1000) in (1, 3)


# Geometry constructors -----------------------------------------------------


def point(x: float, y: float, z: float | None = None, m: float | None = None) -> Geometry:
    coords = (x, y) + ((z,) if z is not None else ()) + ((m,) if m is not None else ())
    return Geometry("Point", z is not None, m is not None, [(x, y, *coords[2:])])


def linestring(coords: list[tuple], z: float | None = None, m: float | None = None) -> Geometry:
    has_z = z is not None
    has_m = m is not None
    full = []
    for x, y in coords:
        c = [x, y]
        if has_z:
            c.append(z)
        if has_m:
            c.append(m)
        full.append(tuple(c))
    return Geometry("LineString", has_z, has_m, full)


def rect(
    xmin: float,
    ymin: float,
    xmax: float,
    ymax: float,
    z: float | None = None,
    m: float | None = None,
) -> Geometry:
    has_z = z is not None
    has_m = m is not None
    ring_xy = [(xmin, ymin), (xmax, ymin), (xmax, ymax), (xmin, ymax), (xmin, ymin)]
    ring = []
    for x, y in ring_xy:
        c = [x, y]
        if has_z:
            c.append(z)
        if has_m:
            c.append(m)
        ring.append(tuple(c))
    return Geometry("Polygon", has_z, has_m, [ring])
