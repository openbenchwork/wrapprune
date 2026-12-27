import pytest

from wrapprune.oracle import (
    expected_contains_point_ids,
    expected_hasz_ids,
    expected_ids,
    geometry_contains_point,
    segments_intersect,
)
from wrapprune.wkb import (
    decode_wkb,
    encode_wkb,
    has_z_wkb,
    linestring,
    point,
    rect,
)


@pytest.mark.parametrize(
    "geom",
    [
        point(1.5, -2.5),
        point(1.0, 2.0, 3.0),
        point(1.0, 2.0, m=4.0),
        point(1.0, 2.0, z=3.0, m=4.0),
        linestring([(0, 0), (1, 1), (2, 0)]),
        rect(0, 0, 2, 3),
    ],
)
def test_wkb_roundtrip_and_type_metadata(geom):
    raw = encode_wkb(geom)
    decoded = decode_wkb(raw)
    assert decoded.kind == geom.kind
    assert decoded.has_z == geom.has_z
    assert decoded.has_m == geom.has_m
    assert decoded.type_name == geom.type_name
    # XY coordinates survive exactly
    if geom.kind == "Point":
        assert decoded.coordinates[0][:2] == geom.coordinates[0][:2]
    elif geom.kind == "Polygon":
        expected = [
            [tuple(p[:2]) for p in ring] for ring in geom.coordinates
        ]
        assert decoded.coordinates == expected
    else:
        assert decoded.coordinates == [tuple(p[:2]) for p in geom.coordinates]


def test_wkb_has_z_and_errors():
    assert has_z_wkb(encode_wkb(point(1, 2, z=3)))
    assert has_z_wkb(encode_wkb(point(1, 2, z=3, m=4)))
    assert not has_z_wkb(encode_wkb(point(1, 2)))
    assert not has_z_wkb(encode_wkb(point(1, 2, m=4)))
    assert not has_z_wkb(None)
    with pytest.raises(ValueError):
        decode_wkb(b"")
    with pytest.raises(ValueError):
        decode_wkb(b"\x00" + b"\x01\x00\x00\x00" + b"\x00" * 16)


def test_oracle_point_intersects_box_inclusive():
    ids = [1, 2, 3]
    wkbs = [encode_wkb(point(0, 0)), encode_wkb(point(1, 1)), encode_wkb(point(2, 2))]
    assert expected_ids(ids, wkbs, (0, 0, 1, 1)) == [1, 2]
    assert expected_ids(ids, wkbs, (1.5, 1.5, 3, 3)) == [3]
    assert expected_ids(ids, wkbs, (5, 5, 6, 6)) == []


def test_oracle_ignores_nulls_and_z_dimension():
    ids = [1, 2, 3]
    wkbs = [None, encode_wkb(point(0.5, 0.5, z=999)), encode_wkb(point(4, 4, z=-50))]
    assert expected_ids(ids, wkbs, (0, 0, 5, 5)) == [2, 3]
    assert expected_hasz_ids(ids, wkbs) == [2, 3]


def test_oracle_linestring_and_polygon_intersection():
    line = encode_wkb(linestring([(0, 0), (2, 2)]))
    far_line = encode_wkb(linestring([(10, 0), (20, 0)]))
    poly = encode_wkb(rect(2, 2, 4, 4))
    # line crosses box at (1,1); far line does not; poly overlaps box corner
    assert expected_ids([1, 2, 3], [line, far_line, poly], (0.5, 0.5, 1.5, 1.5)) == [1]
    assert expected_ids([1, 2, 3], [line, far_line, poly], (3.5, 3.5, 5, 5)) == [3]
    assert segments_intersect((0, 0), (1, 1), (0, 1), (1, 0))


def test_oracle_contains_point_boundary_and_interior():
    assert geometry_contains_point(point(1, 2), 1, 2)
    assert not geometry_contains_point(point(1, 2), 2, 2)
    assert geometry_contains_point(rect(0, 0, 2, 2), 1, 1)
    # boundary is not contained by polygon under ST_Contains
    assert not geometry_contains_point(rect(0, 0, 2, 2), 0, 1)
    ids = [1, 2]
    wkbs = [encode_wkb(point(179, 0)), encode_wkb(point(0, 0))]
    assert expected_contains_point_ids(ids, wkbs, (179, 0)) == [1]
    assert expected_contains_point_ids(ids, wkbs, (0, 0)) == [2]
