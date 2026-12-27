"""Minimal Parquet footer patcher for GeospatialStatistics bounds.

Only used to build corpus files with pathological metadata bounds (NaN / wrapped
column-chunk geospatial statistics).  It parses the Thrift compact-protocol
footer into spans, mutates existing DOUBLE fields in place, and rewrites the
footer with identical length so data page offsets stay valid.
"""

from __future__ import annotations

import struct
from dataclasses import dataclass, field

# Compact protocol type ids
T_TRUE = 1
T_FALSE = 2
T_BYTE = 3
T_I16 = 4
T_I32 = 5
T_I64 = 6
T_DOUBLE = 7
T_BINARY = 8
T_LIST = 9
T_SET = 10
T_MAP = 11
T_STRUCT = 12


class ParseError(Exception):
    pass


@dataclass
class Field:
    fid: int
    ftype: int
    value: object
    start: int = 0
    end: int = 0


@dataclass
class Struct:
    fields: list[Field] = field(default_factory=list)

    def get(self, fid: int):
        for f in self.fields:
            if f.fid == fid:
                return f.value
        return None

    def get_field(self, fid: int):
        for f in self.fields:
            if f.fid == fid:
                return f
        return None


class CompactReader:
    def __init__(self, data: bytes, pos: int = 0):
        self.data = data
        self.pos = pos

    def byte(self) -> int:
        if self.pos >= len(self.data):
            raise ParseError("unexpected eof")
        b = self.data[self.pos]
        self.pos += 1
        return b

    def varint(self) -> int:
        shift = 0
        out = 0
        while True:
            b = self.byte()
            out |= (b & 0x7F) << shift
            if not b & 0x80:
                return out
            shift += 7
            if shift > 70:
                raise ParseError("varint too long")

    def zigzag(self) -> int:
        n = self.varint()
        return (n >> 1) ^ -(n & 1)

    def read_struct(self) -> Struct:
        st = Struct()
        last_fid = 0
        while True:
            hdr = self.byte()
            if hdr == 0:
                return st
            delta = (hdr >> 4) & 0x0F
            ftype = hdr & 0x0F
            if delta == 0:
                fid = self.zigzag()
            else:
                fid = last_fid + delta
            last_fid = fid
            val_start = self.pos
            if ftype == T_TRUE:
                val = True
            elif ftype == T_FALSE:
                val = False
            elif ftype == T_BYTE:
                b = self.byte()
                val = b - 256 if b > 127 else b
            elif ftype in (T_I16, T_I32, T_I64):
                val = self.zigzag()
            elif ftype == T_DOUBLE:
                raw = self.data[self.pos : self.pos + 8]
                if len(raw) != 8:
                    raise ParseError("short double")
                val = ("double", self.pos)
                self.pos += 8
            elif ftype == T_BINARY:
                n = self.varint()
                val = self.data[self.pos : self.pos + n]
                self.pos += n
            elif ftype in (T_LIST, T_SET):
                val = self.read_list()
            elif ftype == T_MAP:
                val = self.read_map()
            elif ftype == T_STRUCT:
                val = self.read_struct()
            else:
                raise ParseError(f"unknown compact type {ftype}")
            st.fields.append(Field(fid, ftype, val, val_start, self.pos))

    def _read_elem(self, etype: int):
        if etype == T_TRUE:
            return True
        if etype == T_FALSE:
            return False
        if etype == T_BYTE:
            b = self.byte()
            return b - 256 if b > 127 else b
        if etype in (T_I16, T_I32, T_I64):
            return self.zigzag()
        if etype == T_DOUBLE:
            p = self.pos
            self.pos += 8
            return ("double", p)
        if etype == T_BINARY:
            n = self.varint()
            v = self.data[self.pos : self.pos + n]
            self.pos += n
            return v
        if etype in (T_LIST, T_SET):
            return self.read_list()
        if etype == T_STRUCT:
            return self.read_struct()
        if etype == T_MAP:
            return self.read_map()
        raise ParseError(f"unknown element type {etype}")

    def read_list(self):
        hdr = self.byte()
        size = (hdr >> 4) & 0x0F
        etype = hdr & 0x0F
        if size == 15:
            size = self.varint()
        return [self._read_elem(etype) for _ in range(size)]

    def read_map(self):
        size = self.varint()
        if size == 0:
            return []
        kv = self.byte()
        kt = (kv >> 4) & 0x0F
        vt = kv & 0x0F
        return [(self._read_elem(kt), self._read_elem(vt)) for _ in range(size)]


def _footer_parts(data: bytes):
    if data[-4:] != b"PAR1" or data[:4] != b"PAR1":
        raise ParseError("not a parquet file")
    flen = struct.unpack("<I", data[-8:-4])[0]
    start = len(data) - 8 - flen
    if start < 4:
        raise ParseError("bad footer length")
    return start, data[start : start + flen]


def _find_double_offset(obj, path: list[tuple[str, int] | str]) -> int | None:
    """Find byte offset of a DOUBLE field following a path of struct fids and list indices."""
    cur = obj
    for step in path:
        if isinstance(step, int):
            if not isinstance(cur, list) or step >= len(cur):
                return None
            cur = cur[step]
        elif isinstance(step, str):
            # bbox list index marker handled as string? not used
            return None
        else:
            if not isinstance(cur, Struct):
                return None
            f = cur.get_field(step)
            if f is None:
                return None
            cur = f.value
    if isinstance(cur, tuple) and len(cur) == 2 and cur[0] == "double":
        return cur[1]
    return None


def _struct_field(st: Struct, fid: int) -> Struct | None:
    v = st.get(fid)
    return v if isinstance(v, Struct) else None


def patch_geospatial_statistics(
    src_path: str,
    dst_path: str,
    row_group: int,
    bbox_updates: dict[str, float | None] | None = None,
    bbox_values: list[float] | None = None,
) -> dict:
    """Patch GeospatialStatistics.bbox on one row group's first geometry column.

    bbox_updates: map of xmin/xmax/ymin/ymax/zmin/zmax/mmin/mmax -> value; None means NaN.
    bbox_values: optional full replacement values [xmin,xmax,ymin,ymax,...] in Parquet field order.
    """
    data = open(src_path, "rb").read()
    fstart, footer = _footer_parts(data)
    reader = CompactReader(footer)
    root = reader.read_struct()
    rgs = root.get(4)
    if not isinstance(rgs, list) or row_group >= len(rgs):
        raise ParseError("row group not found")
    rg = rgs[row_group]
    cols = rg.get(1) if isinstance(rg, Struct) else None
    if not isinstance(cols, list):
        raise ParseError("columns not found")
    applied = None
    for ci, cc in enumerate(cols):
        if not isinstance(cc, Struct):
            continue
        md = _struct_field(cc, 3)
        if md is None:
            continue
        gs = _struct_field(md, 17)
        if gs is None:
            continue
        bbox = _struct_field(gs, 1)
        if bbox is None:
            continue
        names = ["xmin", "xmax", "ymin", "ymax", "zmin", "zmax", "mmin", "mmax"]
        mods = {}
        if bbox_values is not None:
            for i, v in enumerate(bbox_values):
                if i < len(names):
                    mods[names[i]] = v
        if bbox_updates:
            mods.update(bbox_updates)
        for name, value in mods.items():
            fid = names.index(name) + 1
            f = bbox.get_field(fid)
            if f is None or f.ftype != T_DOUBLE:
                continue
            off = f.value[1]
            v = float("nan") if value is None else float(value)
            footer = footer[:off] + struct.pack("<d", v) + footer[off + 8 :]
        applied = {
            "column_index": ci,
            "path_in_schema": [b.decode() for b in md.get(3)] if isinstance(md.get(3), list) else [],
            "updates": mods,
        }
        break
    if applied is None:
        raise ParseError("geospatial statistics not found in row group")
    out = data[:fstart] + footer + data[fstart + len(footer) :]
    with open(dst_path, "wb") as fh:
        fh.write(out)
    return applied
