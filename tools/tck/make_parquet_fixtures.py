#!/usr/bin/env python3
# Copyright (c) 2026 Ashutosh Sinha <ajsinha@gmail.com>. All rights reserved.
# Drishti Lake. Proprietary: see the LICENSE file at the root of this repository.
"""Writes tck/fixtures/parquet: Parquet files by the standard writer (pyarrow) and, beside each, the JSON lines the lake's rule says it means.

    DRISHTI_PYTHON -I tools/tck/make_parquet_fixtures.py

The expected lines are formatted here from the SOURCE values given to pyarrow, by a small formatter of this script (test tooling), never read
back from a Parquet file: they are an oracle independent of the Java rule they check (docs/GUIDE.md, "Parquet files"). Deterministic: fixed
values and seeds. Under 10,000 rows in all."""
import base64, datetime as dt, importlib.util, json, math, sys, uuid
from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parents[2]
OUT = ROOT / "tck" / "fixtures" / "parquet"
EPOCH = dt.datetime(1970, 1, 1)


def j(s):
    return json.dumps(s, ensure_ascii=False)


def fraction(micros):
    return f".{micros:06d}" if micros else ""


def f_ts(micros, zone):
    """Microseconds from the epoch as the rule's text: six digits of fraction when there is one, Z for an instant."""
    t = EPOCH + dt.timedelta(microseconds=micros)
    return j(t.strftime("%Y-%m-%dT%H:%M:%S") + fraction(t.microsecond) + ("Z" if zone else ""))


def f_time(micros):
    s, us = divmod(micros, 1_000_000)
    return j(f"{s // 3600:02d}:{s // 60 % 60:02d}:{s % 60:02d}" + fraction(us))


def f_num(x):
    return "null" if isinstance(x, float) and not math.isfinite(x) else repr(x)


def f_f32(x):
    """A float32 as its shortest decimal text (what Float.toString gives); these values are chosen to be exact or short."""
    return "null" if not math.isfinite(x) else {0.1: "0.1", 1.5: "1.5", -2.25: "-2.25", 100.125: "100.125", 0.0: "0.0"}[x]


def f_list(items, f):
    return "[" + ",".join("null" if x is None else f(x) for x in items) + "]"


def obj(pairs):
    return "{" + ",".join(f"{j(k)}:{v}" for k, v in pairs) + "}"


def opt(f):
    return lambda v: "null" if v is None else f(v)


UUIDS = [uuid.UUID(int=(0x0123456789ABCDEF << 64) + i * 0x1000001) for i in range(50)]
N = 50
NULL_ROW = 3                       # every column null once


def col(name, typ, gen, fmt):
    return name, typ, [None if i == NULL_ROW else gen(i) for i in range(N)], opt(fmt)


COLUMNS = [
    col("id", pa.int64(), lambda i: i, str),
    col("b", pa.bool_(), lambda i: i % 3 == 0, lambda v: "true" if v else "false"),
    col("i8", pa.int8(), lambda i: i - 25, str),
    col("i16", pa.int16(), lambda i: i * 600 - 15000, str),
    col("i32", pa.int32(), lambda i: i * 40_000_000 - 1_000_000_000, str),
    col("i64", pa.int64(), lambda i: i * 90_000_000_000_000_000 - 4_000_000_000_000_000_000, str),
    col("u8", pa.uint8(), lambda i: i * 5, str),
    col("u16", pa.uint16(), lambda i: i * 1300, str),
    col("u32", pa.uint32(), lambda i: 4_000_000_000 + i, str),
    col("f32", pa.float32(), lambda i: [0.1, 1.5, -2.25, 100.125, float("nan"), 0.0][i % 6], f_f32),
    col("f64", pa.float64(), lambda i: [0.25 * i, float("nan"), float("inf"), float("-inf"), 1e-7, 1.0e100][i % 6], f_num),
    col("d12", pa.decimal128(12, 4), lambda i: Decimal(i * 1234567 - 30000000).scaleb(-4), lambda v: format(v, "f")),
    col("d38", pa.decimal128(38, 10), lambda i: Decimal(f"{1234567890123456 + i}.1234567891"), lambda v: format(v, "f")),
    col("dt", pa.date32(), lambda i: (dt.date(2026, 1, 1) + dt.timedelta(days=i * 7)), lambda v: j(v.isoformat())),
    col("t", pa.time64("us"), lambda i: i * 1_234_567_891 % 86_400_000_000, f_time),
    col("ts_ms", pa.timestamp("ms", "UTC"), lambda i: 1_700_000_000_000 + i * 86_400_123, lambda v: f_ts(v * 1000, True)),
    col("ts_us", pa.timestamp("us"), lambda i: 1_700_000_000_000_000 + i * 3_600_000_007, lambda v: f_ts(v, False)),
    # nanoseconds: a value that is not a multiple of 1000 (cut to microseconds), and values before 1970 (the cut is a floor)
    col("ts_ns", pa.timestamp("ns", "UTC"),
        lambda i: [1_700_000_000_123_456_789, -1_500, -1_000_000_000_000_000_001, 86_400_000_000_999, 0][i % 5], lambda v: f_ts(v // 1000, True)),
    col("s", pa.string(), lambda i: f"café \"{i}\"\n–ü" if i % 4 == 0 else f"s{i}", j),
    col("ls", pa.large_string(), lambda i: "x" * (i % 7), j),
    col("bin", pa.binary(), lambda i: bytes(range(i % 9)), lambda v: j(base64.b64encode(v).decode())),
    col("uid", pa.uuid(), lambda i: UUIDS[i], lambda v: j(str(v))),
    col("li", pa.list_(pa.int64()), lambda i: [i, None, i * 2][: i % 4], lambda v: f_list(v, str)),
    col("lst", pa.list_(pa.struct([("a", pa.int32()), ("b", pa.string())])),
        lambda i: [{"a": i, "b": "p"}, {"a": None, "b": None}][: i % 3], lambda v: f_list(v, lambda e: obj([("a", "null" if e["a"] is None else str(e["a"])), ("b", "null" if e["b"] is None else j(e["b"]))]))),
    col("st", pa.struct([("x", pa.int64()), ("inner", pa.struct([("y", pa.string())]))]),
        lambda i: {"x": i, "inner": {"y": "deep"} if i % 2 else None}, lambda v: obj([("x", str(v["x"])), ("inner", "null" if v["inner"] is None else obj([("y", j(v["inner"]["y"]))]))])),
    col("m_sd", pa.map_(pa.string(), pa.float64()), lambda i: [("k" + str(i), 0.5 * i), ("z", 2.0)][: 1 + i % 2], lambda v: obj([(k, repr(x)) for k, x in v])),
    col("m_is", pa.map_(pa.int32(), pa.string()), lambda i: [(i, "v" + str(i)), (-1, "neg")][: 1 + i % 2],
        lambda v: "[" + ",".join(obj([("key", str(k)), ("value", j(x))]) for k, x in v) + "]"),
]


def table(cols):
    return pa.table({n: pa.array(v, type=t) for n, t, v, _ in cols})


def lines(cols, n):
    return "".join(obj([(name, fmt(vals[i])) for name, _, vals, fmt in cols]) + "\n" for i in range(n))


def pv_docs():
    spec = importlib.util.spec_from_file_location("tck", ROOT / "tools" / "tck" / "tck.py")
    tck = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(tck)
    docs = [json.loads(l) for l in tck.pv_lines(1000, 4, 1, 1)]
    for d in docs:
        d["BUSINESS_DATE"] = dt.date.fromisoformat(d["BUSINESS_DATE"])
        for leg in d["LEGS"]:                                  # one struct shape: the keys of both legs, absent ones null
            for k in ("LEG", "RATE", "FLAGS", "NOTIONAL"):
                leg.setdefault(k, None)
    return docs


def pv_line(d):
    def v(x):
        if isinstance(x, dt.date):
            return j(x.isoformat())
        if isinstance(x, dict):
            return obj([(k, v(y)) for k, y in x.items()])
        if isinstance(x, list):
            return "[" + ",".join(v(y) for y in x) + "]"
        return "null" if x is None else repr(x) if isinstance(x, float) else json.dumps(x, ensure_ascii=False)
    return obj([(k, v(x)) for k, x in d.items()])


def main():
    OUT.mkdir(parents=True, exist_ok=True)
    cols = COLUMNS
    pq.write_table(table(cols), OUT / "types.parquet", row_group_size=25, compression="snappy", write_statistics=True)
    (OUT / "types.jsonl").write_text(lines(cols, N), encoding="utf-8")

    docs = pv_docs()
    leg = pa.struct([("LEG", pa.int64()), ("RATE", pa.float64()), ("FLAGS", pa.list_(pa.bool_())), ("NOTIONAL", pa.float64())])
    schema = pa.schema([("POSITION_ID", pa.string()), ("BUSINESS_DATE", pa.date32()), ("LEGAL_ENTITY", pa.string()), ("DESK", pa.string()),
                        ("TT_BOOK", pa.string()), ("TRADE_ID", pa.int64()), ("QUANTITY", pa.int64()), ("BASE_PV", pa.float64()), ("CCY", pa.string()),
                        ("COMMENT", pa.string()), ("LEGS", pa.list_(leg)), ("SCENARIO_PV", pa.list_(pa.float64()))])
    t = pa.Table.from_pylist(docs, schema=schema)
    pq.write_table(t, OUT / "pv-1000.2026-10-27.parquet", row_group_size=200, compression="zstd", write_statistics=True)
    (OUT / "pv-1000.2026-10-27.jsonl").write_text("".join(pv_line(d) + "\n" for d in docs), encoding="utf-8")

    small = [col("id", pa.int64(), lambda i: i, str), col("ts", pa.timestamp("us", "UTC"), lambda i: 1_700_000_000_000_000 + i * 1_000_003, lambda v: f_ts(v, True))]
    small = [(n, t_, v[:6], f) for n, t_, v, f in small]
    small[0] = ("id", pa.int64(), list(range(6)), str)
    small[1] = ("ts", pa.timestamp("us", "UTC"), [1_700_000_000_000_000 + i * 1_000_003 for i in range(6)], lambda v: f_ts(v, True))
    pq.write_table(table(small), OUT / "legacy-int96.parquet", use_deprecated_int96_timestamps=True)
    (OUT / "legacy-int96.jsonl").write_text(lines(small, 6), encoding="utf-8")

    lst = [("id", pa.int64(), list(range(4)), str), ("tags", pa.list_(pa.string()), [["a", "b"], [], ["c"], None], lambda v: "null" if v is None else f_list(v, j))]
    pq.write_table(table(lst), OUT / "two-level-list.parquet", use_compliant_nested_type=False)
    (OUT / "two-level-list.jsonl").write_text(lines(lst, 4), encoding="utf-8")

    pq.write_table(pa.table({"id": pa.array([1, 2], pa.int64()), "big": pa.array([2**63, 5], pa.uint64())}), OUT / "uint64.parquet")

    ids = pa.schema([pa.field("id", pa.int64(), metadata={b"PARQUET:field_id": b"7"}), pa.field("name", pa.string(), metadata={b"PARQUET:field_id": b"9"})])
    pq.write_table(pa.table({"id": [1, 2, 3], "name": ["a", "b", None]}, schema=ids), OUT / "with-ids.parquet")
    (OUT / "with-ids.jsonl").write_text('{"id":1,"name":"a"}\n{"id":2,"name":"b"}\n{"id":3,"name":null}\n', encoding="utf-8")
    mixed = pa.schema([pa.field("id", pa.int64(), metadata={b"PARQUET:field_id": b"7"}), pa.field("name", pa.string())])
    pq.write_table(pa.table({"id": [1], "name": ["a"]}, schema=mixed), OUT / "mixed-ids.parquet")
    print("wrote", ", ".join(sorted(p.name for p in OUT.iterdir() if p.suffix in (".parquet", ".jsonl"))))


if __name__ == "__main__":
    sys.exit(main())
