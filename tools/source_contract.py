#!/usr/bin/env python3
# Copyright (c) 2026 Ashutosh Sinha <ajsinha@gmail.com>. All rights reserved.
# Drishti Lake. Proprietary: see the LICENSE file at the root of this repository.
"""The source contract script (i12 S8): one fixed list of calls, answered by ``drishti_lake.source`` over each transport, as JSON.

    source_contract.py --url URL --token T --flight-url grpc+tls://h:p --table trade --on 2026-12-01 --columns TRADE_ID,DESK \\
        [--vector PNL] [--id T-1] --out python-flight.json
    source_contract.py --compare java.json python-flight.json          # exit 1 and the differing calls when the answers differ

Run it once per transport (the transport environment variable or ``--transport flight|mapped``) against a running server, and compare with the answers of
the Java read path (the same calls as the caller, written in the same JSON). It needs a server: it is run in the cross-transport contract run,
never as a unit test. Every answer is canonical JSON (sorted keys; floats as written by ``repr``); timestamps are left out."""
from __future__ import annotations

import argparse
import json
import sys
from datetime import date


def calls(lake, table: str, on: date | None, columns: list[str], vector: str | None, entity: str | None) -> dict:
    t = lake.table(table)
    out: dict = {"tables": sorted(lake.tables()), "dates": [d.isoformat() for d in t.dates()], "latest_date": _iso(t.latest_date())}
    out["version"] = t.version(on)
    if entity:
        out["fetch"] = t.fetch(entity, on=on)
        out["fetch_missing"] = t.fetch("no-such-id-" + entity, on=on)
    cols = t.columns(columns, on=on)
    out["columns"] = {"names": cols.column_names, "rows": cols.to_pylist()}
    out["documents"] = list(t.documents(on=on))
    scanned = t.scan(columns, on=on, batch_rows=1000)
    out["scan"] = scanned.read_all().to_pylist()
    if vector:
        v = t.vectors(vector, on=on)
        out["vectors"] = {"ids": v.ids, "matrix": v.matrix.tolist()}
    return out


def _iso(d):
    return d.isoformat() if d else None


def main(argv=None) -> int:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--url")
    p.add_argument("--token")
    p.add_argument("--flight-url")
    p.add_argument("--transport")
    p.add_argument("--table")
    p.add_argument("--on")
    p.add_argument("--columns", default="")
    p.add_argument("--vector")
    p.add_argument("--id")
    p.add_argument("--out")
    p.add_argument("--compare", nargs=2, metavar=("A", "B"))
    a = p.parse_args(argv)
    if a.compare:
        x, y = (json.load(open(f, encoding="utf-8")) for f in a.compare)
        diff = sorted(k for k in set(x) | set(y) if x.get(k) != y.get(k))
        print("same" if not diff else "differ: " + ", ".join(diff))
        return 1 if diff else 0
    if not a.table or not a.columns:
        p.error("--table and --columns are required (or --compare)")
    from drishti_lake.source import connect

    lake = connect(a.url, a.token, transport=a.transport, flight_url=a.flight_url)
    answers = calls(lake, a.table, date.fromisoformat(a.on) if a.on else None, a.columns.split(","), a.vector, a.id)
    text = json.dumps(answers, sort_keys=True, indent=1, default=str)
    if a.out:
        with open(a.out, "w", encoding="utf-8") as fh:
            fh.write(text)
    else:
        print(text)
    return 0


if __name__ == "__main__":
    sys.exit(main())
