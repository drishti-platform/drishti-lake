#!/usr/bin/env python3
# Copyright (c) 2026 Ashutosh Sinha <ajsinha@gmail.com>. All rights reserved.
# Drishti Lake. Proprietary: see the LICENSE file at the root of this repository.
"""The write group's cross-store check (W2, same_rows): over one results file of tools/tck/tck.py, every `write/` case gives, on every store it ran
on, the same step results and the same rows (a table's documents by id and date), and the group's expectations hold (a killed load changes nothing,
a lost replace is refused and leaves the winner's rows, stamps move on the written dates only). No case is skipped: a store that did not run a case
the others ran fails.

    python3 tools/tck/tck.py --only write --out R.jsonl && python3 tools/tck/write_parity.py R.jsonl [store ...]
"""
import collections, datetime, json, sys


def rows(table):
    out = {}
    for key, row in table.items():
        d = key.split("|")[0]
        d = (datetime.date(1970, 1, 1) + datetime.timedelta(days=int(float(d)))).isoformat() if d.replace(".", "").isdigit() else d      # Iceberg keys a date by its day number
        out[d + "|" + key.split("|")[-1]] = json.dumps({k: v for k, v in row.items() if k != "business_date"}, sort_keys=True)
    return out


def main(argv):
    results = [json.loads(l) for l in open(argv[1], encoding="utf-8") if l.strip()]
    stores = set(argv[2:]) or {r["case"].split("@")[1].split("~")[0] for r in results}
    by = collections.defaultdict(dict)
    for r in results:
        if r["case"].startswith("write/"):
            c, s = r["case"].split("@")
            by[c][s] = r
    bad = []
    if not by:
        bad.append("no write/ case in the results")
    for c, d in sorted(by.items()):
        for s in stores - set(d):
            if not any(k.startswith(s) for k in d):
                bad.append(f"{c}: not run on {s}")
        for s, r in d.items():
            if r["status"] != "ok":
                bad.append(f"{c}@{s}: {r.get('error')}")
        ok = {s: r for s, r in d.items() if r["status"] == "ok"}
        if not ok:
            continue
        ref_s, ref = sorted(ok.items())[0]
        for s, r in ok.items():
            if json.dumps(r["steps"], sort_keys=True) != json.dumps(ref["steps"], sort_keys=True):
                bad.append(f"{c}: steps of {s} differ from {ref_s}'s")
            for t in ref["tables"]:
                if rows(r["tables"].get(t, {})) != rows(ref["tables"][t]):
                    bad.append(f"{c}: rows of {t} on {s} differ from {ref_s}'s")
            st = r["steps"]
            if c == "write/crash-between-files-and-commit":
                said = [x.get("said", "") for x in st if x["op"] == "store"]
                if not (st[2]["held"] and st[3]["killed"] and said[0].split("kept as")[0] == said[1].split("kept as")[0] and said[-1] == "same rows"):
                    bad.append(f"{c}@{s}: a killed load changed the table, or its re-run differs from a clean load")
            if c == "write/two-processes-replace" and not (st[3]["exit"] == 1 and st[3]["lostReplace"] and "rows=5" in st[4]["said"]):
                bad.append(f"{c}@{s}: the second replace was not refused with LostReplace, or the winner's rows are not alone")
            if c == "write/two-processes-append" and not (st[3]["exit"] == 0 and not st[3]["lostReplace"] and "rows=21" in st[4]["said"]):
                bad.append(f"{c}@{s}: both appends did not land")
            if c == "write/stamps-change-on-written-dates":
                days = [x["said"] for x in st if x["op"] == "store"]
                want = [(), ("2026-10-28",), ("2026-10-29",), ()]
                for said, changed in zip(days[1:], want[1:]):
                    got = tuple(l.split(":")[0] for l in said.splitlines()[1:] if l.endswith(", changed"))
                    if got != changed:
                        bad.append(f"{c}@{s}: stamps changed on {got}, expected {changed}")
    print(("write parity: %d cases on %s: " % (len(by), ", ".join(sorted(stores)))) + ("FAILED\n  " + "\n  ".join(bad) if bad else "same rows, same steps, expectations hold"))
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
