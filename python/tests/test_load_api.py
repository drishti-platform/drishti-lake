# Copyright (c) 2026 Ashutosh Sinha <ajsinha@gmail.com>. All rights reserved.
# Drishti Lake. Proprietary: see the LICENSE file at the root of this repository.
"""The Python path as a library (Lake 0.9.4): ``load.run(tree)`` is the load the command line runs and answers its summary; a load of many
business dates is ONE commit (the table moves once; the same rows as loading the dates one by one; a load that fails while it builds a
date commits nothing); an append's batch is recorded for every date in that one commit; a new table names its statistics columns; the
generators' one-file write ``delta.write_rows``; and a format other than Delta is the Java loader's, reached through the same call."""
import io
import json
import sys

import pytest

from drishti_lake import delta, java, load

DAYS = ["2026-10-20", "2026-10-21", "2026-10-22"]


def lines(n, seed, day):
    return [{"POSITION_ID": f"P-{i}", "DESK": f"D{(i + seed) % 3}", "BASE_PV": float(i * seed), "QTY": i, "TAGS": ["a", str(i)],
             "SCENARIO_PV": [float(i), float(seed)], "LEGS": [{"RATE": i / 100}], "NOTE": f"{day} {seed}"} for i in range(n)]


def inputs(folder, days, n=5, seed=1):
    folder.mkdir(parents=True, exist_ok=True)
    for k, d in enumerate(days):
        (folder / f"scenario-pv.{d}.jsonl").write_text("".join(json.dumps(x) + "\n" for x in lines(n, seed + k, d)), encoding="utf-8")
    return folder


def tree(src, table, mode="replace-date", **target):
    return {"source": {"files": f"{src}/*", "id": "POSITION_ID", "promote": ["DESK", "BASE_PV", "QTY", "TAGS"], "vectors": ["SCENARIO_PV"],
                       "flatten": {"LEG_RATE": "LEGS[0].RATE"}},
            "target": {"format": "delta", "path": str(table), "domain": "risk", "kind": "scenario-pv", "mode": mode, **target}}


def rows(path):
    from deltalake import DeltaTable
    t = DeltaTable(str(path)).to_pyarrow_table(columns=["id", "business_date", "doc"])
    return sorted((str(r["business_date"]), r["id"], r["doc"]) for r in t.to_pylist())


def history(path):
    from deltalake import DeltaTable
    return DeltaTable(str(path)).history()


def test_run_answers_the_summary_main_prints(tmp_path):
    src = inputs(tmp_path / "in", DAYS[:1])
    s = load.run(tree(src, tmp_path / "a/risk/scenario-pv"), quiet=True)
    out = io.StringIO()
    t = tree(src, tmp_path / "b/risk/scenario-pv")
    (tmp_path / "c.json").write_text(json.dumps(t), encoding="utf-8")
    assert load.main(["--config", str(tmp_path / "c.json"), "--json"], out=out) == 0
    printed = json.loads(out.getvalue())
    assert s["exitCode"] == 0 and s["status"] == "ok"
    assert set(s) == set(printed)
    moving = {"run", "startedAt", "finishedAt", "timings", "loads", "table", "fileDates"}
    assert {k: v for k, v in s.items() if k not in moving} == {k: v for k, v in printed.items() if k not in moving}


def test_a_refused_configuration_is_a_failed_summary():
    s = load.run({"source": {"files": "/nowhere/*"}, "target": {"format": "delta"}})
    assert s["exitCode"] == load.FAILED and s["status"] == "failed" and "the configuration" in s["error"]


def test_many_dates_are_one_commit_with_the_rows_of_one_load_a_date(tmp_path):
    src = inputs(tmp_path / "in", DAYS)
    table = tmp_path / "lake/risk/scenario-pv"
    s = load.run(tree(src, table))
    assert s["exitCode"] == 0, s.get("error")
    assert s["commit"]["commits"] == 1
    assert {d["version"] for d in s["commit"]["dates"].values()} == {0}
    assert len(history(table)) == 1, "the table moved once"
    apart = tmp_path / "apart/risk/scenario-pv"
    for k, d in enumerate(DAYS):
        one = inputs(tmp_path / f"one-{d}", [d], seed=1 + k)
        assert load.run(tree(one, apart))["exitCode"] == 0
    assert len(history(apart)) == 3
    assert rows(table) == rows(apart)


def test_a_replace_of_two_dates_is_one_more_commit_and_leaves_the_third(tmp_path):
    table = tmp_path / "lake/risk/scenario-pv"
    assert load.run(tree(inputs(tmp_path / "in", DAYS), table))["exitCode"] == 0
    before = {(d, i): doc for d, i, doc in rows(table)}
    s = load.run(tree(inputs(tmp_path / "two", DAYS[1:], seed=40), table))
    assert s["exitCode"] == 0 and s["commit"]["commits"] == 1
    assert len(history(table)) == 2
    after = {(d, i): doc for d, i, doc in rows(table)}
    assert len(after) == len(before)
    assert all(after[k] == v for k, v in before.items() if k[0] == DAYS[0])
    assert all(after[k] != v for k, v in before.items() if k[0] != DAYS[0])


def test_a_load_that_fails_while_it_builds_a_date_commits_nothing(tmp_path, monkeypatch):
    table = tmp_path / "lake/risk/scenario-pv"
    assert load.run(tree(inputs(tmp_path / "first", DAYS[:1]), table))["exitCode"] == 0
    before = rows(table)
    real = delta.Writer.frame
    built = []

    def failing(self, day, *a, **k):
        built.append(day)
        if len(built) == 3:
            raise RuntimeError("stopped while building the third date (a test's crash before the commit)")
        return real(self, day, *a, **k)
    monkeypatch.setattr(delta.Writer, "frame", failing)
    s = load.run(tree(inputs(tmp_path / "in", DAYS, seed=9), table))
    assert s["exitCode"] == load.FAILED and "stopped while building" in s["error"]
    assert len(history(table)) == 1 and rows(table) == before


def test_a_batch_is_recorded_for_every_date_and_its_second_run_skips_them_all(tmp_path):
    from deltalake import DeltaTable
    table = tmp_path / "lake/risk/scenario-pv"
    t = tree(inputs(tmp_path / "in", DAYS), table, mode="append", **{"batch-id": "b1"})
    assert load.run(t)["exitCode"] == 0
    dt = DeltaTable(str(table))
    assert all(dt.transaction_version(f"drishti-batch:b1:{d}") == 1 for d in DAYS)
    again = load.run(t)
    assert again["exitCode"] == 0 and again["skippedBatch"] == DAYS
    assert again.get("commit", {}).get("commits", 0) == 0, "a skipped date is not a commit"
    assert len(history(table)) == 1


def test_a_new_table_names_its_statistics_columns(tmp_path):
    from deltalake import DeltaTable
    table = tmp_path / "lake/risk/scenario-pv"
    assert load.run(tree(inputs(tmp_path / "in", DAYS[:1]), table))["exitCode"] == 0
    conf = DeltaTable(str(table)).metadata().configuration
    # every scalar column but the document and the partition columns (Spark refuses a partition column there): the Java loader's rule
    assert conf["delta.dataSkippingStatsColumns"] == "id,DESK,BASE_PV,QTY,LEG_RATE,_load_id,_source_file"


def test_the_statistics_columns_rule():
    cols = [("id", "string"), ("doc", "string"), ("business_date", "date"), ("REGION", "string"), ("PV", "double"), ("TAGS", "list"),
            ("V", "vector"), ("odd name", "string"), ("_load_id", "string")]
    assert delta.stats_columns(cols, ["business_date", "REGION"]) == "id,PV,`odd name`,_load_id"


def test_write_rows_appends_replaces_a_date_and_rewrites_the_table(tmp_path):
    import datetime as dt

    import pyarrow as pa
    path = tmp_path / "gen/risk/trade"

    def table(day, ids):
        return pa.table({"id": [str(i) for i in ids], "doc": [json.dumps({"TRADE_ID": i, "PRODUCT": "SWAP"}) for i in ids],
                         "business_date": pa.array([day] * len(ids), pa.date32()), "PV": [float(i) for i in ids]})
    d1, d2 = dt.date(2026, 10, 20), dt.date(2026, 10, 21)
    assert delta.write_rows(str(path), table(d1, [1, 2]), "append") == 0
    assert delta.write_rows(str(path), table(d2, [3]), "append") == 1
    from deltalake import DeltaTable
    assert DeltaTable(str(path)).metadata().configuration["delta.dataSkippingStatsColumns"] == "id,PV"
    assert delta.write_rows(str(path), table(d1, [9]), "replace-date", d1) == 2
    got = sorted((str(r["business_date"]), r["id"]) for r in DeltaTable(str(path)).to_pyarrow_table(columns=["id", "business_date"]).to_pylist())
    assert got == [("2026-10-20", "9"), ("2026-10-21", "3")]
    assert delta.write_rows(str(path), table(d2, [5, 6]), "overwrite") == 3
    assert DeltaTable(str(path)).to_pyarrow_table().num_rows == 2
    with pytest.raises(ValueError, match="replace-date needs the date"):
        delta.write_rows(str(path), table(d2, [7]), "replace-date")
    with pytest.raises(ValueError, match="mode"):
        delta.write_rows(str(path), table(d2, [7]), "upsert")


def test_another_format_is_the_java_loaders_through_the_same_call(tmp_path, monkeypatch):
    fake = tmp_path / "fakejava.py"
    fake.write_text("import json, sys\nargs = sys.argv[2:]\n"
                    "print(json.dumps({'run': 'r1', 'status': 'ok', 'exitCode': 0, 'format': 'iceberg', 'args': args}))\n", encoding="utf-8")
    seen = {}

    def command(tool, args, env=None):
        seen["tool"] = tool
        return [sys.executable, str(fake), java.LOADER] + list(args)
    monkeypatch.setattr(java, "command", command)
    t = tree(tmp_path / "in", tmp_path / "lake/risk/scenario-pv")
    t["target"]["format"] = "iceberg"
    s = load.run(t, run="r1")
    assert seen["tool"] == "load" and s["exitCode"] == 0 and s["format"] == "iceberg"
    sets = [s["args"][i + 1] for i, a in enumerate(s["args"]) if a == "--set"]
    assert any(x.startswith("target=") and '"format": "iceberg"' in x for x in sets)
    assert ["--run-id", "r1"] == s["args"][s["args"].index("--run-id"):s["args"].index("--run-id") + 2]
    assert "--json" in s["args"]


def test_the_java_loader_missing_is_a_failed_summary(tmp_path, monkeypatch):
    monkeypatch.delenv("LAKE_CLASSPATH", raising=False)
    t = tree(tmp_path / "in", tmp_path / "lake/risk/scenario-pv")
    t["target"]["format"] = "iceberg"
    s = load.run(t)
    assert s["exitCode"] == load.FAILED and "LAKE_CLASSPATH" in s["error"]
