# Copyright (c) 2026 Ashutosh Sinha <ajsinha@gmail.com>. All rights reserved.
# Drishti Lake. Proprietary: see the LICENSE file at the root of this repository.
"""S9 + P3: ``Lake.write`` stages the rows by the load name rules and hands them to the inbox upload as the caller; ``load --engine`` sends every
store but a Delta table to the Java loader and refuses ``engine python`` for any other store in words. No server: the wire and the Java run are fakes."""
import gzip
import io
import json
import os
from datetime import date

import pyarrow as pa
import pytest

from drishti_lake import java, load
from drishti_lake.source import Lake, SourceRefused


class FakeWire:
    def __init__(self):
        self.sent = []

    def upload(self, name, path):
        with gzip.open(path, "rt", encoding="utf-8") as f:
            self.sent.append((name, path, [json.loads(x) for x in f]))
        return {"file": name, "rows": len(self.sent[-1][2])}

    def close(self):
        pass


def lake():
    w = FakeWire()
    return Lake("http://x", "tok", "flight", None, wire=w), w


def test_write_stages_by_the_name_rules_and_returns_the_servers_answer():
    lk, w = lake()
    t = pa.table({"id": ["a", "b"], "qty": [1, 2]})
    assert lk.write("trade", t, business_date=date(2026, 12, 1)) == {"file": "trade.2026-12-01.jsonl.gz", "rows": 2}
    assert w.sent[0][2] == [{"id": "a", "qty": 1}, {"id": "b", "qty": 2}]
    assert lk.write("trade", t)["file"] == "trade.jsonl.gz"


def test_staging_file_is_removed_after_the_upload():
    lk, w = lake()
    lk.write("trade", pa.table({"id": ["a"]}))
    assert not os.path.exists(w.sent[0][1]) and not os.path.exists(os.path.dirname(w.sent[0][1]))


def test_a_jsonl_path_is_staged_gzipped(tmp_path):
    p = tmp_path / "rows.jsonl"
    p.write_text('{"id":"z"}\n', encoding="utf-8")
    lk, w = lake()
    lk.write("curve", p, business_date="2026-12-02")
    assert w.sent[0][0] == "curve.2026-12-02.jsonl.gz" and w.sent[0][2] == [{"id": "z"}]


@pytest.mark.parametrize("kw", [{"mode": "append"}, {"load_id": "x"}, {"batch_id": "b"}])
def test_what_the_upload_does_not_carry_is_refused_in_words(kw):
    lk, _ = lake()
    with pytest.raises(SourceRefused, match="the upload carries no"):
        lk.write("trade", pa.table({"id": ["a"]}), **kw)


def test_a_refusal_of_the_server_is_raised_in_its_words():
    from drishti_lake import _flight
    lk, w = lake()
    w.upload = lambda n, p: (_ for _ in ()).throw(_flight.Refusal(_flight.CODE + "403", "needs the admin scope", 403))
    with pytest.raises(SourceRefused, match="admin scope"):
        lk.write("trade", pa.table({"id": ["a"]}))


def _cfg(tmp_path, fmt):
    c = tmp_path / "c.yaml"
    c.write_text(f"source: {{files: '{tmp_path}/in/*', id: id}}\ntarget: {{format: {fmt}, path: '{tmp_path}/lake/risk/trade', domain: risk, kind: trade}}\n")
    return str(c)


@pytest.mark.parametrize("fmt", ["iceberg", "postgres", "aerospike", "files"])
def test_other_stores_go_to_the_java_loader_with_the_same_arguments(tmp_path, monkeypatch, fmt):
    seen = []
    monkeypatch.setattr(java, "run_load", lambda args, out=None, env=None: seen.append(args) or 0)
    cfg = _cfg(tmp_path, fmt)
    assert load.main(["--config", cfg, "--engine", "auto", "-q"], out=io.StringIO()) == 0
    assert seen == [["--config", cfg, "-q"]]


def test_engine_python_is_refused_in_words_for_another_store(tmp_path, monkeypatch):
    monkeypatch.setattr(java, "run_load", lambda *a, **k: pytest.fail("must not reach Java"))
    out = io.StringIO()
    assert load.main(["--config", _cfg(tmp_path, "iceberg"), "--engine", "python"], out=out) == 1
    assert "delta-rs path and writes Delta tables only" in out.getvalue()


def test_engine_java_runs_even_a_delta_table_in_java(tmp_path, monkeypatch):
    seen = []
    monkeypatch.setattr(java, "run_load", lambda args, out=None, env=None: seen.append(args) or 0)
    assert load.main(["--config", _cfg(tmp_path, "delta"), "--engine", "java"], out=io.StringIO()) == 0 and len(seen) == 1


def test_auto_on_a_delta_table_runs_the_java_loader(tmp_path, monkeypatch):
    seen = []
    monkeypatch.setattr(java, "run_load", lambda args, out=None, env=None: seen.append(args) or 0)
    cfg = _cfg(tmp_path, "delta")
    assert load.main(["--config", cfg, "-q"], out=io.StringIO()) == 0
    assert load.main(["--config", cfg, "--engine", "auto", "-q"], out=io.StringIO()) == 0
    assert seen == [["--config", cfg, "-q"]] * 2


def test_no_jar_is_refused_in_words_naming_engine_python_and_never_falls_back(tmp_path, monkeypatch):
    def no_jar(env=None):
        raise java.JavaError("no class path: set LAKE_CLASSPATH")
    monkeypatch.setattr(java, "classpath", no_jar)
    monkeypatch.setattr(java.subprocess, "run", lambda *a, **k: pytest.fail("must not start a process"))
    out = io.StringIO()
    assert load.main(["--config", _cfg(tmp_path, "delta"), "-q"], out=out) == 2
    assert "--engine python" in out.getvalue() and "LAKE_CLASSPATH" in out.getvalue()
