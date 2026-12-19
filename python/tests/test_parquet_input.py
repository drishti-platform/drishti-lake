# Copyright (c) 2026 Ashutosh Sinha <ajsinha@gmail.com>. All rights reserved.
# Drishti Lake. Proprietary: see the LICENSE file at the root of this repository.
"""A ``.parquet`` input on the Python load path: its lines are streamed from the Java tool ``parquet to-jsonl`` (one implementation of the row
rule), the rest of the load is the path's own. The tool is a stand-in here (a script that prints lines or refuses in the tool's words); the
real tool against the real fixtures, loaded by both loaders, is the kit's cases inputs/parquet-* (tools/tck/tck.py --loaders java,python)."""
import json
import sys

import pytest
from conftest import ROOT

from drishti_lake import inputs, java, load

FIX = ROOT / "tck" / "fixtures" / "parquet"
FAKE = """import sys
mode, path = sys.argv[1], sys.argv[2]
if mode == "refuse":
    sys.stderr.write("parquet: Parquet column big is UINT64 (not read: it does not fit a signed 64-bit number)\\n")
    sys.exit(1)
for i in range(1, 4):
    print(json.dumps({"POSITION_ID": f"P-{i}", "DESK": "D1", "QTY": i * 1.5}, separators=(",", ":")))
    if i == 2:
        print("")
"""


def fake_tool(monkeypatch, tmp_path, mode):
    script = tmp_path / "fake.py"
    script.write_text("import json\n" + FAKE, encoding="utf-8")
    seen = []

    def command(tool, args, env=None):
        seen.append((tool, list(args)))
        return [sys.executable, str(script), mode, args[1]]
    monkeypatch.setattr(java, "command", command)
    return seen


def test_the_lines_are_the_tools_standard_output_one_a_row(monkeypatch, tmp_path):
    seen = fake_tool(monkeypatch, tmp_path, "rows")
    f = inputs.InputFile(str(tmp_path / "x.2026-10-27.parquet"), "x.2026-10-27.parquet")
    got = list(inputs.lines(f))
    assert seen == [("parquet", ["to-jsonl", str(tmp_path / "x.2026-10-27.parquet"), "-"])]
    assert [json.loads(l)["POSITION_ID"] for l in got] == ["P-1", "P-2", "P-3"]               # the blank line is skipped, as for any input


def test_a_refusal_is_the_tools_words(monkeypatch, tmp_path):
    fake_tool(monkeypatch, tmp_path, "refuse")
    f = inputs.InputFile(str(FIX / "uint64.parquet"), "uint64.parquet")
    with pytest.raises(inputs.InputError) as e:
        list(inputs.lines(f))
    assert str(e.value) == "Parquet column big is UINT64 (not read: it does not fit a signed 64-bit number)"


def test_without_the_java_tools_the_input_says_what_to_set(monkeypatch, tmp_path):
    monkeypatch.delenv("LAKE_CLASSPATH", raising=False)
    f = inputs.InputFile(str(tmp_path / "x.parquet"), "x.parquet")
    with pytest.raises(inputs.InputError, match="a Parquet input is read by the Java tools, which cannot be reached: the Java tools: set LAKE_CLASSPATH"):
        list(inputs.lines(f))


def test_a_parquet_file_is_an_input_of_a_folder_and_dated_by_its_name(monkeypatch, tmp_path):
    from datetime import date
    (tmp_path / "in").mkdir()
    (tmp_path / "in" / "scenario-pv.2026-10-27.parquet").write_bytes(b"PAR1")
    (tmp_path / "in" / "notes.txt").write_text("x")
    found = inputs.resolve([str(tmp_path / "in")], False, date(2026, 12, 15))
    assert [f.name for f in found] == ["scenario-pv.2026-10-27.parquet"]


def test_a_load_of_a_parquet_input_loads_what_the_tool_prints(monkeypatch, tmp_path):
    fake_tool(monkeypatch, tmp_path, "rows")
    (tmp_path / "in").mkdir()
    (tmp_path / "in" / "scenario-pv.2026-10-27.parquet").write_bytes(b"PAR1")
    (tmp_path / "c.yaml").write_text(f"source: {{files: '{tmp_path}/in/*', id: POSITION_ID, promote: [DESK, QTY]}}\n"
                                     f"target: {{format: delta, path: '{tmp_path}/lake/risk/scenario-pv', domain: risk, kind: scenario-pv, mode: replace}}\n")
    # the Python load path is --engine python (since e8a1614 auto hands every store, Delta included, to the Java loader)
    code = load.main(["--engine", "python", "--config", str(tmp_path / "c.yaml"), "--summary", str(tmp_path / "s.json"), "-q"],
                     out=open(tmp_path / "said.txt", "w"))
    s = json.loads((tmp_path / "s.json").read_text())
    assert code == 0, (tmp_path / "said.txt").read_text()
    assert s["rows"] == {"2026-10-27": 3}
