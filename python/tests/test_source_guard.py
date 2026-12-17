# Copyright (c) 2026 Ashutosh Sinha <ajsinha@gmail.com>. All rights reserved.
# Drishti Lake. Proprietary: see the LICENSE file at the root of this repository.
"""One wire, no store: only _flight.py imports the server's clients, and neither it nor source.py names a store library."""
import pathlib
import re

PKG = pathlib.Path(__file__).resolve().parents[1] / "drishti_lake"


def code(name):
    return re.sub(r'""".*?"""', "", (PKG / name).read_text(), flags=re.S)


def test_only_the_wire_module_imports_the_drishti_clients():
    for f in PKG.rglob("*.py"):
        imports = re.findall(r"^\s*(?:import|from)\s+(drishti_flight|drishti_client)\b", f.read_text(), flags=re.M)
        assert (f.name == "_flight.py") == bool(imports), f"{f.name}: {imports}"


def test_no_store_library_in_the_source_api():
    for name in ("source.py", "_flight.py"):
        text = code(name)
        for lib in ("deltalake", "pyiceberg", "psycopg", "aerospike"):
            assert not re.search(rf"^\s*(?:import|from)\s+{lib}\b", text, flags=re.M), f"{name} imports {lib}"
