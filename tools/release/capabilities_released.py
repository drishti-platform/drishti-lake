#!/usr/bin/env python3
# Copyright (c) 2026 Ashutosh Sinha <ajsinha@gmail.com>. All rights reserved.
# Drishti Lake. Proprietary: see the LICENSE file at the root of this repository.
"""Writes tck/capabilities-released.txt from the tree being released (the release step only; see StoreCapabilitiesTest).

    python3 tools/release/capabilities_released.py --version 0.9.7

The file names every Capability of the release and every gap row of tck/capabilities.yaml (`row <format> <CAPABILITY>`): after the tag a
listed capability never gains a row, a capability not listed is new and may arrive with rows once."""
import argparse, re, sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
ENUM = ROOT / "java/lake-api/src/main/java/com/ash/drishtiplatform/lake/spi/Capability.java"
HEADER = """# Copyright (c) 2026 Ashutosh Sinha <ajsinha@gmail.com>. All rights reserved. Drishti Lake. Proprietary: see LICENSE.
# The capabilities (and their gap rows) of the LAST RELEASE TAG, v{version}. Written only by the release step (tools/release/capabilities_released.py),
# never by hand and never in a feature commit. A capability named here never gains a row in tck/capabilities.yaml (StoreCapabilitiesTest): a row
# of a released capability exists only if it is listed below as `row <format> <CAPABILITY>`. A capability not listed is new since the tag and may
# arrive with rows once, in the commit that introduces it.
"""


def render(version: str, root: Path = ROOT) -> str:
    import yaml
    enum = (root / ENUM.relative_to(ROOT)).read_text(encoding="utf-8")
    body = re.search(r"enum\s+Capability\s*\{(.*?)\}", re.sub(r"/\*.*?\*/", "", enum, flags=re.S), re.S).group(1)
    names = re.findall(r"^\s*([A-Z][A-Z0-9_]+)\s*[,;]?\s*(?://.*)?$", body, re.M)
    rows = yaml.safe_load((root / "tck/capabilities.yaml").read_text(encoding="utf-8")) or {}
    out = [HEADER.format(version=version)]
    out += [f"capability {n}\n" for n in names]
    out += [f"row {fmt} {cap}\n" for fmt, caps in rows.items() for cap in (caps or {})]
    return "".join(out)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--version", required=True)
    a = ap.parse_args(argv)
    (ROOT / "tck/capabilities-released.txt").write_text(render(a.version), encoding="utf-8")
    return 0


if __name__ == "__main__":
    sys.exit(main())
