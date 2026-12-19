#!/usr/bin/env python3
# Copyright (c) 2026 Ashutosh Sinha <ajsinha@gmail.com>. All rights reserved.
# Drishti Lake. Proprietary: see the LICENSE file at the root of this repository.
"""Tests of tools/bench/lake_reads.py: the medians, the D10 gate, the D9 verdicts, the report text and the run command."""
import json, sys, tempfile, unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import lake_reads as lr  # noqa: E402


def phases(ds, run, store="delta", replay=1, footer=2, read=20, decode=60, convert=17, files=3, rows=1000):
    return {"kind": "phases", "dataset": ds, "store": store, "run": run, "files": files, "rows": rows, "bytes": 2097152, "replay_ms": replay,
            "footer_ms": footer, "read_ms": read, "decode_ms": decode, "convert_ms": convert, "replay_approximate": store == "iceberg",
            "replay_note": "floor", "heap_used_mb": 100 + run, "rss_mb": 500 + run}


def variant(ds, v, base, run, ms):
    return {"kind": "variant", "dataset": ds, "variant": v, "baseline": base, "run": run, "threads": 1, "ms": ms}


def lines(decode=60, extra=()):
    out = []
    for run, noise in enumerate([0, 5, -5, 900, -3], 1):      # the median ignores the one noisy run
        out.append(phases("d1", run, decode=decode + noise))
        out.append(variant("d1", "baseline", "baseline", run, 100 + noise))
        out.append(variant("d1", "mmap", "baseline", run, 80 + noise))
        out.append(variant("d1", "vectored-io", "baseline", run, 95 + noise))
        out.append(variant("d1", "parallel-row-groups", "baseline", run, 130 + noise))
        out.append(variant("d1", "point-lookup-stats-only", "point-lookup-stats-only", run, 50))
        out.append(variant("d1", "dictionary-filter", "point-lookup-stats-only", run, 20))
    out += list(extra)
    return out


class Tests(unittest.TestCase):
    def test_medians_and_shares(self):
        r = lr.summarise(lines())
        e = r["datasets"]["d1"]
        self.assertEqual(e["runs"], 5)
        self.assertEqual(e["median_ms"]["decode"], 60)              # runs 55, 57, 60, 65, 960
        self.assertAlmostEqual(sum(e["share"].values()), 1.0)
        self.assertAlmostEqual(e["decode_share"], 60 / 100)
        self.assertAlmostEqual(e["wide_share"], 80 / 100)
        self.assertEqual(e["heap_used_mb"], 103)

    def test_gate_opens_at_the_bar_on_every_dataset_only(self):
        self.assertTrue(lr.summarise(lines())["gate"]["open"])
        low = lines(decode=10, extra=[phases("d2", 1, decode=60), variant("d2", "baseline", "baseline", 1, 1)])
        r = lr.summarise(low)
        self.assertFalse(r["gate"]["open"])                         # d1 at 10 / 50 = 20 % shuts it though d2 is above the bar
        shares = r["gate"]["decode_share"]
        self.assertGreaterEqual(shares["d2"], 0.30)
        self.assertLess(shares["d1"], 0.30)
        r2 = lr.summarise(lines(decode=10))
        self.assertFalse(r2["gate"]["open"])
        self.assertLess(r2["gate"]["decode_share"]["d1"], 0.30)

    def test_d9_verdicts(self):
        d = lr.summarise(lines())["d9"]
        self.assertTrue(d["mmap"]["pass"])                          # 80 vs 100: 20 %
        self.assertAlmostEqual(d["mmap"]["pooled_gain"], 0.20)
        self.assertFalse(d["vectored-io"]["pass"])                  # 5 %
        self.assertFalse(d["parallel-row-groups"]["pass"])          # slower
        self.assertLess(d["parallel-row-groups"]["pooled_gain"], 0)
        self.assertTrue(d["dictionary-filter"]["pass"])             # against the point baseline: 60 %
        self.assertEqual(d["dictionary-filter"]["baseline"], "point-lookup-stats-only")
        self.assertNotIn("baseline", d)

    def test_a_candidate_slower_on_one_dataset_fails_even_with_a_pooled_gain(self):
        ex = [phases("d2", 1), variant("d2", "baseline", "baseline", 1, 10), variant("d2", "mmap", "baseline", 1, 11)]   # 10 % slower on d2
        d = lr.summarise(lines(extra=ex))["d9"]
        self.assertGreater(d["mmap"]["pooled_gain"], 0.10)
        self.assertFalse(d["mmap"]["pass"])
        self.assertAlmostEqual(d["mmap"]["worst"], -0.1)

    def test_a_variant_that_did_not_apply_is_left_out(self):
        ls = lines() + [{"kind": "variant", "dataset": "d1", "variant": "x", "baseline": "baseline", "run": 1, "threads": 1, "ms": None}]
        self.assertNotIn("x", lr.summarise(ls)["d9"])

    def test_a_dataset_without_a_profile_is_refused(self):
        with self.assertRaises(SystemExit):
            lr.summarise([variant("d1", "baseline", "baseline", 1, 5)])

    def test_the_report_names_the_gate_and_the_passing_candidates(self):
        text = lr.render(lr.summarise(lines()), 0.8)
        self.assertIn("### 8.11 Parquet read study", text)
        self.assertIn("**Gate: OPEN.**", text)
        self.assertIn("Passing candidates, shipped by C7 one commit each: dictionary-filter, mmap.", text)
        self.assertIn("load average at the start: 0.80", text.replace("Machine load average", "load average"))
        shut = lr.render(lr.summarise(lines(decode=10)))
        self.assertIn("**Gate: SHUT.**", shut)
        self.assertNotIn("Machine load", shut)

    def test_the_approximate_replay_is_said_so(self):
        text = lr.render(lr.summarise([phases("ice", 1, store="iceberg"), variant("ice", "baseline", "baseline", 1, 5)]))
        self.assertIn("Log replay is approximate where noted", text)
        self.assertIn("ice: floor", text)

    def test_lines_round_trip_and_a_bad_line_names_its_number(self):
        with tempfile.TemporaryDirectory() as t:
            p = Path(t) / "l.jsonl"
            p.write_text("\n".join(json.dumps(x) for x in lines()) + "\n\n", encoding="utf-8")
            self.assertEqual(len(lr.load_lines(p)), len(lines()))
            p.write_text('{"a":1}\nnot json\n', encoding="utf-8")
            with self.assertRaises(SystemExit) as c:
                lr.load_lines(p)
            self.assertIn(":2:", str(c.exception))

    def test_the_command_goes_through_the_heavy_gate_with_the_tag_and_properties(self):
        c = lr.command([("a", "/x"), ("b", "/y")], "/o/l.jsonl", 3, 4, "4g")
        self.assertTrue(c[0].endswith("heavy.sh"))
        for want in ["-Dtest=LakeReadBench", "-Dlake.test.groups=load", "-Dlake.test.excluded=", "-Dlake.bench.datasets=a=/x,b=/y",
                     "-Dlake.bench.out=/o/l.jsonl", "-Dlake.bench.runs=3", "-DargLine=-Xmx4g", "-o", "surefire:test@default-test"]:
            self.assertIn(want, c)
        self.assertTrue(any(x.startswith("-Dmaven.repo.local=") for x in c))

    def test_datasets_are_checked(self):
        with tempfile.TemporaryDirectory() as t:
            self.assertEqual(lr.parse_datasets([f"a={t}"])[0][0], "a")
            with self.assertRaises(SystemExit):
                lr.parse_datasets(["nopath"])
            with self.assertRaises(SystemExit):
                lr.parse_datasets([f"a={t}/missing"])
            with self.assertRaises(SystemExit):
                lr.parse_datasets([])

    def test_a_noisy_machine_refuses_to_run(self):
        orig = lr.load_average
        lr.load_average = lambda: 9.0
        try:
            with tempfile.TemporaryDirectory() as t, self.assertRaises(SystemExit) as c:
                lr.main(["run", "--dataset", f"a={t}", "--out", t + "/o"])
            self.assertIn("above 4", str(c.exception))
        finally:
            lr.load_average = orig


if __name__ == "__main__":
    unittest.main()
