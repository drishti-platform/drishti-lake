#!/usr/bin/env python3
# Copyright (c) 2026 Ashutosh Sinha <ajsinha@gmail.com>. All rights reserved.
# Drishti Lake. Proprietary: see the LICENSE file at the root of this repository.
"""The Parquet IO study (i12 C6): where the time of a Lake read goes, and which Java wins are worth shipping.

The measuring is java/lake-io/src/test/.../bench (StudyRun, tag `load`, left out of every normal build). This tool starts it on a quiet
machine and writes the report from its JSON lines; the report is the text of BENCHMARK.md section 8.11.

    python3 tools/bench/lake_reads.py run --dataset delta-10k=/path/to/delta/table --dataset iceberg-10k=/path/to/iceberg/table \
        --dataset frames-1m=/path/to/parquet/folder [--runs 3] [--threads 4] [--out DIR] [--heap 4g]
    python3 tools/bench/lake_reads.py report LINES.jsonl [--out REPORT.md] [--load-average 0.8]

What is timed, per dataset and run: the profile of a full read (log replay, footer, read = column chunks fetched and decompressed, decode =
pages to typed values, convert = values built into rows), and each D9 candidate over the same work (mmap, vectored IO, parallel row groups;
the dictionary filter against a point lookup with statistics only). Medians of the runs. Two answers come out:

  * D10 gate: decode is at least 30 % of the load time on EVERY dataset (the narrow share, decode alone; the wide share, read plus decode,
    is shown because a native decoder would take the decompression too).
  * D9: a candidate passes when its median gain is at least 10 % on the pooled time of all datasets and no dataset is more than 5 % slower.
"""
import argparse, json, os, shlex, statistics, subprocess, sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
HEAVY = Path.home() / ".cache" / "drishti-lanes" / "heavy.sh"
M2 = Path.home() / "drishti-bench-scratch" / "i12-core-io-m2"
DECODE_GATE = 0.30
D9_BAR = 0.10
D9_WORSE = -0.05
MAX_LOAD = 4.0
PHASES = ["replay", "footer", "read", "decode", "convert"]


def load_lines(path):
    """The JSON lines of one run, in order."""
    out = []
    for n, line in enumerate(Path(path).read_text(encoding="utf-8").splitlines(), 1):
        if line.strip():
            try:
                out.append(json.loads(line))
            except ValueError as e:
                raise SystemExit(f"{path}:{n}: not JSON ({e})")
    return out


def summarise(lines):
    """Medians per dataset: the phases, their shares, memory, and each candidate's time; then the gate and the D9 verdicts."""
    datasets = {}
    for l in lines:
        d = datasets.setdefault(l["dataset"], {"phases": [], "variants": {}})
        if l["kind"] == "phases":
            d["phases"].append(l)
        elif l["kind"] == "variant" and l.get("ms") is not None:
            d["variants"].setdefault(l["variant"], {"baseline": l["baseline"], "threads": l.get("threads", 1), "ms": []})["ms"].append(l["ms"])
    result = {"datasets": {}}
    for name, d in datasets.items():
        if not d["phases"]:
            raise SystemExit(f"dataset {name}: no profile line")
        med = {p: statistics.median(x[f"{p}_ms"] for x in d["phases"]) for p in PHASES}
        total = sum(med.values())
        first = d["phases"][0]
        entry = {"store": first["store"], "files": first["files"], "rows": first["rows"], "bytes": first["bytes"], "runs": len(d["phases"]),
                 "median_ms": med, "total_ms": total,
                 "share": {p: (med[p] / total if total else 0.0) for p in PHASES},
                 "decode_share": med["decode"] / total if total else 0.0,
                 "wide_share": (med["read"] + med["decode"]) / total if total else 0.0,
                 "heap_used_mb": statistics.median(x["heap_used_mb"] for x in d["phases"]),
                 "rss_mb": statistics.median(x["rss_mb"] for x in d["phases"]),
                 "replay_note": first.get("replay_note", ""), "replay_approximate": first.get("replay_approximate", False),
                 "variants": {v: {"baseline": x["baseline"], "threads": x["threads"], "median_ms": statistics.median(x["ms"]),
                                  "min_ms": min(x["ms"]), "max_ms": max(x["ms"])} for v, x in d["variants"].items()}}
        result["datasets"][name] = entry
    result["gate"] = gate(result)
    result["d9"] = d9(result)
    return result


def gate(result):
    """The D10 gate: open when the narrow decode share is at least 30 % on every dataset."""
    shares = {n: e["decode_share"] for n, e in result["datasets"].items()}
    return {"open": bool(shares) and all(s >= DECODE_GATE for s in shares.values()), "bar": DECODE_GATE, "decode_share": shares,
            "wide_share": {n: e["wide_share"] for n, e in result["datasets"].items()}}


def d9(result):
    """Per candidate: the pooled gain over its baseline, the worst dataset's gain, and whether it passes the bar."""
    names = sorted({v for e in result["datasets"].values() for v in e["variants"]})
    out = {}
    for v in names:
        base = None
        cand_sum = base_sum = 0.0
        per = {}
        for n, e in result["datasets"].items():
            if v not in e["variants"]:
                continue
            c = e["variants"][v]
            b = e["variants"].get(c["baseline"])
            if b is None or c["baseline"] == v:
                continue
            base = c["baseline"]
            cand_sum += c["median_ms"]
            base_sum += b["median_ms"]
            per[n] = (b["median_ms"] - c["median_ms"]) / b["median_ms"] if b["median_ms"] else 0.0
        if base is None:
            continue
        pooled = (base_sum - cand_sum) / base_sum if base_sum else 0.0
        worst = min(per.values())
        out[v] = {"baseline": base, "pooled_gain": pooled, "per_dataset": per, "worst": worst,
                  "pass": pooled >= D9_BAR and worst >= D9_WORSE}
    return out


def pct(x):
    return f"{x * 100:.1f} %"


def render(result, load_average=None):
    """The text of BENCHMARK.md section 8.11, generated from the lines."""
    g, ds = result["gate"], result["datasets"]
    o = ["### 8.11 Parquet read study", "",
         "Where the time of a Parquet read goes, per phase, and which Java read-path changes are worth keeping. Generated by "
         "`tools/bench/lake_reads.py report` from the JSON lines of `lake-io` `StudyRun` (tag `load`); medians of the runs; a warm file cache, so "
         "*read* is the copy and the decompression, not the disk.", ""]
    if load_average is not None:
        o += [f"Machine load average at the start: {load_average:.2f} (a run starts only at {MAX_LOAD:.0f} or below).", ""]
    o += ["| dataset | store | files | rows | MB | runs | replay | footer | read | decode | convert | total ms | heap MB | RSS MB |",
          "|---|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|"]
    for n, e in ds.items():
        m, s = e["median_ms"], e["share"]
        cells = " | ".join(f"{m[p]:.1f} ({pct(s[p])})" for p in PHASES)
        o.append(f"| {n} | {e['store']} | {e['files']} | {e['rows']:,} | {e['bytes'] / 1048576:.1f} | {e['runs']} | {cells} | {e['total_ms']:.1f} | "
                 f"{e['heap_used_mb']:.0f} | {e['rss_mb']:.0f} |")
    notes = sorted({f"{n}: {e['replay_note']}" for n, e in ds.items() if e["replay_approximate"]})
    if notes:
        o += ["", "Log replay is approximate where noted (a floor of the real replay): " + "; ".join(notes) + "."]
    o += ["", "**D10 gate (a native Parquet decoder).** It opens when decode is at least "
          f"{pct(g['bar'])} of the load time on every dataset. Decode alone, and read plus decode (what a native decoder with its own decompression would take):", "",
          "| dataset | decode | read + decode |", "|---|--:|--:|"]
    for n in ds:
        o.append(f"| {n} | {pct(g['decode_share'][n])} | {pct(g['wide_share'][n])} |")
    o += ["", f"**Gate: {'OPEN' if g['open'] else 'SHUT'}.** " + (
        "Decode is at least the bar on every dataset: C8 (the Rust decoder prototype) is built." if g["open"] else
        "Decode is under the bar on at least one dataset: C8 is not built and the i14 decoder item stays where it is."), ""]
    cands = result["d9"]
    o += ["**D9 candidates** (gain over the baseline of the same work; passes at "
          f"{pct(D9_BAR)} or more on the pooled time with no dataset more than {pct(-D9_WORSE)} slower):", "",
          "| candidate | against | pooled gain | worst dataset | " + " | ".join(ds) + " | verdict |",
          "|---|---|--:|--:|" + "--:|" * len(ds) + "---|"]
    for v, c in cands.items():
        per = " | ".join(pct(c["per_dataset"][n]) if n in c["per_dataset"] else "n/a" for n in ds)
        o.append(f"| {v} | {c['baseline']} | {pct(c['pooled_gain'])} | {pct(c['worst'])} | {per} | {'PASS' if c['pass'] else 'no'} |")
    passed = [v for v, c in cands.items() if c["pass"]]
    o += ["", "Passing candidates, shipped by C7 one commit each: " + (", ".join(passed) if passed else "none") + "."]
    return "\n".join(o) + "\n"


def parse_datasets(items):
    out = []
    for it in items:
        name, sep, path = it.partition("=")
        if not sep or not name or not path:
            raise SystemExit(f"--dataset is name=path, got '{it}'")
        if not Path(path).is_dir():
            raise SystemExit(f"dataset {name}: {path} is not a folder")
        out.append((name, str(Path(path).resolve())))
    if not out:
        raise SystemExit("give at least one --dataset name=path")
    return out


def load_average():
    return float(Path("/proc/loadavg").read_text().split()[0])


def command(datasets, lines_file, runs, threads, heap, m2=M2):
    """The Maven command of one study run (through the heavy gate), as a list."""
    spec = ",".join(f"{n}={p}" for n, p in datasets)
    return [str(HEAVY), "./mvnw", "-B", "-o", f"-Dmaven.repo.local={m2}", "-pl", "lake-io", "-Dtest=LakeReadBench",
            "-Dlake.test.excluded=", "-Dlake.test.groups=load", "-Dlake.test.forks=1", f"-DargLine=-Xmx{heap}",
            f"-Dlake.bench.datasets={spec}", f"-Dlake.bench.out={lines_file}", f"-Dlake.bench.runs={runs}", f"-Dlake.bench.threads={threads}",
            "test-compile", "surefire:test@default-test"]      # the default execution only: lake-io has a second one (the direct-memory soak)


def run(args):
    datasets = parse_datasets(args.dataset)
    load = load_average()
    if load > MAX_LOAD and not args.ignore_load:
        raise SystemExit(f"load average {load:.2f} is above {MAX_LOAD:.0f}: wait for a quiet machine (a noisy run is never reported)")
    out = Path(args.out).resolve()
    out.mkdir(parents=True, exist_ok=True)
    lines = out / "lake-reads.jsonl"
    if lines.exists():
        lines.unlink()
    env = dict(os.environ, TMPDIR=str(Path.home() / "drishti-bench-scratch" / "tmp"), HEAVY_TIMEOUT=args.timeout)
    for k in [k for k in env if k.startswith("DRISHTI_") and "__" in k]:
        del env[k]
    cmd = command(datasets, lines, args.runs, args.threads, args.heap)
    print("running:", " ".join(shlex.quote(c) for c in cmd), flush=True)
    rc = subprocess.run(cmd, cwd=ROOT / "java", env=env).returncode
    if rc != 0:
        raise SystemExit(f"the study failed (rc {rc}); lines so far in {lines}")
    after = load_average()
    report = out / "lake-reads-8.11.md"
    report.write_text(render(summarise(load_lines(lines)), load), encoding="utf-8")
    print(f"load average at start {load:.2f}, at end {after:.2f}; lines: {lines}; report: {report}")


def report(args):
    text = render(summarise(load_lines(args.lines)), args.load_average)
    if args.out:
        Path(args.out).write_text(text, encoding="utf-8")
    else:
        sys.stdout.write(text)


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    sub = ap.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("run", help="run the study on a quiet machine and write the report")
    r.add_argument("--dataset", action="append", default=[], metavar="NAME=PATH")
    r.add_argument("--runs", type=int, default=3)
    r.add_argument("--threads", type=int, default=4)
    r.add_argument("--heap", default="4g")
    r.add_argument("--timeout", default="90m", help="the heavy gate's cap for the job")
    r.add_argument("--out", default=str(Path.home() / "drishti-bench-scratch" / "i12-core-io-study"))
    r.add_argument("--ignore-load", action="store_true", help="run above the load limit (the smoke run only; never report such a run)")
    r.set_defaults(fn=run)
    p = sub.add_parser("report", help="write the section from a lines file")
    p.add_argument("lines")
    p.add_argument("--out")
    p.add_argument("--load-average", type=float)
    p.set_defaults(fn=report)
    args = ap.parse_args(argv)
    args.fn(args)


if __name__ == "__main__":
    main()
