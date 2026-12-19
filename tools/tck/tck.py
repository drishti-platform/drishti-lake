#!/usr/bin/env python3
# Copyright (c) 2026 Ashutosh Sinha <ajsinha@gmail.com>. All rights reserved.
# Drishti Lake. Proprietary: see the LICENSE file at the root of this repository.
"""The parity kit (design section 4): run tck/cases over a class path and write one canonical result line per case and store.

    python3 tools/tck/tck.py --out results.jsonl                      # this repository (built here: ./mvnw package first)
    python3 tools/tck/tck.py --classpath-file CP --runner R.java --out ref.jsonl   # the bridge (tools/split/make_reference.py)

A case (tck/cases/<area>/<name>.yaml) names its stores, its input files (text, the deterministic `pv` generator, or `fixture: <path under tck/fixtures>`), the loader's
configuration (with ${lake} and ${in}), its steps (load, undo, retention with their arguments) and the tables to read back. Each case
runs once per store in a fresh folder; the result has no time, id, path or size in it, so two runs compare byte for byte
(tools/split/compare_results.py)."""
import argparse, gzip, io, json, os, random, shutil, subprocess, sys, tarfile, tempfile, zipfile
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]
CASES = ROOT / "tck" / "cases"
FIXED_TODAY = "2026-11-20"        # a Friday: the day the reference results were frozen
JAVA_HOME = os.environ.get("LAKE_JAVA_HOME", "/usr/lib/jvm/java-21-openjdk-amd64")


def pv_lines(n, scenarios, dates, seed, start="2026-10-27", first=0):
    """Synthetic scenario-PV positions (the shape of the loader tests' PvData; not real data)."""
    import datetime as dt
    r = random.Random(seed)
    d0 = dt.date.fromisoformat(start)
    out = []
    for i in range(n):
        desk = ["DESK-RATES", "DESK-FX", "DESK-COMM", "DESK-CREDIT"][r.randrange(4)]
        doc = {"POSITION_ID": f"P-{1000000 + first + i}", "BUSINESS_DATE": str(d0 + dt.timedelta(days=i % dates)),
               "LEGAL_ENTITY": ["LE-NY", "LE-LDN", "LE-TKY"][r.randrange(3)], "DESK": desk,
               "TT_BOOK": f"BOOK-{desk[5:]}-{r.randrange(5)}", "TRADE_ID": 2000000 + i, "QUANTITY": r.randrange(2000) - 1000,
               "BASE_PV": round(r.gauss(0, 1e5), 2), "CCY": "EUR" if i % 7 == 0 else "USD",
               "COMMENT": 'café "quoted" line\nnext – ü' if i % 11 == 0 else "",
               "LEGS": [{"LEG": 1, "RATE": r.randrange(500) / 10000.0, "FLAGS": [True, False, None]}, {"LEG": 2, "NOTIONAL": 1.0e7}],
               "SCENARIO_PV": [None if (k + i) % 211 == 0 else round(r.gauss(0, 1e3), 4) for k in range(scenarios)]}
        out.append(json.dumps(doc, ensure_ascii=False, separators=(",", ":")))
    return out


def content(spec):
    """An input file's lines: literal text, or {pv: {n, scenarios, dates, seed, date?, first?}} (``first``: the first position's number, 0) (only lines of that date when given); with
    ``array: true`` the same rows as one JSON array, an element a line (the loader's JSON-array input)."""
    if isinstance(spec, str):
        return spec if spec.endswith("\n") else spec + "\n"
    g = spec["pv"]
    lines = pv_lines(g["n"], g.get("scenarios", 4), g.get("dates", 1), g.get("seed", 1), g.get("start", "2026-10-27"), g.get("first", 0))
    if "date" in g:
        lines = [l for l in lines if f'"BUSINESS_DATE":"{g["date"]}"' in l]
    if spec.get("array"):
        return "[\n  " + ",\n  ".join(lines) + "\n]\n"
    return "".join(l + "\n" for l in lines)


def write_input(work, name, spec):
    p = work / name
    p.parent.mkdir(parents=True, exist_ok=True)
    if isinstance(spec, dict) and "fixture" in spec:                 # a file of tck/fixtures, copied as it is (a Parquet file, which no text spec can make)
        shutil.copyfile(ROOT / "tck" / "fixtures" / spec["fixture"], p)
        return
    if isinstance(spec, dict) and ("tar" in spec or "zip" in spec):
        members = spec.get("tar") or spec.get("zip")
        if "tar" in spec:
            with tarfile.open(p, "w:gz" if name.endswith(("gz", "tgz")) else "w", format=tarfile.PAX_FORMAT) as t:
                for m, s in members.items():
                    b = content(s).encode()
                    ti = tarfile.TarInfo(m); ti.size = len(b); ti.mtime = 0
                    t.addfile(ti, io.BytesIO(b))
        else:
            with zipfile.ZipFile(p, "w") as z:
                for m, s in members.items():
                    z.writestr(zipfile.ZipInfo(m, (2026, 1, 1, 0, 0, 0)), content(s))
        return
    b = content(spec).encode()
    if name.endswith(".gz"):
        b = gzip.compress(b, mtime=0)
    elif name.endswith(".zst"):
        b = subprocess.run(["zstd", "-q", "-c"], input=b, capture_output=True, check=True).stdout
    p.write_bytes(b)


def write_foreign(store, lake, domain, spec):
    """Tables other engines wrote (a case's `foreign:` list, docs/DESIGN.md, shaped reads): tools/ci/foreign_tables.py writes the spec's tables by the
    store's own other writer (delta-rs, pyiceberg, plain JSON Lines) under uv with the pins of interop-pins.txt and foreign-pins.txt,
    offline first. Never skipped: without uv the case fails, naming it."""
    uv = shutil.which("uv") or str(Path.home() / ".local" / "bin" / "uv")
    pins = [l.strip() for f in ("interop-pins.txt", "foreign-pins.txt") for l in (ROOT / "tools" / "ci" / f).read_text().splitlines()
            if l.strip() and not l.startswith("#")]
    cmd = [x for p in pins for x in ("--with", p)] + ["python", "-I", str(ROOT / "tools" / "ci" / "foreign_tables.py"), store, lake, domain,
                                                      str(spec)]
    err = ""
    for offline in (["--offline"], []):
        p = subprocess.run([uv, "run", "--quiet", "--no-project"] + offline + cmd, capture_output=True, text=True, timeout=300)
        if p.returncode == 0:
            return
        err = p.stderr[-2000:]
    raise SystemExit(f"foreign tables for {store} at {lake} not written: {err}")


def subst(x, env):
    if isinstance(x, str):
        for k, v in env.items():
            x = x.replace("${" + k + "}", v)
        return x
    if isinstance(x, list):
        return [subst(i, env) for i in x]
    return x


MEM = "~mem"   # the matrix's memory row: a case's lake on mem:// (its result must equal the local one's, paths aside)
S3 = "~s3"     # the matrix's S3 row: a case's lake on s3:// (S3Mock in the runner, reached through the runtime's S3 settings)
REST = "~rest"   # the catalog rows (Iceberg only, the cases that list them under `catalogs:`): the table kept by a REST catalog in the runner, or by a JDBC catalog (PostgreSQL, --containers)
JDBC = "~jdbc"
ROW = {"mem": MEM, "s3": S3, "rest": REST, "jdbc": JDBC}
CATALOG_ROWS = ("rest", "jdbc")


def step(s, work, env, loader="java"):
    """One step of a case: {load|undo|retention|store: args}, {parallel: [steps]} (writers started together, their results in the
    order listed), {race: [steps]} (writers started together whose winner is not known: their results sorted) or {settled: [steps]}
    (writers started together, each that failed run again alone: only their final exits recorded). ``loader``: who runs
    its loads (the matrix's loader column: java, or python for the Python path; every other step is the Java tools')."""
    (op, arg), = s.items()
    if op in ("parallel", "race", "settled"):
        return {"op": op, "steps": [step(x, work, env, loader) for x in arg]}
    arg = arg or []
    if op == "load":
        cfg, error = "main", False
        if isinstance(arg, dict):
            cfg, arg, error = arg.get("config", "main"), arg.get("args", []), arg.get("error", False)
        out = {"op": op, "args": ["--config", str(work / f"{cfg}.yaml")] + subst(arg, env)}
        if error:
            out["error"] = True                                  # the failed load's reason (its summary's error) in the result
        if loader != "java":
            out["loader"] = loader
        return out
    out = {"op": op, "args": subst(arg, env)}
    if loader != "java" and op in ("undo", "retention"):
        out["loader"] = loader                                   # the Python path's command, which runs the Java tool
    return out


PYTHON = "^python"   # the matrix's Python row (LK-7): a case's loads by the Python path, its lake on the local disk, Delta (design 3.3)


PG_IMAGE = "postgres:17-alpine"          # the image java/lake-tck DbContainers pins
PG_USER, PG_PASSWORD, PG_DB = "lake", "lake-test", "lake"
PG_PASSWORD_ENV = "LAKE_TCK_PG_PASSWORD"


class Postgres:
    """The postgres row's server: one container of the pinned image on a free local port, started and removed by its id (no other
    container is touched); every case gets a schema of its own, so a case's tables are its own."""

    def __init__(self):
        name = f"lake-tck-pg-{os.getpid()}"
        p = subprocess.run(["docker", "run", "-d", "--rm", "--name", name, "-p", "127.0.0.1::5432", "-e", f"POSTGRES_USER={PG_USER}",
                            "-e", f"POSTGRES_PASSWORD={PG_PASSWORD}", "-e", f"POSTGRES_DB={PG_DB}", PG_IMAGE], capture_output=True, text=True)
        if p.returncode != 0:
            raise SystemExit("the postgres row needs docker: " + p.stderr[-500:])
        self.id = p.stdout.strip()
        port = subprocess.run(["docker", "port", self.id, "5432/tcp"], capture_output=True, text=True).stdout.split(":")[-1].strip()
        self.hostport = f"127.0.0.1:{port}"
        import time
        for _ in range(120):
            r = subprocess.run(["docker", "exec", self.id, "psql", "-U", PG_USER, "-d", PG_DB, "-tAc", "select 1"], capture_output=True, text=True)
            if r.stdout.strip() == "1":
                time.sleep(1)                                        # the image restarts its server once after initialising
                r = subprocess.run(["docker", "exec", self.id, "psql", "-U", PG_USER, "-d", PG_DB, "-tAc", "select 1"], capture_output=True, text=True)
                if r.stdout.strip() == "1":
                    return
            time.sleep(1)
        self.stop()
        raise SystemExit("the postgres container did not answer")

    def root(self, n):
        return f"postgresql://{self.hostport}/{PG_DB}/tck_{n}"

    def stop(self):
        subprocess.run(["docker", "rm", "-f", self.id], capture_output=True)


AS_IMAGE = "aerospike/aerospike-server:8.1.2.5"   # the image java/lake-tck DbContainers pins
AS_NAMESPACE = "test"


class Aerospike:
    """The aerospike row's server: one single-node container of the pinned image on a free local port, started and removed by its id. Its
    namespace is shared by every case: the runner empties it (a durable truncate) before each case."""

    def __init__(self):
        name = f"lake-tck-as-{os.getpid()}"
        p = subprocess.run(["docker", "run", "-d", "--rm", "--name", name, "--ulimit", "nofile=65536:65536", "-p", "127.0.0.1::3000", AS_IMAGE], capture_output=True, text=True)
        if p.returncode != 0:
            raise SystemExit("the aerospike row needs docker: " + p.stderr[-500:])
        self.id = p.stdout.strip()
        port = subprocess.run(["docker", "port", self.id, "3000/tcp"], capture_output=True, text=True).stdout.split(":")[-1].strip()
        self.hostport = f"127.0.0.1:{port}"
        import time
        for _ in range(120):
            r = subprocess.run(["docker", "exec", self.id, "asinfo", "-v", "status"], capture_output=True, text=True)
            if r.stdout.strip() == "ok":
                time.sleep(1)
                return
            time.sleep(1)
        self.stop()
        raise SystemExit("the aerospike container did not answer")

    def root(self, n):
        return f"aerospike://{self.hostport}/{AS_NAMESPACE}"

    def stop(self):
        subprocess.run(["docker", "rm", "-f", self.id], capture_output=True)


def jobs(cases, scratch, stores=None, storages=("local",), loaders=("java",), pg=None, asp=None, rest_port=None):
    out = []
    rows = [(f, s, "java") for f in cases for s in storages if "java" in loaders]
    if "python" in loaders:
        rows += [(f, "local", "python") for f in cases]
    for f, storage, loader in rows:
        c = yaml.safe_load(f.read_text(encoding="utf-8"))
        name = str(f.relative_to(CASES).with_suffix(""))
        for store in c.get("stores", ["delta", "iceberg", "files"] + (["postgres"] if pg else []) + (["aerospike"] if asp else [])):
            if stores is not None and store not in stores:
                continue
            if storage in CATALOG_ROWS and (store != "iceberg" or storage not in (c.get("catalogs") or [])
                                            or (storage == "jdbc" and pg is None) or (storage == "rest" and rest_port is None)):
                continue                                             # a catalog row: Iceberg, and only the cases that list it
            if store == "postgres" and (pg is None or storage != "local"):
                continue                                             # the database row: local storage only (a database is no folder)
            if store == "aerospike" and (asp is None or storage != "local"):
                continue                                             # as the postgres row
            # the ^python row runs on every store (S9): its loads go to the Java loader but for a Delta table, which the delta-rs path writes
            if storage != "local" and c.get("local-only"):
                continue                                             # the memory and S3 rows: every store (a local-only case says why)
            if storage in (c.get("not-on") or {}):
                continue                                             # a storage the case cannot run on, with the reason in the case
            cid = f"{name}@{store}" + ROW.get(storage, "") + (PYTHON if loader == "python" else "")
            work = scratch / cid.replace("/", "_").replace("~", "_").replace("^", "_")
            work.mkdir(parents=True)
            memory = f"tck{len(out)}" if storage == "mem" else ""
            remote = f"mem://{memory}" if memory else f"s3://tck/{len(out)}" if storage == "s3" else None
            if store == "postgres":
                remote = lake = pg.root(len(out))                    # the lake is a schema of the database; its root reads as the local lake's in the result
            elif store == "aerospike":
                remote = lake = asp.root(len(out))                   # the lake is the namespace; the runner empties it before each case
            else:
                lake = f"{remote}/lake" if remote else str(work / "lake")
            env = {"work": str(work), "lake": lake, "in": str(work / "in"), "store": store}
            for n, spec in (c.get("inputs") or {}).items():
                write_input(work / "in", n, spec)
            for f in c.get("foreign") or []:
                write_foreign(store, lake, f["domain"], work / "in" / f["spec"])
            configs = c.get("configs") or ({"main": c["config"]} if "config" in c else {})
            catalog = None
            if storage == "rest":
                catalog = {"catalog": "rest", "uri": f"http://127.0.0.1:{rest_port}", "warehouse": lake}
            elif storage == "jdbc":
                catalog = {"catalog": "jdbc", "url": f"jdbc:postgresql://{pg.hostport}/{PG_DB}", "user": PG_USER, "password-env": PG_PASSWORD_ENV,
                           "catalog-name": f"tck{len(out)}", "warehouse": lake}      # one catalog name per case: the rows of the others are other catalogs
            for k, y in configs.items():
                y = subst(y, env)
                if catalog:                                          # the loads go through the catalog: target.iceberg
                    doc = yaml.safe_load(y)
                    if isinstance(doc.get("target"), dict):
                        doc["target"]["iceberg"] = catalog
                        y = yaml.safe_dump(doc, sort_keys=False, allow_unicode=True)
                (work / f"{k}.yaml").write_text(y, encoding="utf-8")
            steps = [step(s, work, env, loader) for s in c["steps"]]
            dumps = []
            for t in c.get("tables", ["risk/scenario-pv"]):
                dom, tab = t.split("/")
                d = {"name": t, "format": store}
                d.update({"path": f"{lake}/{dom}/{tab}"} if store == "delta" else
                         {"root": lake, "domain": dom, "table": tab})
                if catalog:
                    d["catalog"] = catalog
                dumps.append(d)
            job = {"case": cid, "steps": steps, "dumps": dumps}
            if memory:
                job["memory"] = memory
            out.append((job, str(work), remote, storage))
    return out


def free_port():
    """A free loopback port for the REST catalog row (never one of the owner's: those are above 17000 and the kernel hands out 32768 upward)."""
    import socket
    with socket.socket() as sk:
        sk.bind(("127.0.0.1", 0))
        return sk.getsockname()[1]


def product_classpath():
    """This repository's loader and its run-time class path, packaged here (never installed)."""
    java = ROOT / "java"
    env = dict(os.environ, JAVA_HOME=JAVA_HOME)
    subprocess.run(["./mvnw", "-q", "-o", "package", "dependency:build-classpath", "-DskipTests", "-pl", "lake-load,lake-memory,lake-tck", "-am",
                    "-Dmdep.outputFile=target/tck-classpath.txt", "-Dmdep.includeScope=runtime"], cwd=java, env=env, check=True)
    return os.pathsep.join(dict.fromkeys(module_cp(java, "lake-load") + module_cp(java, "lake-memory")))


def s3_classpath():
    """The S3 row's addition: lake-tck (the S3 simulator, S3Mock, test support only), packaged with the rest by product_classpath()."""
    return os.pathsep.join(module_cp(ROOT / "java", "lake-tck"))


def python_command(scratch):
    """The Python path's command for the runner (-Dtck.python): the wheel built from python/ into the scratch folder, run by uv with the
    pins of tools/ci/interop-pins.txt and Polars (the path uses Polars when it is installed), offline first. The runner adds the step's
    command (load, undo, retention): the Python path's upkeep runs the Java tools through the product's class path (drishti_lake.java)."""
    uv = shutil.which("uv") or str(Path.home() / ".local" / "bin" / "uv")
    dist = scratch / "dist"
    subprocess.run([uv, "build", "--offline", "--quiet", "--wheel", "--out-dir", str(dist), str(ROOT / "python")], check=True)
    wheel = next(dist.glob("drishti_lake-*.whl"))
    pins = [l.strip() for l in (ROOT / "tools" / "ci" / "interop-pins.txt").read_text().splitlines() if l.strip() and not l.startswith("#")]
    withs = [x for p in pins + [str(wheel), "polars==2.1.0", "pyyaml"] for x in ("--with", p)]
    return [uv, "run", "--offline", "--quiet", "--no-project"] + withs + ["python", "-I", "-m", "drishti_lake"]


def module_cp(java, m):
    jar = next(j for j in sorted((java / m / "target").glob(m + "-*.jar")) if not j.name.endswith("-tests.jar"))
    return [str(jar)] + [p for p in (java / m / "target" / "tck-classpath.txt").read_text().strip().split(os.pathsep)
                         if not p.endswith("-tests.jar")]


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--out", required=True)
    ap.add_argument("--classpath-file", help="the class path to run over (default: this repository's built modules)")
    ap.add_argument("--runner", default=str(ROOT / "tools" / "tck" / "TckRunner.java"))
    ap.add_argument("--only", help="run the cases whose name starts with this")
    ap.add_argument("--storages", default="local,mem,s3,rest,jdbc",
                    help="local, mem, s3, rest, jdbc (comma separated; the reference: local; the host's kit has no memory or S3 row; rest and jdbc: the Iceberg catalog rows of "
                         "the cases that list them, jdbc with --containers)")
    ap.add_argument("--stores", help="run these stores only (comma separated; the reference: delta,iceberg); default every store a case names")
    ap.add_argument("--loaders", default="java,python",
                    help="java, python (comma separated; the reference: java): the Python row runs each Delta case's loads by the Python path")
    ap.add_argument("--containers", action="store_true", help="add the postgres and aerospike rows: every case that names them (by default every case) on a PostgreSQL and an Aerospike in docker")
    ap.add_argument("--today", default=FIXED_TODAY,
                    help="the business today every load takes (lake.business.today): the kit's results never depend on the day it runs; the reference's day by default")
    a = ap.parse_args(argv)
    cases = sorted(CASES.rglob("*.yaml"))
    if a.only:
        cases = [c for c in cases if str(c.relative_to(CASES)).startswith(a.only)]
    cp = Path(a.classpath_file).read_text().strip() if a.classpath_file else product_classpath()
    scratch = Path(tempfile.mkdtemp(prefix="lake-tck-", dir=os.environ.get("LAKE_TCK_TMP")))   # the caller's scratch folder
    pg = asp = None
    try:
        loaders = a.loaders.split(",")
        wanted = set(a.stores.split(",")) if a.stores else None
        pg = Postgres() if a.containers and (wanted is None or "postgres" in wanted or "iceberg" in wanted) else None
        asp = Aerospike() if a.containers and (wanted is None or "aerospike" in wanted) else None
        storages = a.storages.split(",")
        rest_port = free_port() if "rest" in storages else None
        js = jobs(cases, scratch, wanted, storages, loaders, pg, asp, rest_port)
        java = str(Path(JAVA_HOME) / "bin" / "java")
        results = []
        # one runner for the local and memory rows; the S3 row in its own, with the simulator's class path (never on the others')
        for group in ("plain", "s3"):
            mine = [j for j in js if (j[3] in ("s3", "rest")) == (group == "s3")]      # the s3 group: lake-tck's class path (S3Mock, the REST catalog) beside the product's
            if not mine:
                continue
            jf, rf, log = scratch / f"jobs-{group}.jsonl", scratch / f"results-{group}.jsonl", scratch / f"runner-{group}.log"
            jf.write_text("".join(json.dumps(j) + "\n" for j, _, _, _ in mine), encoding="utf-8")
            extra = [f"-Dtck.python={json.dumps(python_command(scratch))}"] if any(j[0]["case"].endswith(PYTHON) for j in mine) else []
            run_cp = cp
            if group == "s3":
                run_cp = cp + os.pathsep + s3_classpath()
                if any(j[3] == "s3" for j in mine):
                    extra += [f"-Dtck.s3={scratch / 's3mock'}"]
                if any(j[3] == "rest" for j in mine):
                    extra += [f"-Dtck.rest={rest_port}"]
            with open(log, "w") as lf:      # (the log of the runner is read when the run fails; LAKE_TCK_DEBUG=1 adds each failed case's stack)
                if os.environ.get("LAKE_TCK_DEBUG"):
                    extra = extra + ["-Dtck.debug=1"]
                if pg is not None:
                    extra = extra + ["-Dpostgres.user=" + PG_USER, "-Dpostgres.password-env=" + PG_PASSWORD_ENV,
                                     f"-Dtck.pg.url=jdbc:postgresql://{pg.hostport}/{PG_DB}"]
                if asp is not None:
                    extra = extra + [f"-Dtck.as.root={asp.root(0)}", f"-Dtck.as.host={asp.hostport}"]
                p = subprocess.run([java, "-Xmx2g", f"-Djava.io.tmpdir={scratch}", f"-Dlake.business.today={a.today}"] + extra
                                   + ["-cp", run_cp, a.runner, str(jf), str(rf)],
                                   cwd=scratch, stdout=lf, stderr=subprocess.STDOUT, env=dict(os.environ, LAKE_BUSINESS_TODAY=a.today, **{PG_PASSWORD_ENV: PG_PASSWORD}))
            if os.environ.get("LAKE_TCK_DEBUG"):
                shutil.copy(log, Path(os.environ.get("LAKE_TCK_TMP", "/tmp")) / f"tck-runner-{group}.log")
            if p.returncode != 0:
                print(f"the runner ({group}) failed:\n" + log.read_text()[-4000:], file=sys.stderr)
                return 1
            results += rf.read_text(encoding="utf-8").splitlines()
        works = {j["case"]: (w, m) for j, w, m, _ in js}
        lines = {}
        for l in results:
            r = json.loads(l)
            text = json.dumps(r, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
            work, remote = works[r["case"]]
            text = text.replace(work, "${work}").replace(str(scratch), "${tmp}")
            if remote:
                text = text.replace(remote, "${work}/lake" if remote.startswith(("postgresql:", "aerospike:")) else "${work}")   # a memory, S3 or database lake's root reads as the local one's
            lines[r["case"]] = text
        Path(a.out).write_text("".join(lines[k] + "\n" for k in sorted(lines)), encoding="utf-8")
        bad = [k for k in sorted(lines) if json.loads(lines[k])["status"] != "ok"]
        print(f"{len(lines)} results -> {a.out}" + (f"; errors: {bad}" if bad else ""))
        return 0
    finally:
        if pg is not None:
            pg.stop()
        if asp is not None:
            asp.stop()
        shutil.rmtree(scratch, ignore_errors=True)

if __name__ == "__main__":
    sys.exit(main())
