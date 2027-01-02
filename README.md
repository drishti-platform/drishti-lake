---
# Copyright (c) 2026 Ashutosh Sinha <ajsinha@gmail.com>. All rights reserved. Drishti Lake. Proprietary: see LICENSE.
name: Drishti Lake
summary: >-
  A Java library and a Python package that load and read Delta, Iceberg, plain-file, PostgreSQL and Aerospike lakes as one lake: the lake
  file, the loader and its inbox, retention, undo and relocation, the read API, data contracts and an in-memory lake, on the official
  libraries, with a parity kit that holds every store to the same behaviour.
coordinates: {groupId: com.ash.drishtiplatform.lake, package: com.ash.drishtiplatform.lake, python: drishti_lake}
java: 25
python: 3.13 (minimum 3.11)
modules: [lake-bom, lake-api, lake-io, lake-contracts, lake-config, lake-delta, lake-iceberg, lake-files, lake-memory, lake-rowstore, lake-postgres, lake-aerospike, lake-load, lake-tck, lake-guards]
depends-on: [Drishti Tools (com.ash.drishtiplatform.tools), delta-kernel, iceberg-core, parquet, AWS SDK 2, the PostgreSQL JDBC driver, the Aerospike Java client; Python: deltalake, pyarrow, pyyaml, jsonschema]
commands: {build: "cd java && ./mvnw clean verify", check: "python3 tools/ci/check.py", tck: "python3 tools/tck/tck.py --out results.jsonl"}
docs: [docs/GUIDE.md, docs/DESIGN.md, docs/TCK.md, docs/POSTGRES.md, docs/BUILD_AND_IDE.md, docs/BENCHMARK.md, docs/ROADMAP.md]
licence: proprietary (LICENSE)
---

<p align="center"><picture><source media="(prefers-color-scheme: dark)" srcset="brand/drishti_lake-logo.svg"><img src="brand/drishti_lake-logo-light.svg" alt="Drishti Lake" width="330"></picture></p>

# Drishti Lake

> Part of **Drishti 2027.1**, limited availability (internal and partner sites): [release page](https://github.com/drishti-platform/drishti-platform/releases) · [known limitations](https://github.com/drishti-platform/drishti/blob/main/docs/KNOWN_LIMITATIONS.md).

<p align="center"><b>One lake. Every store.</b></p>

**Delta, Iceberg, plain files, PostgreSQL and Aerospike, loaded and read as one lake.**

Drishti Lake is the data-lake layer a risk or analytics system needs to keep its lake right. One library reads a lake file; writes and reads
Delta and Iceberg tables through the official libraries (Delta Kernel, iceberg-core, Parquet), plain JSON Lines day files, and PostgreSQL and
Aerospike tables through the same interface; loads JSON Lines (plain, gzip, zstd, zip, tar) and Parquet files concurrently; takes hand-overs from an inbox (`.ready` files, routed to the lake of the kind's connector); and keeps tables healthy
(retention, delete by date, undo of a load, relocation, and one maintenance command for every store: compaction, checkpoint, vacuum). The
five stores (Delta, Iceberg, files, PostgreSQL, Aerospike) are **feature-identical**,
and a parity kit proves it case by case. It is not a query engine and not a catalog service.

Author: Ashutosh Sinha. Proprietary. All rights reserved (see [LICENSE](LICENSE)).

## Version 0.11.4

Drishti Lake 0.11.4 is the lake of Drishti s16 (framework 2.9.11.i16, Drishti Risk 0.7.2). A host's scheduler can drive the data inbox
(`DataInbox.startDriven()`) and the in-memory lake's refills (`MemoryLake.startDriven()`), so the lake keeps no clock of its own inside a server
that has one scheduler. Loads, archive caps and stores are unchanged; see [docs/GUIDE.md](docs/GUIDE.md).

## What it is made of

| Part | What it does |
|---|---|
| `lake-api` | the facade (`LakeRuntime`, `LakeOptions`), the SPI (`TableStore`, `StorageProvider`, `LakeCatalog`, `Capabilities`) and the read API (`LakeReader`, `TableSnapshot`) |
| `lake-io` | storage (local disk, S3 with TLS and proxies), ranged reads, cached Parquet footers, codecs |
| `lake-config` | the lake file: tables, roots, partitions, locations, checks, and `managed:` (a lake Drishti writes to, or a source root it only reads) |
| `lake-delta`, `lake-iceberg`, `lake-files` | the three file stores, each on local disk, S3 and memory; Iceberg catalogs: files, REST, S3 Tables, Glue |
| `lake-rowstore` | the segment log both database stores keep a table in: each commit lists the row segments it adds and removes, with an optimistic check on the head; atomic commits, undo by load id, versions and time travel, compaction and the sweep with the retention |
| `lake-postgres`, `lake-aerospike` | the two database stores on that log (`format: postgres` or `aerospike`, with a `database:` block in the lake file): loaded, read, undone, retained and maintained like the file stores; a PostgreSQL version is also one SQL relation for a host's aggregate push-down |
| `lake-load` | the loader (archives, child kinds, modes, rejects), undo, retention, check, and the inbox (`.ready` hand-over, ledger, routes) |
| `lake-memory` | the in-memory lake (`mem://`) with a hard cap, retention and a replenish source |
| `lake-contracts` | data contracts: the reader and the row checker |
| `lake-tck`, `lake-guards` | test support (S3 simulator, delta-rs runner, the reachable database fixtures) and the repository's guards |
| `python/drishti_lake` | the Python path: the loader for Delta on the same configuration, contracts, a front for the Java tools |
| `tck/`, `tools/` | the parity kit (cases as data, reference results), its runner, the checks, the release and benchmark scripts |

## Where it fits the Drishti platform

Lake is the third product of the platform build. The platform's `build_all.py` (and its IntelliJ launcher `platform-clean-install`) builds
**Drishti Tools -> Drishti Rachana -> Drishti Lake -> Drishti** in order and installs each product's jars into the local Maven repository
(`~/.m2/repository/com/ash/drishtiplatform/lake/`, Windows `C:\Users\<user>\.m2\repository\com\ash\drishtiplatform\lake\`) before the next one builds. Lake builds against the released Drishti Tools
(`com.ash.drishtiplatform.tools`); Drishti, the Drishti API and Drishti Risk build against Lake, each from its **release tag**, never a branch. The versions
that go together are in the index repository's [COMPATIBILITY.md](https://github.com/drishti-platform/drishti-platform/blob/main/COMPATIBILITY.md). The Python package `drishti_lake` runs the
loader for Delta on the same lake file and holds the data contracts.

## Requirements

| Need | Version | For |
|---|---|---|
| JDK | 25 (the build refuses any other) | the Java build (`java/mvnw` downloads Maven); a program that uses the library runs on Java 25 with `--enable-native-access=ALL-UNNAMED` |
| Python | 3.13 (3.11 is the package's minimum) | the Python package, the parity kit, the checks |

Python needs `deltalake`, `pyarrow`, `pyyaml` and `jsonschema`. Drishti never makes a virtual environment: install them into the Python you choose
(`python3 -m pip install -e python pytest`; Windows `py -3.13 -m pip install -e python pytest`).

## Build and test on its own

| | Linux / macOS | Windows |
|---|---|---|
| every module, test and guard | `cd java && ./mvnw clean verify` | `cd java` then `mvnw.cmd clean verify` |
| compile and package only | `./mvnw clean verify -DskipTests` | `mvnw.cmd clean verify -DskipTests` |
| one module and what it needs | `./mvnw clean verify -pl lake-load -am` | `mvnw.cmd clean verify -pl lake-load -am` |
| the Python tests | `python3 -m pytest -q python/tests` (build first: they run the Java loader) | `py -3.13 -m pytest -q python\tests` |
| the parity kit (TCK) | `python3 tools/tck/tck.py --out results.jsonl` | `py -3.13 tools\tck\tck.py --out results.jsonl` |
| the whole check: build, delta-rs interop, Python tests, the parity kit twice and its gates | `python3 tools/ci/check.py` | `py -3.13 tools\ci\check.py` |
| install a release (on its tag only) | `git checkout vX.Y.Z && cd java && ./mvnw clean install -DskipTests` | `mvnw.cmd clean install -DskipTests` |

Never `install` from a working tree into `~/.m2`.

## Build and run in the IDE

Every launcher is checked in under `run-configs/` at the repository root (`*.run.xml`, named `Lake: <verb> <what>`). Open the **repository root** in
IntelliJ IDEA or PyCharm (in IntelliJ link `java/pom.xml`; `python/` is the Python package); both read the same files. JDK 25 is the project SDK.

| IDE | Opens | Launcher groups |
|---|---|---|
| **IntelliJ IDEA** | the repository root, `java/pom.xml` linked | **IntelliJ-lake-build** (build all), **IntelliJ-lake-test** (test), **IntelliJ-lake-check** (run check, CLI), **IntelliJ-lake-run** (run loader, CLI; give it your own `--config`), **IntelliJ-lake-install** (install release, tag only) |
| **PyCharm** | the repository root; mark `python/` as sources, choose a Python 3.13 interpreter with the package's dependencies | **PyCharm-lake-test** (test Python, test TCK), **PyCharm-lake-check** (check all, maintain release plan (dry run)) |
| **VS Code** | `drishti-lake.code-workspace` | Maven tasks, the TCK and the check; Run and Debug for `LakeLoad`, `LakeCheck` and the TCK |

Steps, the Windows `PKIX path building failed` fix and the install order: [docs/BUILD_AND_IDE.md](docs/BUILD_AND_IDE.md).

## Documents

| Document | What |
|---|---|
| [docs/GUIDE.md](docs/GUIDE.md) | how to use it: the stores and the lake file, the loader and the inbox, the read API, data contracts, the Python package; tutorials with their commands |
| [docs/DESIGN.md](docs/DESIGN.md) | why it is shaped so: positioning, the rules of the design, shaped reads of foreign tables |
| [docs/POSTGRES.md](docs/POSTGRES.md) | read a lake's Delta (or Iceberg) tables from PostgreSQL in place with pg_duckdb |
| [docs/TCK.md](docs/TCK.md) | the parity kit: cases, matrix, gates, and what a backend author implements |
| [docs/BUILD_AND_IDE.md](docs/BUILD_AND_IDE.md) | prepare, build, install from a tag, IntelliJ, PyCharm, VS Code, Windows |
| [docs/BENCHMARK.md](docs/BENCHMARK.md) | the benchmark runs |
| [docs/ROADMAP.md](docs/ROADMAP.md) | the open items of the design |
| [java/README.md](java/README.md), [java/SPLIT_EXEMPTIONS.md](java/SPLIT_EXEMPTIONS.md) | the reactor and what the code still owes its first host (the guards read it) |
| [tools/split/README.md](tools/split/README.md) | the reference-comparison tools |
| [docs/contracts/](docs/contracts/README.md) | generated sample contract pages |
| [CHANGELOG.md](CHANGELOG.md) | what changed when |
