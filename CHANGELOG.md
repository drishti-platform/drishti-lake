<!-- Copyright (c) 2026 Ashutosh Sinha <ajsinha@gmail.com>. All rights reserved. Drishti Lake. Proprietary: see LICENSE. -->
# Changelog

Entries are written per release; unreleased work is listed first.

## Unreleased (i12)

- **A pack's tables are found under every lake plugin name (i12).** `PackEntry` read only connectors of plugin `delta` or `iceberg`; a pack that says `plugin: lake` (or `postgres`, `aerospike`) named no tables, so a load named by its table did not find its kind.
- **Libraries (i12).** Jackson 2.23.1 (BOM), Logback 1.5.38 (S3Mock test pins).
- **JUnit 6.1.3 (i12).** Jupiter and Platform share one number (6.1.3) in every build; test sources changed only where the compiler or a test said so.
- **Java 25 only (i12).** The build needs Java 25 (`maven.compiler.release` 25, enforcer `[25,26)`, maven-compiler-plugin 3.14.1); Java 21 is no longer supported. The tools' default JDK (`LAKE_JAVA_HOME`), the VS Code workspace (JavaSE-25) and the docs say Java 25. `api-surface.txt` names `sealed` on `load.LoadInput` and `spi.Expr` (Java 25 prints it; the API is unchanged). `ChunkPool` frees chunks by closing their own FFM arena instead of `sun.misc.Unsafe.invokeCleaner`; the chunks still count against `-XX:MaxDirectMemorySize` (read, with the JVM's other options, in one internal place, `lake.memory.internal.JvmOptions`, for the chunk pools and the host checks). Test JVMs run with `--enable-native-access=ALL-UNNAMED` (the native compression libraries).
- **Library versions (i12, latest patch/minor on Java 25).** Plugins (compiler 3.16.0, surefire 3.7.0, jar 3.5.1, resources 3.5.0, install 3.2.0, enforcer 3.7.0), AWS SDK 2.61.4, Caffeine 3.3.1, PostgreSQL JDBC 42.7.15, Aerospike client 10.6.0, commons-io 2.22.0, commons-lang3 3.22.0, commons-codec 1.23.0, SnakeYAML 2.7, slf4j 2.0.20, zstd-jni 1.6.0-2, lz4-java 1.16.0, snappy-java 1.1.10.12, netty 4.1.142, httpclient5 5.7 / httpcore5 5.5.1. With httpclient5 5.7 `tls.verify-hostname: false` on an S3 endpoint turns off JSSE's own name check too (policy CLIENT with the no-op verifier); with the check on, nothing changed. The storage stack moves in its own steps (next item).
- **Storage stack (i12).** Parquet 1.18.0 to 1.18.2, Hadoop client 3.4.3 to 3.5.0, Delta Kernel 4.4.0 to 4.5.0, Apache Iceberg 1.10.1 to 1.12.0. Every table feature is unchanged (Delta protocol reader 1 / writer 2, Iceberg format version 2, the same table properties), and tables written on the new versions are read by the released ones (row for row). Iceberg 1.12 maps a nanosecond Parquet timestamp to its format-version 3 type; Drishti's loose Parquet reader still reads it in microseconds (unchanged).
- **Iceberg catalog rows in the parity kit (i12 S-c).** A case lists `catalogs: [rest, jdbc]` and also runs as `<case>@iceberg~rest` (an Iceberg REST catalog in the runner: `RestCatalogServer` in `lake-tck`, iceberg-core's own `CatalogHandlers` over an in-memory catalog) and, with `--containers`, `<case>@iceberg~jdbc` (the standard `iceberg_tables` rows in the PostgreSQL container, one catalog name per case); the loads go through `target.iceberg` and the dump reads through the catalog; each equals its Delta case. New cases `catalog/commit-through-catalog` (create, replace a date, append once) and `table/iceberg-format-v3-refused` (a format-version 3 column type is refused by name); `load/two-dates` joins the catalog rows. The foreign-table writer can state version 3 (`"format-version": 3`, `"v3-types"`) although pyiceberg cannot write it.
- **One home for the store guides (i12 S-c).** The operator text for the PostgreSQL and Aerospike lakes (their lake files, credentials, loading, consistency, maintenance) leaves `docs/GUIDE.md`; it lives in the Drishti guides (`docs/guides/stores/`), which GUIDE.md now points to. GUIDE.md keeps what the library keeps (layouts, the read API). `docs/POSTGRES.md` (a Delta lake read from PostgreSQL with pg_duckdb) stays: no Drishti guide holds it, and two of them link to it.
- **Parity kit: `write/crash-between-files-and-commit` no longer runs on the memory row (i12).** Its 3 `~mem` rows (Delta, Iceberg, files) are removed: a memory store dies with its process, so a load killed before its commit is not a property of `mem:`, and the rows had only recorded an error text (the held load is a second process, which cannot reach the runner's memory store). A `hold-load` that does not hold now fails its case.
- **Parity kit: racing writers (i12).** Writers that race start from the same table version (a start barrier, Java and Python), so `concurrent/one-date-four-replaces` has one winner on every row.
- **`check.py` (i12).** It runs the kit's stability, coverage and reference steps even when an earlier step is red; any red still fails the check.
- **`lake check` reads a connector file as the host's.** The connector files `lake demo` writes name the demo lake's root through the host's setting (`${DRISHTI_DELTA_ROOT:${lake.data.dir:${drishti.data.dir}}/delta/demo}`); the check refused them (`${drishti.data.dir} is a host's setting`) and a fresh demo lake did not check clean. A connector file's references are the host's own: the check keeps them as written and reads only the lake a connector names. A lake file still refuses the host's names.
- **Python guide: reading through the server and the hot memory (i12 H14).** `docs/GUIDE.md` documents `drishti_lake.source` (`connect`, `Table.columns`, `vectors`, `known_at`, the `flight` and `mapped` transports, the hand-over and its release code) and `drishti_lake.hot.Hot`.
- **A lake's format as one variable (i12 ruling A5).** A lake file may state `format: ${lake.format:delta}` once; every table without its own `format:` inherits it, and a load that names the same store agrees with it (tests: `LakesTest`, `LoadConfigFormatAgreeTest`). A table's own pin is still refused against a differing load.
- **Aerospike: a full server write queue is waited out (i12 S-b).** A batch write the server refuses with DEVICE_OVERLOAD (its write queue is full, the client writes faster than the device) is sent again with a growing pause (50 ms to 2 s, 2 minutes of patience), and so is a directory record; any other refusal stays an error. Found by the store stack's 5.7 million row demo lake on a real server. Test: `AsSegmentOverloadTest`.
- **The Parquet read study (code).** `tools/bench/lake_reads.py` and `lake-io` `StudyRun` (tag `load`, left out of every build by default) time where a Parquet read goes (log replay, footer, read, decode, convert) on a Delta table, an Iceberg table or a folder of files, and the Java candidates (mmap, vectored IO, parallel row groups, the dictionary filter against a point lookup); `lake_reads.py report` writes BENCHMARK.md section 8.11 from the JSON lines, with the decode-share gate and the 10 % verdicts. Test code and a tool only: no change to a read path.
- **`ThroughputTest` no longer depends on the core count (i12 kit).** The 192 MB heap child of the bounded-memory case runs with 4 parsers, 2 readers and 2 writers (the default is one parser per core, so a loaded 24-core machine shared 192 MB over 24 parsers and died with OutOfMemoryError); the bound under test is still the 32 MB budget, with the same equal-table assertion.

- **Parquet files are an input and an output format.** A `.parquet` file is a load input like a `.jsonl`: `source.files` takes it (its name carries the table and the business date, `trade.2026-09-30.parquet`), the loader turns each row into the one JSON line the row rule says it means, and every store (Delta, Iceberg, files, PostgreSQL, Aerospike) and the Python path load the same rows. The schema is the file's own, read from its footer (columns by Parquet field id when every field has one, else by name); the types are those of `ShapedDocument` (the lake's one rule from a typed row to JSON). A UINT64, FLOAT16 or INTERVAL column, a repeated field that is not a LIST or MAP, and a file whose fields have ids only in part are refused by name before a row is read. The load report counts what a Parquet input costs in fidelity: NaN and infinity read as null, nanosecond values cut to microseconds (a floor), decimal columns wider than 15 digits (stored as doubles in a document, as a JSON Lines input with the same numbers is).
- **`parquet`, the tool.** `python -m drishti_lake parquet ...` and `com.ash.drishtiplatform.lake.load.ParquetTool`: `to-jsonl IN OUT|-` (a Parquet file as JSON Lines, to a file, `.gz`, or standard output), `to-parquet IN OUT [--codec zstd|snappy|gzip|uncompressed] [--row-group-mb N] [--sample N]` (JSON Lines as a Parquet file with Iceberg field ids, the schema inferred over the whole file unless `--sample` is given; a line that does not fit is refused with its file, line and field and leaves no partial file), `columns IN`. `ParquetFiles` is the Java API. The Python loader reads a `.parquet` input through this tool (it needs `LAKE_CLASSPATH`).
- **One rule for foreign reads too.** `ShapedDocument` reads NaN and infinity as null and refuses a timestamp whose year is outside 1 to 9999, for every foreign table it shapes; the Iceberg reader reads UINT32 as an unsigned number.
- **A Parquet file rewritten in place is read again.** The footer cache is keyed on path, length and the file's modification time (`ParquetInput.Stamped`), so a rewrite of the same length no longer reads the old footer; an Iceberg table's own immutable data files keep path and length.
- `FileDates` accepts `parquet` as a format; the extensions listed in its refusals now include `.parquet`.
- The parity kit has the input form `{fixture: <path under tck/fixtures>}` and the cases `inputs/parquet-and-jsonl-twins`, `inputs/parquet-types`, `inputs/parquet-refused`: a Parquet file and its JSON Lines twin give the same rows on every store, storage and loader.
- **Capability gap rows are frozen per release (i12 B2 ruling).** `tck/capabilities-released.txt` names the capabilities and gap rows of the last tag (v0.10.0; written only by the release step, `tools/release/capabilities_released.py`); `StoreCapabilitiesTest` fails on a new row for a listed capability. Each row in `tck/capabilities.yaml` says `rows: same` or `rows: differ` (a `differ` row needs `closes:` or `nature: true`); the header and the test's text now say what the list does (it no longer claims to only shrink before v1.0.0).

- **The release of a mapped hand-over is matched by code (i12 S7).** The client compares the refusal's code with the `releaseCode` the hand-over named, no longer the server's words.

- **Python source: a refused release of a mapped hand-over is no longer ignored (i12).** The redeem that releases the host's hold on a mapped file answers "not a Flight ticket" when it worked (the server releases first); any other refusal now raises a `RuntimeWarning` naming the kind and saying the server keeps the hold until the ticket expires. Tests: `test_source.py`.

- **Fix (i12): a load by `target.path` inside an unmanaged lake's root is refused again.** The call to `refuseUnmanagedRoot` was dropped by the W1 loader-options refactor (84f5728); restored. Test: `LakeFileLoadTest.anUnmanagedLakeIsNeverLoadedInto`.

- **`known_at` is an instant (i12).** `Table.fetch/columns/documents/vectors(known_at=...)` send a UTC ISO-8601 instant (`2026-11-30T12:00:00Z`; a timezone-aware datetime is turned to UTC, a naive one is UTC); a bare date is refused in words, as the server refuses a text that is no instant. Test: `test_known_at_is_sent_as_a_utc_instant_and_a_bare_date_is_refused_in_words`. `ids` on a kind with a composite key stay refused in words (the source design defines no composite id).

- **Python source: the hand-over route for out-of-process clients (i12).** With transport `mapped` and no worker context, `drishti_lake.source` asks `POST /api/v1/sources/{kind}/handover` (`on`, `columns`, `vectors`) as the caller and redeems the single-use ticket once (a mapped file is read as a view; a Flight ticket through Flight); the server's refusal comes back in its words. The worker-context callable stays the in-process route. Tests: `test_source.py`.

- **One load-mode word list (i12, queue ruling 2).** The mode is `replace-date`; `LoadModes.canonical(word)` (lake-load) is the one place that resolves it, called by `LoadConfig`, `ReadyNote` (so the Upload form and the `.ready` file), `DataLoadSettings` (`default-mode`), `ReadyChecks` and the route report (`Cycle`). `replace` and `overwrite-dates` are old words: accepted with one WARN line ("old word for replace-date; refused from i14"), refused from i14 (retire list); an unknown word is refused naming `append`, `replace-date` and `overwrite-partitions`. The Python loader mirrors it (`config.canonical_mode`), held equal by the case `load/old-mode-words`. Help, docs, the Upload form, samples and generated `.ready` files write `replace-date` only; `ReadyRule.Input.mode()` is now `append`/`replace-date`/`overwrite-partitions` (Banking's `VarReadyRule` follows). Tests: `LoadModesTest`.

- **`load --engine auto` is the Java loader for every store, Delta included.** delta-rs runs only on an explicit `--engine python` (Delta only); no jar is refused in words naming `--engine python`, never a silent fallback.

- **W1 (i12): upkeep behind one seam.** `StoreUpkeep` (one class per store: Delta, Iceberg, Files, PostgreSQL, Aerospike) answers row retention, dropped dates, relayout/compact/checkpoint/vacuum, table discovery and undo; `LakeMaintain`, `LakeRetention` and `LakeUndo` ask `Stores.upkeep(format)` and name no format. `FormatLiteralGuardTest` keeps format literals out of every other load class (LakeCheck, LoadConfig, Loader remain on a shrink-only list until the options seam).

- **The store is per table on the read side.** `ConnectorLake.expand` gives a `plugin: lake` connector the common format of its tables (a table may say a format other than its lake's; before, the lake's format won and an Iceberg table inside a Delta lake was opened as Delta). Tables of two stores in one connector are refused in words: `connector X reads tables of two stores (delta: a; iceberg: b): one connector per store`. `LakesTest.aLakeConnectorOpensTheStoreOfItsTablesAndNeverTwoStores`.

- **Iceberg catalog `jdbc`.** `catalog: jdbc` (lake file `catalog: {type: jdbc, url, user, password-env, catalog-name, warehouse}`; the password is only ever the NAME of an environment variable) opens iceberg-core's own `org.apache.iceberg.jdbc.JdbcCatalog` with Drishti's file access (`catalog/JdbcCatalog.java`): the standard `iceberg_tables` and `iceberg_namespace_properties` rows of a PostgreSQL database, a commit being a compare-and-swap of a table's metadata location, so any other engine on the same rows reads and writes the same tables. `JdbcCatalogInteropTest` (containers part): Drishti commits and iceberg-core's catalog reads, a table the other client created is listed and loaded, another catalog name is another catalog. Hive Metastore and the native Glue/DynamoDB catalogs stay refused by name (the refusal now lists hadoop, rest, s3tables or jdbc): use their REST endpoints. Not yet a kit storage row (`@iceberg~jdbc`).

- **The parity kit deletes Iceberg rows as Spark does, and reads a table whose partition spec evolved.** `delete-row` writes an Iceberg position-delete file with iceberg-core's own writer and one row-delta commit (`lake-tck` `IcebergRowDelete`, test support only), so `read/deleted-rows-not-read` and `read/day-stamp-sees-deleted-rows` now run on Iceberg and give Delta's answers. The new case `table/iceberg-partition-evolution` (pyiceberg moves a foreign table from identity(desk) to identity(trade_date) after its first append; `tools/ci/foreign_tables.py` `evolve`) reads equal on Delta, Iceberg and files. Not in the kit (no writer in the pinned tools): a format v3 table with deletion vectors, and a commit through a real REST catalog; both stay proven by plugin tests.

- **`TableSnapshot.dayStamp(date)`: a stamp that changes if and only if the date's readable rows change.** `DayFiles.stamp` is built from file paths and sizes, so it did not move when a Delta deletion vector or an Iceberg delete file was added to an existing file; the Delta and Iceberg snapshots now fold those in (a date without them gives exactly `day(date).stamp()`); PostgreSQL, Aerospike, files and memory keep the default. Parity kit: `read/day-stamp-stable`, `read/day-stamp-changes-only-for-the-changed-date`, `read/day-stamp-sees-deleted-rows`; Iceberg: `IcebergDayStampDeletesTest`. `ConnectorLake` accepts the plugin name `lake` (the store is the lake's own format).
- **The one door of every load (i12 write side W1, first part).** `lake-load`: `LakeLoads.load(LoadRequest)` answers a `LoadSummary` for any store: the status (OK, PARTIAL, FAILED, LOCKED), one `Commit` per (table, date) with the date's `dayStamp` read after the commit (a commit changes the stamp of the dates it wrote and no other), and the refusals in words. `LoadRequest` carries the table, inputs (`LoadInput.Files`), business date, mode, load id, batch id, dry run, the loader's YAML file, a store override and loader settings; the store is the table's configuration, the override never selects code. It runs the existing loader (`LakeLoad`), so there is still no second writer. Next in W1: the inbox, the maintain/retention/undo tools and `TableStore.upkeep()` move onto the door and the seam, with the guard test for format literals.

## 0.10.0 (2026-12-15): PostgreSQL and Aerospike stores

- **The guide, the design and the README describe the five stores.** Delta, Iceberg, files, PostgreSQL and Aerospike are listed as one family on one storage scheme (segments and a commit log), the public surface a host may use for them (`SqlRelation`, `lake.postgres.connect.PostgresDatabase`) is named in DESIGN.md, and GUIDE.md says how the `postgres` store differs from reading a Delta lake from PostgreSQL (POSTGRES.md).
- **Aerospike through the one loader, and a cluster that must be consistent.** `target.format: aerospike` loads, undoes, retains (row retention, one way: no record expires), relayouts, compacts, checkpoints and sweeps like the other stores (`AerospikeLakes`: one store per cluster and root, closed with it); the store refuses, at connect, a cluster of several nodes whose namespace is not strongly consistent (a network split can keep only one of two commits) unless the lake file sets `database.accept-ap-risk: true`; the registry is listed with a server-side filter; `dropTable` and `dropLake` remove by truncate; the parity kit runs every case on Aerospike (`tck.py --containers`) and each gives its Delta case's answer.
- **The Aerospike store reads.** `AerospikeStore.open` and `scan` answer the read API (versions and time travel, ids in byte order, documents, columns, vectors, scan with filters, health, identity) over the segments a version lists; a snapshot held across a sweep fails with "no longer held"; one reader client per store. `Segment.severalLoads` is the one place that decides whether a date holds an id twice (the PostgreSQL store uses it too); a float32 vector is stored as the float it is.
- **The Aerospike writer, hardened.** Columns are reserved in the log before the first row (two loads adding different columns no longer share a bin; `SegmentLog.ensureColumns`, `commitPositional`); every write sets expiration -1; a log entry over 400 KB is kept in continuation records (a checkpoint of thousands of segments) and one over 16 MB is refused in words; the log append never retries; explicit `read-timeout-ms`, `write-timeout-ms` and `batch-timeout-ms`; the registry and table scans use concurrent collections; a segment's delete checks the batch results, deletes its directory highest first and its registry last.
- **The Aerospike store (writer).** `format: aerospike` (lake file `database:`: `hosts`, `namespace`, `user`, `password-env`, `tls.*`, `tls-name`, `auth-mode`, `max-row-bytes`) loads, replaces, appends, undoes, deletes dates, compacts and sweeps like the PostgreSQL store: a record per row (no child record), the commit log in the namespace with a create-only write as its compare-and-set, segments registered before their rows, nothing Enterprise-only. New module `lake-aerospike` (dependency allow-list lines: the Aerospike client and the modules the PostgreSQL store uses). The Python loader refuses `target.format: aerospike` (the Java loader writes it). Reading comes next.
- **A narrow public face for a host that works with PostgreSQL.** `lake.read.SqlRelation` (with `TableSnapshot.sqlRelation()`, empty by default; only a PostgreSQL snapshot answers) gives a version as one SQL relation for the aggregate pushdown, and `lake.postgres.connect.PostgresDatabase` is the connection (url, login, `tls.*`) a host's own SQL uses. `PgPushdown` and `PgConnect` stay internal; the rest of `lake.postgres` is not public. The store cache of `PgLakes` is a plain access-ordered map evicted by hand (no `Serializable` subclass).
- **A table version as one SQL relation: `PgPushdown`.** `PgPushdown.of(snapshot)` gives the table expression of a PostgreSQL lake version's live rows (the live segments, less the rows an older load shadowed, found by an anti-join on the listed rows or, beyond 20,000, by a window), the id and promoted text columns in `COLLATE "C"`, and a connection whose bound texts with a 0x00 byte become a text no row holds. An analytic engine runs its compiled SELECT over it (the aggregate pushdown).

- **The parity kit covers `target.database`.** The case `load/database-block-login-only` loads into a postgres lake with a load file whose `target.database` holds only `user` and `password-env` (the url and schema from the root); the kit's coverage gate failed on that setting before.
- **A load file's `target.database` may hold only the login.** `user`, `password-env`, `tls.*` and `pool.*` are enough: the url and the schema come from the root `postgresql://host:port/database/schema` (before, a block without a url failed with a string-index error); `PgConnect.hasPassword` of an empty url is false (the url check names the missing url).
- **A connector reads a postgres lake from its own settings.** `PgLakes.open` binds the address's `url`, `schema`, `user`, `password`, `tls.*` and `pool.*` to its root, so a framework connector that names a postgres lake (its settings carry the lake file's `database:` block) opens it without a load file; `PgConnect.connectorSettings` (no schema needed) and `PgConnect.open()` (a fresh connection, closed by the caller) serve a query connector's own pool, and `PgConnect.tls()` gives the material for a health note.
- **A checkpoint of the segment log.** `lake maintain --checkpoint` on a postgres lake writes a `checkpoint` entry (the live segments with their ranks, the columns, the properties, the sweep's cut and the time of the first entry); a process opening the table reads the log from it, not from the first entry (the entries before it are read only when history, versions or time travel from before it, a batch check, an undo of a replace or the sweep asks). The table's identity and the sweep's refusals are the same across it. The Python loader refuses `target.format: postgres` naming the Java loader.
- **Contract schema read through `importlib.resources`.** `contracts.core_schema()` read `schema.json` by file path and failed (`NotADirectoryError`) when the package was imported from a wheel on `PYTHONPATH`; it now reads the packaged resource, so a zip import works.
- **PostgreSQL through the one loader, and the parity row.** `target.format: postgres` (with `target.database` or a lake file's `database:`) loads, undoes, deletes dates, applies row retention and maintains (relayout, compact, vacuum) a postgres lake; `Stores.builtIn` serves it through one routing store (`PgLakes`) per database. The parity kit gains the postgres row (`tck.py --containers`, a docker container of the pinned image, a schema a case): every case but the two that name their stores equals its Delta case; two cases added (`read/repeated-id-newest-load-wins`, `read/null-partition-value`). Table names may hold hyphens (every name is quoted). A text with a 0x00 byte is a counted loader reject. A table gets the index `(business_date, _segment, id)`.

- **PostgreSQL lake: the reader (module `lake-postgres`).** The read API over a postgres lake (`LakeReader`, `TableSnapshot`, `TableStore.scan`): a snapshot is a version of the table's log and reads only the segments it lists, newest copy of an id by (segment order, row), ids in byte order, columns from the log, streaming cursors on a reader pool of their own, text equality / `IN` / `IS NULL` filters pushed down, as-of version or time (a swept version is refused), health and identity without a password. Container tests `PostgresReadContainerTest` (14) and `PostgresReadHeapTest` (200,000 rows in a 256 MB JVM).

- **PostgreSQL lake: the writer and its configuration (module `lake-postgres`).** `format: postgres` with a `database:` block (`url`, `schema`, `user`, `password-env` or a `${VARIABLE}` reference, `tls.*`, `pool.*`; a literal password and a missing schema are refused). `PostgresStore` writes typed day-partitioned tables through `COPY ... (FORMAT binary)` streamed in segments, registers each segment before its first row, numbers its rows (`_row`: the order a reader meets them in), keeps the log in `<schema>._lake_log` (compare-and-set on the head), refuses replace, delete and undo on an append-only table, raises a sweep's retention to at least 24 hours, and offers compact, sort and the sweep. The PostgreSQL driver (42.7.11, the platform's pin) is in `lake-bom`. `ConnectorLake.PLUGINS` names `postgres` and a connector that names a postgres lake is given its database settings. The rows are read by the reader that follows; nothing is registered in the loader yet.

- **The segment log (module `lake-rowstore`).** A table's commit log for the database stores that follow (PostgreSQL, Aerospike): each commit lists the row segments it adds and removes, with an optimistic check on the head. From it come atomic commits, replace and append with the same lost-replace rule as every store, a batch committed once, undo by load id, delete of dates, versions, history, time travel, compact/sort (one replace commit) and the sweep with the retention. `FileFormat.ROWS` names a stored segment (additive); no existing signature changes and no existing store is touched. Readers' order is explicit: each segment has a rank (the entry that first added it), undo keeps it and a rewrite's output takes its run's newest rank, so the newest copy of an id wins as in Delta and the files store; a segment's slice is the column values constant across its rows (recorded by the writer's tally); the sweep is an entry of the log (cut first, then idempotent drops); a rewrite cuts at a target size and joins only neighbouring segments.

- **Containers part.** The test kit (`lake-tck`) gains `DbContainers`: one PostgreSQL and one Aerospike server per JVM in Docker, on free ports, with pinned images. Tests tagged `containers` are not selected by the default build; `./mvnw verify -Pcontainers` (or `tools/ci/check.py --containers`) runs only them and fails, in words, when Docker is not usable. A guard keeps `disabledWithoutDocker` out of every test. No change to the product.

## 0.9.6 (2026-12-12): `managed:` is a lake key; a load goes to its kind's connector's lake

**The data inbox's lake (a deliberate behaviour change).** A file that names no lake (no `lake:` in its `.ready` file, none in the rule) now goes to the lake of its kind's connector when the kind has exactly one enabled connector and it reads a known lake; before, it went to the inbox's default lake. `Routes.Packs` gains `lakesServing(pack, kind)` (one entry per connector serving the kind, null for an unknown lake; default null) and `lakeOf(pack, kind)`; `Routes.Route` gains `lakeBy` (named, connector, default). A lake named, no connector, several connectors or an unknown lake keep the default as before. The load report carries `note` and the cycle's notices say *no lake was named: loaded into X, the lake the connector of K reads*; the *no connector reads it* warning names the lake(s) the kind's connector(s) read.


A lake file may say `managed: true|false` (default `true`). `false` marks a lake Drishti does not write to, a source root (a server folder or bucket an administrator opens to users). `Lakes` reads and checks the key (any other value is refused in words), `Lake.managed()` and `Lake.describe()` expose it, `Lakes.managedOf(file)` reads the flag alone, and `LakeCheck` accepts it because it reads through `Lakes`. `Lake.description()` carries the file's `description:`. An unmanaged lake must name its `root:` (it has no default folder). `Lake.storageRefs()` keeps the `storage:` entries as written, so a caller keeps a credential as a reference. No other behaviour changes; Python reads lake files through the Java reader and is as 0.9.5 apart from its version.

## 0.9.5 (2026-12-11): the group id rename

No change of behaviour. The i10 wave 0 rename: group `com.ash.drishtiplatform.lake`, packages `com.ash.drishtiplatform.lake.*` (was `com.ash.lake`), so that every Drishti product has the one prefix; builds on Drishti Tools 1.2.0. Python (`drishti_lake`) is as 0.9.4 apart from its version. A consumer that names Lake 0.9.4 by its old coordinates keeps working on the 0.9.4 tag; one that moves to i10a names the new group and 0.9.5.

**Part of Drishti i10a, the structure release (2026-12-11).** The extension API, Drishti AI, the platform engines and Rūpaka are products of their own, the server is carved into capability jars, and every Maven coordinate is `com.ash.drishtiplatform.<product>`. The versions that go together (the index repository's `COMPATIBILITY.md`, row `i10a`):

| Product | Version | Tag |
|---|---|---|
| Drishti (framework) | i10a | `v2.9.11.i_10a` |
| Drishti API | 0.9.0 | `v0.9.0` |
| Drishti AI | 0.9.0 | `v0.9.0` |
| Drishti Platform Engines | 0.2.0 | `v0.2.0` |
| Rachana | 1.7.0 | `v1.7.0` |
| Drishti Elements | 3.8.1 | `v3.8.1` |
| Drishti Lake | 0.9.5 | `v0.9.5` |
| Drishti Tools | 1.2.0 | `v1.2.0` |
| GenUI sample | 1.2.2 | `v1.2.2` |
| Drishti Rūpaka | 0.9.0 | `v0.9.0` |
| Drishti Banking | 1.1.0 | `v1.1.0` |
| Drishti Risk | 0.2.5 | `v0.2.5` |
| Drishti Genomics | 0.1.2 | `v0.1.2` |

Known items of i10a (all products): some Python tools tests that start a JVM are load-sensitive (they pass alone); the Rūpaka standalone host is not in i10a (Rūpaka 0.9.0 is the `rupaka` module);
twelve framework mechanisms are covered only through Banking's tests; the Analytics engine is off by default until measured; the cluster Net tests are parked for Drill B (the final i10).

Upgrade: take the i10a tags with `python clone_all.py --release i10a` and `build_all.py` of the index repository (the install order is Tools, Rachana, Lake, Drishti API, Drishti AI, Drishti Platform Engines, then the framework); the steps are in the framework's [Deployment and QA guide](https://github.com/drishti-platform/drishti/blob/v2.9.11.i_10a/docs/DEPLOYMENT_AND_QA_GUIDE.md) (section 4.1) and, on Windows, [WINDOWS_DEPLOYMENT_i10a.md](https://github.com/drishti-platform/drishti/blob/v2.9.11.i_10a/docs/WINDOWS_DEPLOYMENT_i10a.md).

## 0.9.4 (2026-12-05): lake files from a list, LakeCheck on promoted nested columns

- **Lake files from a list of files or folders** (additive). `lake.lakes.files` (`LAKE_LAKES_FILES`) names further lake files or folders,
  comma separated, read after the lake folder (`lake.lakes.dir`) in the order given; a host whose lake files live in several places (a
  module's own) names them there. API: `Lakes.sources(runtime)`, `Lakes.read(runtime, sources)` and `Lakes.read(sources, env)`,
  `Lakes.files(sources)`; `lakes table|dump --files a.yaml,/b/lakes`; the loader process and the Python loader pass the list on. The
  single folder works as before. A lake name defined in two files is refused naming both paths. Proven by `LakesTest`.

- **`LakeCheck` finds promoted nested columns.** A promoted dotted path (`DATES.END`, `DATES.X.Y`) is stored by every loader as the flat
  column `DATES__END` (Delta and Iceberg alike); the check compared the path itself with the table's columns and reported it missing
  ("promoted columns missing from the table: [DATES.END]"). It now looks the flat column up and still reports a missing path by its full
  dotted name. Proven by `LakeCheckTest` on a tiny Delta and Iceberg table. (The lake check covers the Delta and Iceberg lake formats only; the file store has no lake-file format, so it is not applicable.)
- **A fixed business today** (additive). `lake.business.today` (`LAKE_BUSINESS_TODAY`, an ISO date) replaces the business zone's calendar
  date as the loaders' today (`LakeOptions.today()`; the Python path reads the same variable). It is a test and operations pin, never set
  in production: it is for loaders only (the loader, the data inbox, and the in-memory lake's business date, which reads the same option);
  retention (`--keep-days`, the Iceberg maintenance guard) is not pinned; a load file's `guard.zone` overrides it. A process that starts
  with it set says so once (WARN "business today is fixed to ..."; the Python loader prints the same warning on stderr), and the inbox's
  route reason for a new table's undated file reads "fixed today (lake.business.today)". Unset, nothing changes. The parity kit pins it
  (`tck.py --today`, default the reference's day), so its results and the comparison with the frozen reference no longer depend on the day
  it runs (the `inputs/zip` cases took the business today). Proven by `BusinessZoneTest` and `test_filedate.py`. `tools/ci/check.py` now
  names the cases and fields that differ when the kit is not stable over two runs, and keeps the two kit result files when it is not.
- **The data inbox and `lakes add-entry` know the lake file list.** A lake defined by a `lake.lakes.files` source is the truth and
  read-only to the product: the inbox adds no `<lakes dir>/<lake>.yaml` for it (which made every read refuse the lake as defined twice),
  and `add-entry` on it is refused naming the file (add the entry to that file yourself). Lakes of the lake folder are edited as before.
  `lake.lakes.files` is now a lake option (`LakeOptions.LAKES_FILES` in its key set), so it is no longer read as a setting of a lake named
  `lakes`, and a child process is handed it. Proven by `NewLakeKeysTest`.
- The Python package version is 0.9.4.

## 0.9.3 (2026-12-01): a table's history, protocol and properties

- **The Lake API answers a table's history and protocol on every store** (additive). `TableStore.history(runtime, table, n)`: the
  newest n commits, newest first (`TableCommit`: version, commit time, operation, parameters, metrics, engine; each the version
  `versions` names at the same time); `TableStore.protocol(runtime, table)` (`TableProtocol`: Delta's reader and writer versions and
  features, Iceberg's format version, the files store's "not applicable" in words); `properties` as before. Delta through Delta Kernel's
  commit range and commitInfo, Iceberg through iceberg-core's snapshot log and summaries, the files store through its log; no log or
  metadata is parsed by the product. Delta's versions and Iceberg's versions now come from the same one reader as the history. Proven by
  `TableHistoryParityTest` (every store after three commits; Delta's answer equal to delta-rs' own, never skipped: tools/ci/check.py
  holds it to ran, none skipped) and the kit case `table/history-protocol-properties` (every store, local, memory and S3, and the Python path).
- The Python package version is 0.9.3.

## 0.9.2 (2026-11-28): tables at their own location

- **A table of a lake file can have its own location and contract.** Per-table `uri:` (an absolute path or URI, nothing joined to it; an
  absolute `path:` means the same; a relative uri is refused) and `contract:` (a kind's contract name such as `trade@1`). The anchor
  `${lake.root}` may start a `uri:` and follows the lake's root. The connector configuration derives root, domain and folder from a table's
  uri (a uri needs a parent folder and a folder, `s3://bucket/area/table`). `describe` adds `uri`, `contract` and `how` (`configured` when
  the table has a uri, `fallback` for the root-and-path convention). API: `LakeTable` gains the components `uri` and `contract` (the
  former constructor stays, with both null), `Lake.location(table)` returns a table's own uri first. Documented in `docs/GUIDE.md` (the lake file).
- A table `uri` that is a Windows path (`D:\data\area\table`) is cut at its backslashes too (the original separators are kept; a drive alone is not a root).
- The Python package version is 0.9.2.

## 0.9.1 (2026-11-21): maintenance data safety

- **The newest copy is the one committed last, after every rewrite (G4 F20, accuracy defect)**: when the load committed last had an
  earlier run id than an older load of the same date (two loads that overlap, an inbox's one run id for an archive, clocks that differ
  or go back), `lake maintain --compact` on Delta and Iceberg made readers answer the superseded copies: both of its files came from one
  commit and the tie fell to the run ids. An undo or row retention of such a date had the same fault, and worse: Delta's undo wrote every
  remaining copy into one file (readers then saw an id twice) and took a compaction's commit for a replace ("rows of the date before it
  restored"), Iceberg's undo and retention kept one copy an id by file name and dropped the others. Now the rule is one, on every store:
  the later commit, whatever the clocks said; a run id is a name. A rewrite of a date (compaction, undo, retention; Delta, Iceberg, the
  in-memory lake's compactor) ranks every copy in the readers' own order, writes each id's newest copy into the date's files and every
  older copy (by id, in that order) into files of older copies, marked so the readers put them first in the one commit: on Delta the add
  action's tag `lake.copies: older`, on Iceberg `-older-` in the file's name (`LoadOrder.OLDER_TAG`, `OLDER_NAME`). The Iceberg reader
  orders copies by the data sequence number always (before, only when the date held two runs). Undo skips the commits that rewrote the
  same rows (removes with `dataChange: false`) when it looks for the load's own commit. Kit cases `maintain/compact-commit-order` (loads
  committed opposite to their run ids; compaction, a second run, undo, compaction again; what readers see equal to a table loaded with
  the expected rows alone; kit verb `undo-rows`: an undo's dates and rows without the version) and `retention/ttl-keeps-commit-order`,
  on every store, local, memory and S3, and the Python path.
- **A new promoted column is added, never dropped (G4 F21, accuracy defect)**: on Delta (the Java loader and the Python path) and on the
  files store, a promoted or vector column first sent by a later load of an existing table was left out with no word (Iceberg added it);
  Drishti's VaR read a matured position's `MATURITY_DATE` as missing. Now every store adds it, nullable, at the end (Delta: one metadata
  commit, as merge-schema writes it; the Python path through delta-rs's add-columns; files: its column list); no file is rewritten and
  the rows written before read it as null. A Delta table under column mapping or in-commit timestamps (another engine's) is not widened:
  such a load is refused naming the column, nothing written. A files-store load with a partition column the table lacks is refused, as
  on Delta and Iceberg. Iceberg compaction no longer fills an added column of older rows from their documents (maintenance changed what
  readers saw). LOADER.md says the rule; kit case `load/new-promoted-column` (a column in load 2 and 3, compaction after: no row changes).
- **Compaction keeps what readers see (accuracy defect in 0.9.0)**: in 0.9.0, `lake maintain --compact` on a Delta or Iceberg date that
  appends had written with repeated ids merged every copy into one file; the rows were all kept, but readers then answered wrongly: a
  whole-day read returned the superseded copies as well (Delta and Iceberg), and on Iceberg the id map held each such id twice and a
  document could be the older copy. Now the rows readers see (each id's newest copy) are written in the table's order into one file and
  every older copy into one more (by id, the oldest load first), so readers answer exactly as before the compaction and an undo of the
  newer load still finds the older copy; a date already in that form is left (a second run changes nothing, on every store). Shown by the
  new kit case `maintain/safety-compact`, which fails on 0.9.0.
- **Maintenance proven safe on every store**: kit cases on Delta, Iceberg and files, on local disk, memory and S3:
  `maintain/safety-compact` (compaction, checkpoint and vacuum: every row the table holds the same, each copy, document, column and
  vector; what readers see the same; a reader opened before maintain reads the same after it), `maintain/safety-relayout` (what readers
  see the same, a date relayout does not touch unchanged), `maintain/safety-keep-days` (exactly `--as-of` and the N business days before
  it kept, with a later date, their rows unchanged; a reader opened before still reads), `maintain/safety-race` (an append racing a
  compaction: the table equals a twin loaded without maintain, row for row; nothing lost or twice). Kit verbs `raw-digest`,
  `read-visible`, `hold` and `read-held` (labelled comparisons: `same as <label>=true`), and the step group `settled`.
- **keep-days keeps what Drishti kept (G4 defect)**: `lake maintain --keep-days N` removes the business dates before the day N business
  days (Monday to Friday) before `--as-of`, so `--as-of` and the N business days before it stay, counted on the calendar, never from the
  newest date the table holds (Drishti's rule before the move); before, the newest N dates on or before `--as-of` were kept, one date
  fewer. Every store alike; `LakeMaintain.keepFrom`; kit cases `maintain/keep-days-and-drop-guard`, `maintain/safety-keep-days`.
- **A laid-out table keeps its id order on every store (G4 lake gap)**: `lake maintain --relayout` rewrites each business date whose
  files drifted from the id layout (an append whose ids overlap the date's files, a file over the table's `file-rows`, more files than its
  rows need) as readers see it, sorted by id into files of `file-rows` rows (`--file-rows`, `--dates`, `--force`), each file its own id
  range: Delta through Delta Kernel (`DeltaUpkeep.relayout`), Iceberg its relayout (which now keeps each id's newest copy: before, an
  appended copy could lose to the older one), files the day file that holds an id twice. A table laid out by more than the id
  (`lake.layout.sort-by`, which a Delta table now records too) is left in its order. The id map reports sorted-and-filed on every store
  after maintenance; kit case `maintain/sorted-layout`, kit verb `read-layout`.
- **A moved Iceberg table is said again (regression in 0.9.0's read API)**: a table moved or copied after it was written (its metadata
  still names the old folder) was reported as `File does not exist: …avro`, with no `relocate` to copy. The Iceberg reader words it again
  (`TableProblems`, now the reader's `Problems.Classifier`): the read problem (a host's Health) names the old folder and the pair that reads
  it (`relocate: '/data/ice1 -> /data/ice2'`, or that a `relocate` set sends reads where the files are not either); the failure thrown
  is `LK-1006` in words without a folder ("the table cva names files that are not there …"), so a host shows it as one line, never a stack
  trace or a path. A read problem keeps up to 1,000 characters (300 cut the pair). Delta and the plain-file store keep paths relative to the
  table, so a moved Delta or files table reads where it is. `IcebergMovedTableTest`.
- **lake maintain --relayout of several dates (G4 defect)**: relayout commits each date on its own, and the second date found relayout's own
  first commit and refused with "another writer committed while relayout read the date" (every Delta table with more than one drifted date,
  whoever wrote it). The next date now expects the version relayout itself committed; another writer's commit between two dates still
  stops it, nothing written. Kit case `maintain/relayout-several-dates` (two drifted dates: every date laid out, what readers see the
  same, one copy an id, a second run has nothing to do).
- **The public surface a host needs (G4 F6)**: `LakeException` and `LakeError` are `com.ash.drishtiplatform.lake` (were `com.ash.drishtiplatform.lake.common`); `RowFeed`
  (a host's store loader's input by the load rules) is `com.ash.drishtiplatform.lake.load` (was `com.ash.drishtiplatform.lake.common`); new `com.ash.drishtiplatform.lake.load.LakeStorage`
  (local disk, S3 with the runtime's and the caller's `s3.*` settings, `mem://`: a `Storage` to write or check files beside the tables, with
  `isLocal`/`localPath`). Not public, with what to call instead: the Delta manifest writer (`LakeWriter`, `LakeManifest`, `LakeCli`) and
  the Iceberg appender (`IcebergAppender`): the loader (`LakeLoad.run(runtime, args, out)` with `source.format: loader-rows`,
  `target.mode: append`, `target.properties`, the version from `--summary`); `S3Storage`, `S3Settings`, `LocalPaths`: `LakeStorage`;
  `PageDecodeException`, `UnsupportedCodec`: every read wraps them as `LakeException` with `LakeError.UNREADABLE`, its message the
  words. `java/api-surface.txt` updated; the design's section 3.1 lists them. The dead Delta `TableProblems` is removed.
- **target.properties on every store (storage-parity defect found by Drishti's 0.9.1 adoption)**: the Iceberg target ignored
  `target.properties` (a new table got neither its retention nor its append-only mark; Delta applied them), and the files store had no
  table properties. Now `TableProperties` maps them on every store, set when the load creates the table: `lake.append-only` is Delta's
  `delta.appendOnly`, Iceberg's and the files store's `lake.append-only`; `lake.retention-hours` is Delta's
  `delta.deletedFileRetentionDuration` and `delta.logRetentionDuration`, Iceberg's `history.expire.max-snapshot-age-ms`, the files
  store's `lake.retention-hours` (in `_log/<table>/properties.json`); a format's native name of the two is taken on any store, other keys
  are written as given, disagreeing names and keys of the prefix before Drishti Lake are refused. What they do is the same everywhere: an
  append-only table takes appends only (a replace, a delete of dates, row retention, keep-days and an undo that would remove rows are
  refused in one sentence; compaction, relayout, checkpoints and vacuum run, a Delta compaction's removes now `dataChange: false` as
  OPTIMIZE's, so an append-only Delta table compacts), and `lake maintain --vacuum-hours` never goes below the table's retention.
  `TableStore.properties` (new, default empty) and `TableProperties.effective` read them back. The Python path writes them on a new Delta
  table and refuses a replace of an append-only one in the same words. Kit case `properties/retention-and-append-only` (kit verb
  `store properties`; a load step's `error: true` records a failed load's reason), `TablePropertiesTest`.
- **overwrite-partitions on every store (storage-parity gap)**: `target.mode: overwrite-partitions` replaces, of each business date, only
  the partitions the input brings (its `partition-by` values, an empty value as null); the date's other partitions stay. Drishti's
  documented flows use it (`load-day.sh`/`backfill.sh --mode overwrite-partitions` for a restated source, `lake build`, systems that each
  write their partition of one table), which until now needed the Python deltalake engine. Delta, Iceberg, files and the Python path
  alike (`WriteSpec.partitionsOnly`, kept compatible by the old constructor); with `guard.max-drop-share` (which counts whole dates) it is
  refused. Kit case `load/overwrite-partitions`.
- **One meaning of a load's version (storage-parity defect)**: the summary's `commit.dates.<date>.version` was Delta's table version but
  an Iceberg snapshot id (a random number, so a second commit's could be smaller). It is now a number that grows with every commit of the
  table on every store (Delta's version, the Iceberg snapshot's sequence number, the files store's log number), and `nativeVersion` beside
  it is the store's own id (Iceberg: the snapshot id, the one `TableStore.versions` and a read at a version take). `TableWriter.commit`
  answers the version, `TableWriter.nativeVersion` the id. `LoadVersionTest`.
- **A Delta day with the null partition reads (defect)**: the read API's day listing of a Delta date holding a file of a null
  partition value (an empty `partition-by` value) failed with `LK-1006 ... NullPointerException`; the null partition is now left out of the
  file's partition values, as the Iceberg store does. Kit case `load/overwrite-partitions`.
- **lake maintain's report**: `before` and `after` give `files`, `mb`, `latestDate` and `latestRows` as well, on every store.
- **A caller's refusal is its own (G4 triage)**: an exception thrown by the caller's sink inside a read (a vector, document or row sink:
  a host refusing a duplicate trade, say) leaves the read as it was thrown, unchanged, and records no read problem; before, every store
  wrapped it as `LK-1006` (data that cannot be read) and listed the date among the table's read problems, so a host's own refusal (Drishti's
  duplicate-trade 422) became a 502. `Problems.caller` marks the sink's failures; `ProblemsCallerTest`.
- **The S3 simulator binds its own ports**: `S3MockServer` starts S3Mock on ports the server binds itself and reports the port it bound,
  so no other process can take a port between a pick and a bind (`S3LoadTest` failed now and then on a busy machine).

## 0.9.0 (2026-11-21): the move from Drishti

- **IDE launchers follow the platform standard**: one `run-configs/` at the repository root, every launcher named `Lake: <verb> <what>` (IntelliJ folder `Lake`), the same names as the VS Code tasks and launches; missing launchers added; the check `python/tests/test_launchers.py` (a test) keeps names, files and workspace in step.
- **Loader rows keep their vectors (G4 triage)**: a loader row (`source.format: loader-rows`) whose document holds a vector in its stored
  form `{"$vector": "<column>"}` (the row as a lake keeps it, the form Drishti's fixtures and exports write) takes the vector's numbers from
  the wrapper's `columns` list, as the loader Drishti had before the move did; a null there is no vector, a missing or non-list value is
  rejected (`the vector field ... is not a list of numbers`). Before, every such row was rejected, so P&L vectors handed over as loader rows
  never loaded. Java loader and Python path alike; kit case `load/loader-rows-stored-vectors`.
- **One form for a table's place (G4 shims)**: the loader no longer reads a folder as `target.lake` (the warn-once old form is gone, in
  the Java loader and the Python path): `target.lake` names a lake file, `target.path` is the table's folder; a folder as `target.lake` is
  refused before a row is read, naming both forms. `datasets:` loads into a lake file's tables; the inbox turns its lake folder into the
  table's path (`<lake>/<domain>/<table>`, the pack's domain and table). The parity kit's cases and the tests name `target.path`; kit case
  `load/lake-folder-refused`.
- **JSON arrays as loader input (G4 lake gap c)**: a `.json` file or archive member (plain, `.gz`, `.zst`) whose text starts with `[` is
  a JSON array whose elements are the rows, read as a stream (`JsonArrays` in the Java loader, `inputs.json_array` on the Python path),
  each element the line a JSON Lines file would hold (the same rows, rejects and numbering); a broken array or text after its `]` fails the
  load naming the element. Kit case `inputs/json-array` (`tck.py`'s `array: true` input).
- **One archive rule in Python (G4 lake gap d)**: `drishti_lake.archives` is complete, so a host keeps no copy: both layouts (`feed`, the
  default, and `rows`, a host's rows files whose folders are datasets, `--dataset`, `configured`), `.tar.zip`, the reader (`Archive`,
  `read_lines`, `row_counts`, `capped`, `decompressed`), `Limits.from_env` with overrides, `Member.label` / `stat()` / `date`,
  `Plan.archive_name`, `archive_stem`; `ArchiveError` is a `ValueError`. `plan`'s arguments after the path are keywords
  (`plan(path, dataset=None, configured=None, limits=None, layout="feed", today=None)`); `inputs` reads members through it. The shared
  fixtures run in both layouts (`test_the_shared_cases_as_rows`).
- **The loader's accuracy guards (G4 lake gap b)**: the old Iceberg loader's date guard and drop guard are the one loader's, on every
  store and on the Python path: `guard.future-days` / `--future-days` (a business date up to today plus N; 0 by default, the rule as
  before) and `guard.zone` / `--zone` (the business zone whose today it is), and `guard.max-drop-share` / `--max-drop-share` with
  `guard.force-drop` / `--force-drop` (a replace that would leave a date with more than the share fewer rows than the table holds is
  refused before anything is written, each date named; off unless set). The rows held are counted through the store's scan
  (`DropGuard`; Python: `delta.rows_per_date`); a tar's folders and a `.ready` date are held to the same latest date. Kit cases
  `load/date-guard-future-days-and-zone`, `load/drop-guard-replace` (the Python row equal).
- **One table maintenance for every store (`lake maintain`, G4 lake gap)**: `LakeMaintain` (and `python -m drishti_lake maintain`) keeps
  a Delta, Iceberg or files table by the same options, in one order: keep-days under the drop guard (`--max-drop-share`, `--force-drop`)
  and the retention floor (`--floor-days`), row retention, compaction, checkpoint and vacuum. Delta through Delta Kernel alone (no delta-rs):
  compaction rewrites each date held in two or more small files (OPTIMIZE), a checkpoint of the latest version, a vacuum that deletes the
  data files no version of the last `--vacuum-hours` references (a file no commit names: after 72 hours too; nothing deleted unless every
  file of the latest version is matched). Iceberg through iceberg-core: compaction (`NativeMaintenance.compactDates`: a date in more files
  than its rows need, every row kept, a table laid out by more than the id kept in that order; `SortedRuns` takes an order and keeps every
  row on request), the manifests regrouped, snapshots expired then orphan files. Files: the log's content files of older versions vacuumed
  (a version whose content went is refused by name); compaction and checkpoint have nothing to do there. The printed line is the same on
  every store; kit cases `maintain/compact-checkpoint-vacuum` and `maintain/keep-days-and-drop-guard`; the runner's `read-files` verb.
  LOADER.md "Maintenance".
- **Drishti Tools 1.1.0**: `drishti.tools.version` moves from 1.0.0 to the 1.1.0 tag (its jars name an `Automatic-Module-Name`), the
  version every product of the family pins.
- **The files store on S3 and in memory (G3 F4, decision O3: built, not declared)**: the files store reads and writes through the
  `Storage` interface (`Place`), so a files lake lives on local disk, S3 or a memory store as Delta and Iceberg do; the parity kit's
  memory and S3 rows run the files store too (`<case>@files~mem`, `@files~s3`). The log needs no lock on any storage: a commit is the
  exclusive creation of `<n>.json` (the loser reads the log again and checks what it built on), its content a file of its own
  (`<uuid>.jsonl`), and the day file is published whole after the commit (`Storage.publish`: a link and a rename on local disk) until it
  is the newest content. The writer's part files are local temporary files (`TempFiles`). `Storage` gains `files(dir)` and
  `publish(from, to)`; `FilesStore.tables`, `dayDates`, `dayLines` serve undo and row retention on any storage.
- **A lost concurrent replace fails on every store (G3 F5, decision O5a)**: a load's base is the table as it found it when it started
  (the writer is made before the input is read). A replace of a date that another writer changed after that commits nothing and fails
  with `TableWriter.LostReplace` (exit 1, "... was replaced or changed by another load while this one ran ... run it again"); the winner's
  rows alone stand. Delta compares the date's live files at the base with the transaction's read version and maps Kernel's
  `ConcurrentWriteException`; Iceberg's replace is iceberg-core's overwrite validated from the base snapshot with a conflict filter on the
  date (and slice) (`validateNoConflictingData`, `validateNoConflictingDeletes`; it used to keep all four writers' rows); the files log
  refuses a replace when the date was committed after the base (it used to keep the last). Appends at once all land, as before. Kit
  cases `concurrent/one-date-four-replaces` and `concurrent/one-date-four-appends` (four loaders started together, local and memory rows;
  S3 waits for a simulator with atomic conditional writes), with the runner's `race:` step (results sorted: the winner is not known).
  `last-run.json` is written through a temporary file per load, so loads of one process at once no longer collide.
- **The newest load is the later commit (G3 F10, decision O5)**: `LoadOrder` orders loads by commit (table version, data sequence
  number, the files log's order) first, the run's time only within one commit; clocks that disagree no longer decide which copy wins.
- **Lake leftovers removed (G3 F6, decision O4)**: the read-both of the host's `drishti.*` persisted names and lake-file settings is
  gone: `PersistedNames` reads `lake.*` only and refuses a table that carries the older names ("rebuild the lake"; no migration code), a
  lake file's `${drishti.x}` is refused naming `${lake.x}`, the default lake roots are `${lake.data.dir:./data}/delta` and `/iceberg`
  (`PersistedNames.alias` removed, `earlier`/`product` added). `LakeRelocate` (the one-time move of the older layout) is deleted, with
  `python -m drishti_lake relocate`. The loader's spill folder and Iceberg maintenance's rewrite runs come from `TempFiles` (the
  runtime's temporary folder, or `TempFiles.under` an operator's `--spill-dir`), not `java.io.tmpdir` directly.
- **A shared table's slice in the files store**: a replace takes out only the load's slice of the date (by its promoted or partition
  columns, as Iceberg), so the files store no longer refuses a shared table.
- **Migration code removed (G4 shims)**: no customers, so no compatibility code. `LakesCli migrate-config` and `LakeFiles.migrate` /
  `adoptDemo` / `demoRoot` (the rewrite of old connector files into lake files), `ConnectorLake.legacy` and its `LakeCheck` note are gone;
  `api-surface.txt` shrinks by the same names. A connector's explicit form (`root`, `domain`, `table.<kind>`) stays: it is a way to name tables, not a leftover.
- **Duplicate leftovers (i7b audit T10, E-tools)**: the guards' header, line-cap and API-surface checks are `drishti-tools`' published
  `tools-guards` test jar (`GuardFiles`, `HeaderAndLineCap`, `ApiSurface`), not copies in `lake-guards`; the files store's two temporary
  files (`columns-*.part`, `content-*.part`) come from a `tools-files` `TempFolder` made inside the table's own log folder (the same file system as
  the place they are moved to, so the atomic move holds), removed when the JVM stops cleanly.
- **Foreign tables: the account of a missing table and the documents' fields (G4 closure)**: `TableReader.absence()` says why a
  table has no snapshot (a foreign table: what its catalog looked for and what is there instead, a Delta table's missing log, a missing
  folder); `TableSnapshot.documentFields()` lists the documents' fields of a shaped table with their nested fields and the id and date
  roles (the date also when it is the table's day partition), as `DocumentField`. Additive: `api-surface.txt` extended.
- **Duplicates folded (i7b duplicate audit, G3)**: hashes through `drishti-tools` `Hashes` (five copies of SHA-256 and hex), the
  temporary folder through `tools-files` `TempFolder` (`TempFiles` keeps only where the runtime's base is); one `StorageRoutes` in
  `lake-io` for the Delta and Iceberg engines' local/S3/provider routing (the stale "set the engine to hadoop" hint dropped); `Columns.promoted`
  and `Columns.vectors` for the three stores' snapshots; Delta's own `IdMap`/`HeapIdMap` replaced by the read API's; one counting stream
  for the two Delta file writers; `NativeMaintenance` names a day's files once; the unused `Lz4RoutingEngine` (it routed to the retired
  hadoop engine; the LZ4 page reader stays) and Iceberg's unused `withVectors` copy deleted.
- **Shaped reads of foreign tables (RA-S8)**: `TableShape` (from a connector's `tables.<kind>.*` settings) and `LakeReader.foreign`
  read a table other engines wrote (Spark, delta-rs, pyiceberg, a folder of JSON Lines) as a kind's documents, through the same
  `TableSnapshot` on Delta, Iceberg and files; the shape rule (dates from partitions, a zone's day, bounds or the column; ids; documents;
  refusals `LK-1001`) is written once in `lake-io`. Case `read/foreign-table-shaped` (tables written by each format's other writer, the
  same JSON on every store). The moved `iceberg.external` copies and `JsonValues` are deleted.
- **G4 rehearsal items R1, R3, R4**: `TableReader.snapshot` at a time before the first commit is empty on every store (no problem
  recorded; a version the table does not hold is still refused), case `read/as-of-before-first-commit`; the data inbox starts the main
  the runtime's catalog names (`LakeCatalog.loaderMain`, default `LakeLoad`), so a host's child loads read with its catalog;
  `LakesCli.run(runtime, args, out)` is public (a host's main runs the lake-file commands with its runtime).
- **The Python path, L10 rest**: the archive rule with the Java loader's guards, caps and words (`drishti_lake.archives`; the shared
  fixtures in `test_archives.py`; case `inputs/archive-guards-and-dataset`, `--dataset` picking a tar's one table); the Java tools from
  Python (`python -m drishti_lake undo|retention|relocate|check|maintain|lakes`, class path `LAKE_CLASSPATH`): one implementation per
  job, and the kit's Python row now runs its undo, retention and delete steps through them (equal to the Java row); a named lake
  (`target.lake: <name>`) read through `LakesCli table` and applied with the Java loader's agree rule.
- **Data contracts (L11)**: the contract schema, reader, checks and page generator are the product's. Python `drishti_lake.contracts`
  (`schema.json` without the host's keys; `Profile` adds a host's keys, handed back untouched; `schema_problems`, `record`, `drift`;
  `pages` with a host's words through a `PageProfile`; `python -m drishti_lake contracts check|pages`). Java `lake-contracts`
  (`com.ash.drishtiplatform.lake.contract`: `Contract`, `ContractChecker.standard()`, the same words as Python's `record`, `records.json`); the loader's
  `target.contract` (Java and Python) rejects a row that breaks its contract, after the row rules and before the first write (case
  `load/contract-rejects-rows`); `PackEntry.contractKey` and the inbox's contract check read through `Contract`. Proof
  (`tools/split/contracts_proof.py`, Drishti at the freeze, read only): its 139 contracts read and validate identically with its profile
  (the merged schema is its own) and its 20 contract pages are byte-identical.
- **The old Delta entry points removed**: `NewTables` deleted, `LakeStore` package-private (the Delta reader's own); a host lists, opens
  and finds new tables through the read API (`LakeReader.tables`, `newTables`, `health`). `LakeStoreTest` is `DeltaLakeOpenTest` on
  the read API.
- **float32 vectors on every store**: `target.layout.vector-type: float32` (default `double`; Java and Python loaders) makes a new
  table's vectors `list<float>` (Delta, Iceberg; the files store's column type `float_list`, its values rounded to float as Parquet holds
  them); an existing table keeps its own element type. `ColumnType.FLOAT_LIST` (and `ColumnType.vector()`) in the SPI: Delta and Iceberg
  report a float32 vector as such. Case `read/float32-and-null-vector` (exact widening, a null and an empty vector, a null element, an
  append keeping float32) equal on every store and row: RA-S9's 20 cases complete.
- **The newest load, one rule (`com.ash.drishtiplatform.lake.rows.LoadOrder`)**: two loads are ordered by their run's time; runs that started in the
  same millisecond by their commit (Delta: the version that added the file, read through the Kernel's commit range only then; Iceberg:
  the file's data sequence number; files: the line's place), never by the process id's text (`-77-9` sorted after `-77-10`); then by
  the id. Delta, Iceberg and the files store follow it (the files store took the last line whatever the run's time). Case
  `read/newest-wins-same-millisecond` (three runs of one millisecond, text order the reverse of the commits'), 30 runs on every row
  identical; `LoadOrderTest`.
- **Drishti Tools adopted (G3)**: Lake's copies of the shared utilities are deleted (21 files: the 13 TLS and proxy classes of
  `com.ash.drishtiplatform.lake.io.net`, `Placeholders`, `SettingsFile`, `SingleFlight`, `LoadGuard`, `FakeProxy`, `TlsFixture`, `TestPki`) and
  `com.ash.drishtiplatform.tools.{settings,net,concurrent,time,testkit}` used instead, at one version through `lake-bom` (`drishti.tools.version`,
  `tools-bom` imported). Public API changed on purpose before the tag: `com.ash.drishtiplatform.lake.Placeholders`/`SettingsFile` and
  `LakeRoots.isAbsolute`/`anchorValue` are gone (`com.ash.drishtiplatform.tools.settings.PathAnchors` is the one path rule); `LakeOptions.SETTINGS_FILE`
  (`lake.settings.file`, passed to `SettingsFile.applyFrom`) and `LakeOptions.ALLOW_INSECURE_TLS` (`LAKE_ALLOW_INSECURE_TLS`, passed
  to `TlsContexts.build`) name Lake's own words. The test client certificate is `CN=client`.
- **Read API: I2 and part of RA-S9**: Iceberg vector reads cut a date's files into row-group pieces for their decoding threads, as
  Delta's do (`ParquetRowReader`/`TaskReader` read a row-group range; positions stay the file's, so position deletes apply). Kit
  verbs `read-at`, `read-keep`, `read-vectors-of` and cases `read/as-of-version-and-time`, `keep-prunes-files`, `mapped-equals-heap`,
  `of-ids-in-one-file`, `partition-column-filled` (every store and row). `TwoRuntimesTest` (two readers of one lake in two runtimes:
  no shared snapshot or footer cache) and `StartOnFewCoresTest` (eight read-API vector reads with four decoders each on one carrier)
  extended. `docs/BENCHMARK.md`: the interleaved A/B run (Iceberg: the API at or below Drishti's jars, same allocation per row).
- **Read API, accuracy and speed first, then RA-S6 and RA-S7** (READ_API):
  - *Newest load wins, made deterministic (Delta)*: a date's files were ordered by their largest `_load_id` from the log's statistics,
    and a value of 32 characters or more was "not stated", so it sorted first (oldest). A load id is `<time>-<pid>-<n>.<file>`: with a
    7-digit process id the tenth run in one process makes it 32 characters, and the older load's copy won (the kit's one-off
    `ids-and-file-of-id` difference: the runner is one process). The load order now uses every stated value (a cut value keeps its
    first characters, the run's time). Case `read/newest-wins-long-load-ids` (31 then 32 characters, every store); `NewestLoadWinsTest`.
  - *Files store, read by id*: the date's id index (sorted ids, each live line's offset and length; `JsonlDay`, the one index of a
    JSON-lines day) is built once per snapshot and date; `document` and `vectorsOf` are a binary search and one positioned read each
    (were a pass over the date per id); `ids` from the same index; released when the reader drops or purges the snapshot.
  - *RA-S6, Iceberg `partition-by` (P1)*: the spec is the business date then an identity field per partition-by field; the loader
    and lake maintain write one file run per partition tuple; a table with another partition-by is refused in Delta's words; an
    empty value is null (tuple and column, as Delta; files store too). Case `layout/partition-by-beside-the-date` (every store);
    `config:source.partition-by` left the coverage baseline; iceberg-core reads such a table (`IcebergSpecInteropTest`).
  - *RA-S7, pushdown*: one rule (`com.ash.drishtiplatform.lake.io.read.Pruning`): a scan's `where` prunes dates, partition values and text bounds
    before a file is read (Delta's log statistics, Iceberg's manifests, the files store's commit statistics); every row is still
    tested. `RowScan.stats()` reports files read and skipped, rows read and returned. Case `read/scan-skips-files`.
  - `tools/bench/bench.py --repeat N`: interleaved rounds (one JVM per side and round, order reversed every other round), a summary
    of medians, spread and the ratio to the first side.
- **The read API, built through RA-S5** (READ_API): `com.ash.drishtiplatform.lake.read` (`lake-api`) entered through
  `TableStore.open`, own types only (in `api-surface.txt`), on Delta, Iceberg and files (and the memory rows): snapshots, days and files
  with rows, bounds and one stamp rule, id maps and one mapped id-map format, documents, promoted columns as arrays, vectors into a
  reused buffer (1 or more decoders, file order), a page of vectors, file scans, identity, health, problems (`LK-1006`), purges.
  Defects closed: D1 (Delta deletion vectors applied in columns and vectors), D2 (Delta identity from the snapshot's metadata), F1 (files
  commits carry rows and text bounds), F2 (files table id); I1 proven (`IcebergReadDeletesTest`). Kit: 11 `read/*` cases equal on every
  store. `tools/bench` (`ReadBench` over Drishti's jars at the freeze and over the API): `tck/bench/`. Not yet: I2, P1 (Iceberg
  `partition-by`), pushdown and `ScanStats` (RA-S7), foreign-table shapes (RA-S8), the rest of RA-S9.
- **The read API, designed** (docs/design/READ_API.md; nothing built): `com.ash.drishtiplatform.lake.read` entered through
  `TableStore.open`, own types only, the same on Delta, Iceberg, files and `mem://`; every call of the host's source adapters mapped;
  the stores' defects to close (deletes in column and vector reads, files statistics and identity, Iceberg `partition-by`); 20 parity
  cases; the performance proof; steps RA-S0 to RA-S10; decisions RA-1 to RA-12 open.

- **IDE launchers**: `java/run-configs/` (build all, test, install release for a tag only, the loader and check programs), `tools/run-configs/` (the TCK, the repository check) and `drishti-lake.code-workspace` for VS Code; README, Build and run in the IDE.

- **L0, the allow-list.** docs/MOVE_ALLOWLIST.md (since removed): every file of the lake modules, the three table plug-ins,
  the files store, `tools/lake` and `tools/contracts.py` at the freeze commit (Drishti `main` `9ce7c3170`), with its verdict (moves at
  L3, moves later, divides, stays) and destination; `tools/split/l3-paths.txt` is the same list for `git filter-repo`. Scan of the
  listed paths over all their history: no file over 1 MB, no key or token, no real trading-system value.
- **L3, the move with history.** 587 files and their 283 commits, extracted with `git filter-repo` from a fresh clone and merged with
  `--allow-unrelated-histories`; the packages renamed in one commit (`com.ash.drishtiplatform.framework.{lakeio, lakeconfig, deltalake, iceberg,
  lakeload, dataload}` and the plug-ins' table layer to `com.ash.drishtiplatform.lake.{io, config, delta, iceberg, load, inbox, delta.table,
  iceberg.table, iceberg.external}`; `FileDates`, `RowRetention`, `TempFiles`, `JvmTempDir` taken into `com.ash.drishtiplatform.lake.common`; the test
  support into `com.ash.drishtiplatform.lake.tck`; the loaders' shared fixtures into `tck/fixtures`).
- **The reactor.** `java/pom.xml`, groupId `com.ash.drishtiplatform.lake`, version `0.9.0-SNAPSHOT`, Java 21, `mvnw`; the host's third-party versions.
- **hostcompat and the guards.** 41 host types copied with their package changed into `com.ash.drishtiplatform.lake.hostcompat`
  ([java/SPLIT_EXEMPTIONS.md](java/SPLIT_EXEMPTIONS.md)); `lake-guards`: names no host (no host package; host-word files 79, only
  down), exemptions only shrink (host types and parked checks listed, each still needed), header, the 2,500-line cap.
- **Green on its own.** `./mvnw clean verify`: 348 tests, 0 failures, 1 skipped (a host-reading check parked); two host-reading checks
  parked in all, each listed with the step that brings it back.
- **L1, the rest of the guards and the local CI.** `ModuleRulesTest`: the per-module dependency allow-list and official libraries only
  (no Delta log, Parquet footer or Iceberg metadata handled by hand; two listed leftovers, L7) fail the build; the public surface,
  relative paths and configuration writes are reported (`lake-guards/target/guard-reports`). `tools/ci/check.py` (build, guards, the
  parity kit twice and against the reference); `tools/release/release.py`, a skeleton that changes nothing and tags nothing.
- **L2, the bridge and the first parity cases.** `tools/tck/TckRunner.java` + `tck.py` run `tck/cases` (15 cases, Delta and Iceberg:
  load modes, two dates, input forms, archives, rejects, special characters, delete dates, retention, undo); `tools/split/make_reference.py`
  runs the same runner, imports mapped back, over Drishti's own jars at `9ce7c3170` (a scratch clone, `./mvnw clean package`); the
  reference results are stored (`tck/results/reference-9ce7c3170.jsonl.gz`), stable over two runs, and this code's results equal them
  (`compare_results.py`: 30 of 30 identical).
- **L4, part 1: own errors, TLS and proxy.** `LakeException` and `LakeError` (`LK-1001` bad request, `LK-1002` not found, `LK-1003`
  too large, `LK-1004` ready refused; each with its HTTP status for a host to map) replace the host's `DrishtiException` and
  `ErrorCode`; the TLS and proxy records (13 types) are the product's own, `com.ash.drishtiplatform.lake.io.net`; the insecure-TLS switch is
  `LAKE_ALLOW_INSECURE_TLS`. hostcompat 41 → 26. Parity kit equal to the reference (30/30).
- **L4, part 2: small utilities.** `ChannelIo`, `SingleFlight` and `LoadGuard` are the product's own (`com.ash.drishtiplatform.lake.common`); the
  quarantine's business zone variable is `LAKE_BUSINESS_ZONE`; `Extensions` stays listed until L5 (`Vocabularies` needs it).
  hostcompat 26 → 23. Parity kit equal to the reference (30/30).
- **L4, part 3: own settings.** `LakeOptions` (new module `lake-api`, the JDK only) is the one place the product reads a setting:
  `lake.*` names and their `LAKE_*` variables (home, configuration, data, lake-file, connectors and temp folders; Parquet row group,
  page, page index, footer cache; Iceberg delete and manifest caches; archive caps; loader trace); built options read nothing from the
  process. `LakeRoots`, `Placeholders` and `SettingsFile` (`lake.settings.file`) are the product's own (`com.ash.drishtiplatform.lake`), `RowFeed`
  `com.ash.drishtiplatform.lake.common`; `DataDir` folded into `LakeRoots`. The loader's child process gets the `lake.*` settings. `StartOnFewCoresTest`:
  eight loads at once, Delta and Iceberg, on one carrier thread. Names persisted into tables keep the host's prefix until L7.
  hostcompat 23 → 18, host-word files 79 → 73. Parity kit equal to the reference (30/30).
- **L5: the configuration divided.** `LakeCatalog` (`com.ash.drishtiplatform.lake.spi`): what a host adds to the lake configuration (shipped lake
  files, pack files, connector templates, named lake writers, extensions such as a `ReadyRule`, the child loader's settings); with no
  host, `LakeCatalog.NONE` (a pack folder read as it lies). The named `[lake.<name>]` settings are the product's (`NamedLakeSettings`).
  The 12 pack and module types leave hostcompat (18 → 6); one parked check returns (2 → 1). `tools/split/lake_models.py`: the host's
  lake files read to the same model here and in the reference (15 of 15). Parity kit equal to the reference (30/30).
- **L6: the per-instance runtime.** `LakeRuntime` (`lake-api`) holds an instance's options, the host's catalog, the settings its lake
  files and named lakes are resolved with, its storage providers and the parts it keeps for its life (the Parquet footer cache, the
  Iceberg delete-file cache and manifest purge list, the temporary folder); built with `LakeRuntime.builder()` (a host: everything
  registered explicitly) or `LakeRuntime.fromProcess()` (a command line: `-D`, then the environment). `LakeOptions.current()`,
  `LakeCatalog.current()`, the `ServiceLoader`-filled `StorageProviders`, `Lakes.useProperties` and `NamedLakeSettings.useView` are
  gone; `StorageProvider`, `Storage`, `FileEntry` and `RangeReader` move to `com.ash.drishtiplatform.lake.spi`. Every reader, writer, loader, inbox
  and maintenance entry takes its runtime (`LoadConfig`, `DataLoadSettings` and `FileAccess`/`NativeFileIO` carry it); a lake file's
  reader reads only the lookup it is given (no system property behind it). The REST catalog's tables get their file IO from Iceberg's
  session catalog's builder (no `io-impl` class name). `JvmTempDir` and the process-wide temp folder stay with the host's server.
  `TwoRuntimesTest`: two runtimes, two loads at once, each sees only its own storages, shipped lakes, caches and temp folder.
  Host-word files 73 → 72. Parity kit equal to the reference (30/30).
- **L7, part 1: official libraries, own row types, persisted names.** `LakeCheck` moves to `lake-load` (the lake-file model in
  `lake-config` reads no table format) and reads a table's shape through the Delta Kernel's snapshot and Iceberg's current metadata;
  its command line is `com.ash.drishtiplatform.lake.load.LakeCheck check` (`LakesCli` keeps dump, table, migrate-config, add-entry, pack-tables).
  `LakeUndo` finds the commit that replaced a date through the Kernel's commit range (add and remove actions), in object storage too;
  the reflective calls of the Iceberg maintenance are direct calls. The official-libraries list is empty. The last six host types
  (`ColumnSet`, `IdText`, `ListValues`, `UnreadableData`, `VectorReads`, `VectorSink`) are the product's own (`com.ash.drishtiplatform.lake.rows`) and
  `lake-hostcompat` is gone (hostcompat 6 → 0). Persisted names (`PersistedNames`): written `lake.<name>` (snapshot summaries, table
  properties, the writer's per-column options `lake.parquet.*`), read `lake.<name>` then `drishti.<name>`; a lake file's `${drishti.x}`
  and `${lake.x}` stand in for each other; the Delta commits' engine info names the product. TCK case `undo/undo-a-replace-restores-the-date`
  (reference regenerated over Drishti's jars at `9ce7c3170`: the 30 earlier results unchanged). Host-word files 72 → 70. Parity kit
  equal to the reference (32/32).
- **L7, part 2: the Delta lake opener, native path only.** `LakeStore`, `NativeLake`, `NamedTables` and `NewTables` moved with their
  history (7 commits, `tools/split/l7-paths.txt`, the L3 filename callback) into `com.ash.drishtiplatform.lake.delta.table`; `LakeStore.of(runtime,
  root, domain, settings)` opens a lake through the runtime's native engine (local disk, S3, a registered provider's scheme);
  `engine: hadoop` is refused naming LK-9 (`EngineKind` and `HadoopLake` stay in Drishti's adapter until G4). `LakeStoreTest`. The
  Hadoop client on the class path of `lake-io` and `lake-delta` reviewed: `parquet-hadoop` and the Kernel's default engine need
  Hadoop's `Configuration`; no Hadoop file system is used; until L12. Parity kit equal to the reference (32/32).
- **L7, part 3: the `TableStore` SPI.** `com.ash.drishtiplatform.lake.spi` (`lake-api`, the JDK only): `TableStore` (format, declared
  `Capabilities`, exists, columns, dates, scan, the loader's `TableWriter`, delete dates, undo) over the product's own `TableRef`,
  `Columns`/`Column`/`ColumnType`, `Row`, `Expr`, `ScanRequest`, `RowScan`, `DateChange`, `WriteSpec`, `LoadRow`;
  `LakeRuntime.Builder.store(..)` registers a store per format. The loader's package-private `TableTarget` is gone: `DeltaTarget` and
  `IcebergTarget` are `TableWriter`s built from a `WriteSpec`, the loader asks `Stores.of(runtime, format)` (the runtime's store, else
  the built-in `DeltaStore`/`IcebergStore`), its row is a `LoadRow`. `ApiSurfaceTest` (as Rachana's CG5): `java/api-surface.txt` is the
  public API of `com.ash.drishtiplatform.lake`, `.spi`, `.config`, `.load`, `.inbox`, any change fails until the file is rewritten in the same commit,
  and no line may name a Delta Kernel, Iceberg, Parquet or Hadoop type (none does). `TableStoreTest`. Parity kit equal (32/32).
- **L8, part 1: the files store, a full `TableStore` (LK-8).** `JsonlDay`, `JsonlFormat` and `JsonlLoader` moved with their history
  (10 commits, `tools/split/l8-paths.txt`, `l8_rename.py`) into the new module `lake-files` (`com.ash.drishtiplatform.lake.files`; the file connector's
  `SourcePlugin` half and its document tree stay in the host). `FilesStore` (`<root>/<domain>/<date>/<table>.jsonl`, rows `id`,
  `business_date`, `doc`): exists, columns, dates, scan, delete dates (the lake's delete of a files table now goes through it), and
  the loader's `FilesWriter` (part files joined and moved onto the day in one atomic rename; replace, or append without a batch). Its
  gaps are declared with their reasons (`APPEND_BATCH_ONCE`, `UNDO`, `TIME_TRAVEL`, `SCHEMA_EVOLUTION`, `PROMOTED_COLUMNS`,
  `TYPED_LIST_COLUMNS`) and listed in `tck/capabilities.yaml` (`StoreCapabilitiesTest`: equal to the stores' declarations, only
  shrinks). `files` is a built-in format beside `delta` and `iceberg` (`Stores`). Parity kit: five capability cases
  (`tck/cases/capabilities`, store `files`: load and read, append without a batch, a batch refused with its reason, undo refused, a
  date deleted); the runner's `store` step calls the SPI; `make_reference.py` runs the reference's stores only (`--stores
  delta,iceberg`) and `compare_results.py` accepts cases of a store the host never had (they must run, stable over two runs): 32
  identical, 5 beyond the reference.
- **Time travel, the last declared gap closed.** `TableStore.versions` (a table's versions oldest first: `TableVersion`, the store's
  number and commit time) and `ScanRequest.asOf` (`AsOf`: the newest, a version, or the newest committed at or before a time) on all
  three stores: Delta through the Kernel's snapshot at a version or timestamp and its commit range, Iceberg through its snapshot log
  (snapshot id or time), files through its log (each commit now records when it was committed). `tck/capabilities.yaml` is empty for
  every store; parity case `time-travel/versions-and-earlier-rows` equal on Delta, Iceberg and files (and the memory row).
- **Delta interop with delta-rs runs, both ways, never skipped.** `com.ash.drishtiplatform.lake.tck.DeltaRs` runs `tools/ci/delta_rs.py` under
  `uv run --with` the pins of `tools/ci/interop-pins.txt` (`deltalake==1.6.6`, `pyarrow==26.0.1`; from uv's cache, else fetched);
  `DeltaInteropTest` (47 partition values of every special-character class × 2 dates): our lake writer writes, delta-rs (`DeltaTable`
  and `pyarrow.dataset`) reads every row, each folder is Spark's Hive escaping, each `add.path` decodes to a file; our loader's ids and
  texts read by delta-rs; delta-rs writes, the Delta store reads. Found and fixed at the cause: the Delta store read a partition
  value recorded as `""` as an empty string; the protocol (and Spark, delta-rs) read it as null. The memory lake's delete and retention
  parity tests read through delta-rs the same way (they skipped before). `tools/ci/check.py`: delta-rs at hand first, then the interop
  tests' reports must show them run with none skipped.
- **One loader: `JsonlLoader` folded in.** The loader reads rows already wrapped with their table (`source.format: loader-rows`,
  `{domain, kind, id, date, doc, columns}` a line, into `target.domain`/`target.kind`, on every store): the document is `doc` (JSON
  text or an object), the id the wrapper's, the row's own date only counted against its file's date, a promoted value the document
  lacks taken from `columns`; a row of another table or without its document is rejected with its reason. `JsonlLoader` (the files
  store's second writer) is deleted; parity case `load/loader-rows` equal on Delta, Iceberg, files and the memory row. For the host's
  adapter (G4): `data load --store files` becomes the loader with `format: loader-rows`, one table a load (a tar's
  `<kind>/<date>/` members as the loader's archives).
- **One loader: `IcebergLoader` folded in.** The Iceberg tables' second writer of loader rows is deleted: the one loader writes the
  same layout (`IcebergTarget`: id, doc, business_date, promoted and vector columns, identity partition, sorted by id) with
  `format: loader-rows`, one table a load, and its own external sort and memory budget; keeping the newest N days is
  `IcebergMaintenance --keep-days` (lake maintain, guarded by `LoadGuard`: counted from `--as-of`, the drop share capped), not part of a
  load. The words of a failure move with it: `LakeLoad.oneLine` names a missing bucket, its endpoint and what to check, and an
  unreachable REST catalog or object store in words (`LoadFailureWordsTest`, ported from `IcebergLoaderFailureTest`). For the host's
  adapter (G4): `data load --store iceberg` becomes the loader with `format: loader-rows`, as `--store files` did. Host-word files
  68 -> 66.
- **L12, first part: the host's bill of materials gone.** `spring-boot-dependencies` is no longer imported; `java/pom.xml` pins the
  product's own versions (39 libraries, and 25 for the S3 mock alone, test support, leaving with it at L9), each the version the build
  resolved with the bill, so every module's resolved dependencies are unchanged (checked: `dependency:list` before and after equal).
  The exemption is removed from `SPLIT_EXEMPTIONS.md`.
- **L9, first part: the S3 simulator decided, the build's test support trimmed.** S3Mock stays as the S3 simulator (maintained,
  in-process, no Docker or native binary: it runs on Windows), test support only: optional in `lake-tck`, so only a module that
  declares it (`lake-load`, test scope) gets it; Spring Boot and Kotlin are gone from every other module's test class path. The host's
  Kotlin bill of materials removed; Testcontainers (declared, never used) removed; `commons-compress` 1.28.0 and `commons-io` 2.21.0
  pinned so every run-time class path is unchanged (`dependency:list` of every module before and after: compile and run-time scopes
  equal). `S3LoadTest` fails when the simulator does not start (it skipped before: a missing tool never skips).
- **L9, second part: every store equals Delta, case by case.** The parity kit's gate (`compare_results.py`) now holds Iceberg and the
  memory row to their Delta case as it held the files store (the dump's date form aside); only a gap declared in `tck/capabilities.yaml`
  with its case may differ, and none is. It found two Iceberg faults, both fixed: the command-line undo (`LakeUndo`) reached Delta and
  files tables only (Iceberg tables now go through their store, as files do; `undoAll` is the same walk with each store's format, and
  `IcebergMaintenance.undoLake` is gone), and the Iceberg undo of a replace committed a REPLACE, which iceberg-core refuses once rows are
  restored (now an overwrite, `Operations.overwriteFiles`, with the undo's snapshot summary; its version is the table's commit number
  from 0, as Delta's). Known differences from the reference: the two undo cases of Iceberg (local and memory row), each with its reason.
- **No business date in the future, for every store.** The check `IcebergLoader` had (its `LoadGuard`) is kept by the one loader for
  Delta, Iceberg, files and the memory row: a date given (`--as-of`, a `.ready` file's `business-date`) or taken from the rows (also a
  loader row's own date) that is after today is refused with the same words as a name's or a folder's, before anything is written
  (`FileDates.futureError`, one rule for every source). Parity case `load/future-date-refused`; shared case in
  `tck/fixtures/file-dates/names.json`.
- **L9, third part: the S3 row of the matrix.** Every Delta and Iceberg case also runs with its lake on `s3://` (S3Mock in the
  runner's JVM, from `lake-tck`, in a runner of its own so the simulator is on no other class path), `<case>@<store>~s3`, and must
  equal the reference's local result. The runtime now carries the S3 store (`lake.s3.endpoint`, `lake.s3.region`, `lake.s3.path-style`,
  `lake.s3.read-block-kb`; credentials from the AWS chain): every reader and writer is built with `S3Settings.from(runtime, own)`, so
  undo, retention, the table walks and the dumps reach a custom endpoint as the loader does (they passed no settings before). Found
  and fixed: Kernel names `_last_checkpoint` with size 0, which an object store read as an empty file and Kernel retried for three
  seconds a snapshot (now the store is asked, a missing object is not found, as on local disk); the undo's Iceberg table root on S3.
- **L9, fourth part: concurrent writers.** The kit's runner takes `parallel:` steps (writers started together); case
  `concurrent/two-writers-two-dates`: two loaders (`--no-lock`) write one table at once, both commits land, on Delta, Iceberg, files and
  the memory row. Not on the S3 row: S3Mock does not make a conditional PUT atomic between two requests in flight (both won 48 of 50
  races, measured), which S3 and MinIO do; the case says so (`not-on`). Found and fixed in the files store: a writer moved its content
  over the winner's `<n>.jsonl` before the number was won (rows lost or doubled), an append was built on the published day file, and two
  writers shared `columns.json.tmp`; commits to one table now go one at a time under an operating-system lock (`commit.lock`), an append
  is built on the date's newest version and rebuilt if another writer moved it, and the day file never goes back to an older version.
- **L12: the product's bill of materials, `lake-bom`.** One place for every version a host pins: each Drishti Lake module and the
  third-party libraries the product runs on (Delta Kernel, Iceberg, Parquet, the AWS SDK, Hadoop, codecs, Jackson, Netty, the HTTP
  clients); a host imports it (`<scope>import</scope>`) and keeps no lake version of its own. It is the reactor's parent, so the build
  uses exactly it; test support's libraries (S3Mock and its Spring Boot, JUnit, AssertJ, Logback) stay pinned in the reactor and never
  reach a host. Resolved dependencies of every module unchanged (dependency:list before and after); no Spring Boot bill of materials is
  needed by the product.
- **L9, fifth part: the kit's coverage and additive gates.** `tools/ci/coverage.py` (run by `check.py`): every loader setting,
  command-line flag, `.ready` key and `LK-` code is used or shown by a case, measured from the cases and a run; what none covers is in
  `tck/coverage-baseline.txt`, which only shrinks; `tck/cases.txt` lists every case, and cases are only added. New cases: file layout
  and flatten, dry run / date-from / mode / progress, a `.ready` file's date: 59 of 103 items covered. Found: Iceberg refuses
  `partition-by` beside the business date (a parity gap; its case comes with the fix). The host's read API needs written in
  SPLIT_STATUS (G4 rehearsal).
- **Today is the business zone's.** The loaders' today (a business date after it is refused; a file with no date gets its business
  today) is the calendar date in the runtime's business zone, `lake.business.zone` / `LAKE_BUSINESS_ZONE` (default
  `America/New_York`, `LakeOptions.businessZone()`), taken once per load; it was the JVM's default zone. The same zone for the inbox's
  routes and checks, the memory lake's `today` dates and lake maintain's guard (`--zone` still wins there). `BusinessZoneTest`: a date
  that is tomorrow in `Etc/GMT+12` and today in `Pacific/Kiritimati` is refused in the one and loaded in the other.
- **L10, first part: the Python path, `drishti_lake` (LK-7).** `python/` builds the wheel `drishti-lake` (`uv build`; deltalake 1.6.6,
  pyarrow 26.0.1, PyYAML; Polars 2.1.0 optional). One command, the Java loader's: `python -m drishti_lake load --config FILE` with
  `LakeLoad`'s flags, the same configuration file (the same keys, refused in the same words), the same rules (`filedate`: names, dates,
  the `.ready` file, tars, the business zone's today, no future date; `rowrule`: rejects in the Java loader's words, the id as text, the
  document text, flatten, vectors, promoted types; loader rows; the rows' own date in a replace; `latest-by`; `rejects.max-pct`; a
  batch appended once), the same summary keys and exit codes, the same locks; one commit per business date through delta-rs. Polars
  builds the Arrow table when installed, pyarrow otherwise: the same table (a test). Delta on the local disk only for now; anything else
  is refused naming the Java loader. The kit's **Python row** (`<case>@delta^python`, `tck.py --loaders java,python`): every Delta case's
  loads by the Python path must equal the Java line of the same run (`compare_results.py`; `tck/python-differences.txt` only shrinks:
  empty) — 25 of 25 equal, incl. undo, retention, time travel and concurrent writers over Python-written tables. `python/tests`
  (pytest, in `check.py`): the shared `names.json` cases, Polars and the plain writer equal, the business zone, no host word. The host's
  Python callers' mapping in SPLIT_STATUS.
- Not moved yet, on purpose (each with its step): the contracts tool (L11); the Python path's lake files, maintenance and archive guards (L10, later parts).
