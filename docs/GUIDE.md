<!-- Copyright (c) 2026 Ashutosh Sinha <ajsinha@gmail.com>. All rights reserved. Drishti Lake. Proprietary: see LICENSE. -->
# Guide

How to use Drishti Lake: the stores and the lake file, the loader, the read API, data contracts and the Python package. Build and
IDE: [BUILD_AND_IDE.md](BUILD_AND_IDE.md); the parity kit: [TCK.md](TCK.md); reading a Delta lake from PostgreSQL in place with pg_duckdb (a different thing from the `postgres` store, which keeps the lake in a database): [POSTGRES.md](POSTGRES.md); why it is shaped so: [DESIGN.md](DESIGN.md).

## Contents

1. [Storage](#storage-delta-iceberg-plain-files-postgresql-and-aerospike-as-one-lake) 2. [The loader](#the-loader-the-inbox-and-the-upkeep-tools) 3. [The read API](#the-read-api) 4. [Data contracts](#data-contracts) 5. [The Python package](#the-python-package-drishti_lake)

## Storage: Delta, Iceberg, plain files, PostgreSQL and Aerospike as one lake

Drishti Lake reads and writes five stores through **one** interface, `TableStore` (`com.ash.drishtiplatform.lake.spi`), and keeps them
**feature-identical**: every operation exists on every store, and a parity kit ([TCK.md](TCK.md)) holds each store's answer equal to the
others' for every case. A difference is a defect, never a documented limit (`tck/capabilities.yaml` declares none: `delta: {}`,
`iceberg: {}`, `files: {}`, `postgres: {}`, `aerospike: {}`). The two database stores keep a table the way Delta does: immutable segments, listed by
an append-only commit log, one version per commit; they differ from Delta in where the bytes live, not in what a version means.

| Store | Format | Built on | Where it can live |
|---|---|---|---|
| `delta` (`DeltaStore`) | Delta Lake tables, with deletion vectors and column mapping on read | Delta Kernel's native engine (the Hadoop engine is not in the product) | local disk, `s3://`, `mem://` |
| `iceberg` (`IcebergStore`) | Iceberg tables, catalogs `none` (path tables), REST (Glue, Polaris, Unity, Nessie through their REST endpoints), S3 Tables, JDBC (a PostgreSQL database holds the standard `iceberg_tables` rows; `url`, `user`, `password-env`) | iceberg-core and Parquet | local disk, `s3://`, `mem://` |
| `files` (`FilesStore`) | plain JSON Lines day files `<root>/<domain>/<date>/<kind>.jsonl` with a commit log | the JDK | local disk |
| `postgres` (`PostgresStore`) | a database schema: a table's segments are rows of typed columns, listed by the commit log | the PostgreSQL JDBC driver, `COPY` | a PostgreSQL 14+ server (`postgresql://host:port/database/schema`) |
| `aerospike` (`AerospikeStore`) | a namespace: a table is a set, one record per row, listed by the commit log | the Aerospike Java client | an Aerospike server, Community Edition enough (`aerospike://host:port/namespace`) |

Storage is separate from format. A **storage provider** (`StorageProvider`, scheme `file`, `s3`, `mem`, or your own) lists, reads (ranged),
creates, create-if-absent and deletes; S3 reaches a custom endpoint through the `lake.s3.*` options, credentials come from the AWS default
chain and are never in a file. The **memory lake** (`lake-memory`, root `mem://<store>`) holds Delta or Iceberg tables in memory with a
hard cap (`memory.max-mb`), retention and a replenish source supplied by the host; it runs every case of the parity kit, as a storage.

### What every store does

Load whole business dates (each date replaced in one commit, or appended with a batch recorded so a retry commits once); read rows with
projection and pushdown; the table's columns and dates; delete whole dates; undo one load by its id (a replace is restored); time travel
(versions, read as of a version or time); retention by age and by row count; atomic one-commit-per-date; schema evolution; vector
(`list<double>`) and list columns as typed columns; promoted columns beside the document; concurrent writers (two loaders, one table:
one wins or both commit, none corrupts). Interop is proven both ways with the official tools: delta-rs reads our Delta tables (47 partition
values of every special-character class) and our reader reads delta-rs's, with Spark's Hive escaping for folder names.

**Reads of a date of several files, Delta and Iceberg alike.** A column read (`TableSnapshot.columns`) reads the date's files at once, one a thread
(the machine's cores, at most 8), and joins them in the store's file order: the rows, their order and the shared text strings are those of a read one
file after the other. A vector read (`TableSnapshot.vectors`) decodes several files at once when its reader asks for it (a Drishti server:
`drishti.engine-lib.read-decoders`) and still hands the rows over in file order, on the reader's thread. Both stores give the same rows with the same
values, bit for bit; each keeps its own file order.

Every table has the same shape: `id` (text), `doc` (the JSON document), `business_date` (date, the first partition column), the partition
columns, the promoted columns as typed columns, the vector columns, `_load_id` and `_source_file`.

### The lake file

A **lake file** (YAML, `<lakes dir>/<name>.yaml`; `lake.lakes.dir`, default `<config>/lakes`) describes a lake once: where it is and every
table in it. A load names it with `target.lake`, and what the file says wins (a loader key that contradicts it is refused, naming both).
A writer never creates a table its lake file does not describe.

Lake files can also come from a list: `lake.lakes.files` (`LAKE_LAKES_FILES`) names further lake files or folders, comma separated, read after
`lake.lakes.dir` in the order given (`lakes table|dump --files a.yaml,/b/lakes`). A host whose lake files live in several places names them there. A lake
name defined in two files is refused, naming both paths. Delta and Iceberg lake files mix freely in one list.

`lake check` finds a promoted nested path (`DATES.END`) as its flat column `DATES__END` in Delta and Iceberg tables and reports a missing one by its
full dotted name.

```yaml
lake: risk                      # the name (the file's name)
format: delta                   # delta | iceberg | postgres | aerospike; a table may say otherwise
root: s3://bucket/prefix        # a folder, s3://, or mem://<store>; none: <data>/delta/<lake>
storage: {region: ${AWS_REGION:us-east-1}}     # how to reach the root; secrets are never in the file
catalog: {type: none}           # Iceberg: none | rest | glue | s3tables | jdbc (url, user, password-env: the NAME of a variable)
defaults: {load-mode: replace}  # any table key
tables:
  risk.trade:                   # <domain>.<kind>   (a second table of one kind: risk.trade_b with kind: trade)
    partition-by: [DESK]        # after business_date, always first
    promote: [DESK, BOOK, NOTIONAL]
    vectors: [SCENARIO_PV]
    id: TRADE_ID
    retention: 520d             # business dates kept (520d, 7y); or a map for rows, below
  risk.position:
    uri: ${lake.root}/ext/position_v7    # the table's own location (see below)
    contract: position@1                 # the contract the table is read by
  risk.quote:
    retention: {ttl: 8h, on: UPDATED_AT, max-rows: 100000}   # rows dropped for their age or count (keys: ttl, on, max-rows, dates)
```

The top keys are `lake`, `format`, `root`, `storage`, `catalog`, `defaults`, `tables`, `memory` (for `mem://`: `max-mb`, `chunk-kb`, `contract`,
`owner`, `idle-trim-minutes`), `description`, `managed`, `database` (a `postgres` or `aerospike` lake only). A table takes `kind`, `path`, `format`, `partition-by`, `promote`, `vectors`, `flatten`, `id`, `date`,
`latest-by`, `load-mode` (`replace` or `append`), `sort-by`, the layout (`file-rows`, `row-group-rows`, `file-size-mb`, `row-group-mb`, `compression`,
`vector-compression`), `retention` (a period, or the row map above), `maintenance`, `time-travel`, `properties`, `uri`, `contract`; an unknown key is refused. `LakesCli dump --dir D` prints every lake
of a folder as the code reads it, and `LakeCheck` checks the files against the tables on disk.

A lake can also be a PostgreSQL schema (`format: postgres` with a `database:` block) or an Aerospike namespace (`format: aerospike`), with no `root`, `storage` or `catalog`. Their lake files, credentials, loading, consistency, maintenance and troubleshooting are an operator's matter and live in the Drishti guides ([PostgreSQL](https://github.com/drishti-platform/drishti/blob/main/docs/guides/stores/postgresql.md), [Aerospike](https://github.com/drishti-platform/drishti/blob/main/docs/guides/stores/aerospike.md); all stores: [STORAGE.md](https://github.com/drishti-platform/drishti/blob/main/docs/guides/STORAGE.md)). What follows is the layout the library keeps.

A load without a lake file names such a table itself: `target.path` is `<root>/<domain>/<table>` (root `postgresql://host:port/database/schema` or `aerospike://host:port/namespace`), and `target.database` gives the connection, or only its login and TLS keys; without it the runtime's settings `postgres.*` (`user`, `password-env`, `tls.*`, `pool.*`) and `aerospike.*` (`user`, `password-env`, `tls.*`, `accept-ap-risk`) complete the root. `AerospikeStore.dropTable` truncates a table's set; `dropLake` truncates the whole lake with its log, checkpoints and registry.

A table is a **set** `<domain>__<table>` with **one record per row** (key `<segment>|<row>`; the bins `c0`, `c2`... are the columns by position, text, double or list, and the position is the column's place in the table's column list, so a new promoted column is appended and no record is rewritten). A table has no child table and no sub-record: the row is the record. Beside the tables the namespace holds the sets `_lake_log` (the commit log; version *n* is the record `<table>|v<n>`, written create-only, so two writers racing for a version cannot both win), `_lake_segments` (every segment, registered before its first row), `_lake_checkpoints` and the directory records `<segment>|#<n>` (the ids of a segment, about 8,000 to a record, written before the rows they list). No record expires (every write sets expiration -1, whatever the namespace's default-ttl). A log entry larger than 400 KB (a checkpoint of thousands of segments) is kept in continuation records written before its head record; one needing more than 40 of them (16 MB) is refused in words before anything is written. The columns are bins by position: a load that adds columns to an existing table reserves them in the log before its first row, so two loads adding different columns get different positions, and a load that finds another one placed other columns first in a new table fails before listing anything and is run again. A load writes rows in batches of 500, then the log entry that makes them visible; a failed or lost load leaves rows no log entry lists, and the sweep removes them. Deletes are plain deletes, not durable ones: a record that comes back belongs to a segment no log entry lists and is swept again. An aerospike lake is read by the reader API like the others: a version is a snapshot of the table's log, and a reader reads exactly the segments that version lists, the ids from the directory records, the rows by their keys in batches of at most 500 (never by a scan of the set, which also holds uncommitted and dead rows), so a read holds no date in memory beyond its answer. An id loaded more than once reads from the newest load's copies, an id repeated inside one load as often as it was written, and a record missing from a listed segment is an error, never a shorter date. A filter is tested on every row it reads (a row is a record fetched by its key). Readers share one client of their own per store, so a long read does not wait for a load's connections.

A table is one table `<domain>__<table>` in the schema (lower-case letters, digits, underscores and hyphens, at most 53 characters; every name is quoted; a name that does not fit is refused, never changed), partitioned by
`business_date` with one partition per day, with typed columns: `id`, `business_date`, `doc`, the partition and promoted columns (`text`,
`double precision`, `text[]`), the vectors (`double precision[]`, `real[]`), `_load_id`, `_source_file` and the store's own `_segment`.
Beside the tables the schema holds `_lake_log` (every table's commit log) and `_lake_segments` (the segments written, registered before their
first row). The loader writes a segment with `COPY` and then adds one log entry that lists it, so a reader reads only the segments a version
lists: a load that stops leaves nothing visible, and its rows are removed by the sweep once they are older than the retention. The sweep keeps at
least 24 hours, so a load never loses its running segments. Atomic commits, replace and append, a batch committed once, undo, delete of dates,
time travel, compact, sort and the sweep are the segment log's, the same for every database store. A table of `lake.append-only` refuses a
replace, a delete of dates and an undo. A new table is loaded; nothing is migrated from another layout.

**Reading a postgres lake.** The read API (`LakeReader`, the same as for Delta and Iceberg) answers from the table's log: a snapshot takes the log
at a version first and then reads only the segments that version lists (`business_date` and `_segment`), so rows of a load that has not committed
or of a segment a rewrite replaced are never seen, and a version older than the sweep removed is refused. A date's segments are its files, in the
log's order; an id held by more than one load is read from the newest load only (every row of it, as Delta reads the whole winning file); the older copies stay in the table until the sweep. Ids compare in byte order. Reads stream through
cursors (no date is held in memory beyond the answer: the ids, the arrays of `columns`; a small batch when documents or vectors are read) in one
transaction per date read, on one reader pool per process shared by every lake and domain, separate from the loader's pool: a process holds at
most **2 x `pool.size`** connections. The read of a date is one transaction (it holds the database's xmin for as long as its consumer takes to read: a slow consumer of a large date delays a vacuum of the table's dead tuples). A held snapshot whose version a sweep removed fails with "no longer held" instead of reading less. The filter of a scan is pushed to the database for equality, `IN` and `IS NULL` on text columns (joined by AND,
or by OR when every branch pushes); every row is then tested again by the same filter as in the other stores, so the answer is identical. A null
vector element is NaN; a null vector has length -1. The columns are the log's.

**A table at its own location (`uri:`).** By default a table lives at the lake's `root` plus its `path` (`<root>/<domain>/<folder>`, the layout a lake
Drishti lays out itself). A table whose data was written elsewhere says so with `uri:`: an absolute location (`s3://fo-data/mx/trades_v7`,
`/data/mx/trades_v7`, `C:/data/mx/trades_v7`) used as it is, with nothing joined to it. A `path:` that is itself absolute or a URI means the same.
A relative `uri:` is refused. The `uri:` may start with the anchor **`${lake.root}`**, the lake file's own `root`, so a table can sit outside the
`<domain>/<folder>` convention and still follow the lake when its root moves. A connector reads a table's `uri:` as three parts: root, domain
(the parent folder's name) and folder (the last segment), so the uri needs both a parent folder and a folder (`s3://bucket/area/table`).
**`contract:`** names the schema the table is read by, a kind's contract name such as `trade@1`; absent, the kind's own contract applies.
`describe` reports both keys for a table and **`how`**: `configured` when the lake file gave the table a `uri`, `fallback` when its location is the
lake's root and path by convention.

### Options of the runtime

Settings are read per instance (`LakeRuntime`), never from a global: a `-D` system property, then the environment variable of the same name
(`lake.data.dir` is `LAKE_DATA_DIR`), then `lake.settings.file`. The folders are `lake.home`, `lake.config.dir`, `lake.data.dir`,
`lake.lakes.dir`, `lake.connectors.dir` (default `<config>/connectors`), `lake.lakes.files` (further lake files or folders, comma separated, read after the lake folder in that order; a lake name in two files is refused, naming both), `lake.tmp.dir`; Parquet: `lake.parquet.row-group-kb` / `-mb`, `page-kb`, `page-index`, `footer-cache-mb`; Iceberg:
`lake.iceberg.delete-cache-rows`, `manifest-cache-bytes`; archives: `lake.archive.max-mb`, `max-ratio`, `max-members`, `max-member-mb`, `max-line-mb` (the archive caps, below); S3: `lake.s3.endpoint`,
`region`, `path-style`, `read-block-kb`; `lake.business.zone` (default `America/New_York`: the loaders' "today"); `lake.business.today` (a fixed ISO date in place of the zone's calendar date: a test and operations pin for loaders only, never set in production; it is warned at start, the in-memory lake's business date takes it too, retention is not pinned, and a load file's `guard.zone` overrides it); `lake.loader.trace`.
The authoritative list is `com.ash.drishtiplatform.lake.LakeOptions`.

### Tutorial: the same data on three stores

Load the same JSON Lines into Delta, Iceberg and files with one configuration that differs only in `target.format`
([the loader section](#the-loader-the-inbox-and-the-upkeep-tools) has the whole walk-through), then read each back through the one read API ([the read API](#the-read-api)): the table list,
the dates, the promoted columns, the rows and the documents come out identical, which is what the parity kit proves for every case.

## The loader, the inbox and the upkeep tools

JSON Lines in, tables out. **One** Java loader (concurrent: the default) and **one** Python path ([the Python section](#the-python-package-drishti_lake)) take the same
configuration file, apply the same rules and write the same summary; the parity kit holds them equal. Rows arrive as JSON Lines, or as a
JSON array (below), plain or `gz` / `zst`, or inside a `zip` / `tar` archive; nothing else is a row format.

### Run a load

```text
java -Xmx8g -cp <class path> com.ash.drishtiplatform.lake.load.LakeLoad --config load.yaml [options]
```

The class path is the `lake-load` module's run-time class path (`./mvnw package dependency:build-classpath -pl lake-load -am -DskipTests
-Dmdep.outputFile=target/cp.txt`, then `lake-load/target/classes:$(cat lake-load/target/cp.txt)`), or your own application's. As a library:
`LakeLoad.run(runtime, args, printStream)` returns the exit code.

| Option | Meaning |
|---|---|
| `--config FILE` | the load's YAML (below); `--set key.path=value` overrides any key (the value is read as YAML; repeatable) |
| `--as-of YYYY-MM-DD` | the business date of every file that does not carry its own |
| `--table T`, `--kind K`, `--pack DIR`, `--key FIELD`, `--mode append\|replace-date\|overwrite-partitions`, `--date-from auto\|name`, `--dataset NAME` | the keys `target.table`, `target.kind`, `source.pack`, `source.id`, `target.mode`, `source.date-from`, `source.dataset` |
| `--future-days N`, `--zone Z`, `--max-drop-share F`, `--force-drop` | the guards: `guard.future-days`, `guard.zone`, `guard.max-drop-share`, `guard.force-drop` (below) |
| `--dry-run`, `--plan` | read and check everything, write nothing |
| `--summary FILE`, `--progress FILE`, `--no-lock`, `--no-run-log`, `--run-id ID`, `--json`, `-q` | reporting and locking |

**Exit codes:** 0 loaded; 2 loaded with rejects; 1 failed (no date that was not committed changed); 3 another run holds the table's lock.

### The configuration

A mapping of `source`, `target`, `parallel`, `memory`, `rejects`, `report`, `guard`, `lock`, `datasets`. An unknown key is refused. A value may be
`${NAME}` (an environment variable); keys and secrets are never taken from the file (S3 credentials come from the AWS default chain).

| Section | Keys |
|---|---|
| `source` | `files` (a file, folder or glob `*` `?` `**`; a list), `recursive`, `storage-options`, `format` (documents, or `loader-rows`: `{domain, kind, id, date, doc, columns}` a line, a row as a lake keeps it; a promoted value the document lacks is the `columns` value, and a vector the document holds in its stored form `{"$vector": "<column>"}` takes its numbers from the `columns` list, a null there no vector, a missing or other value rejected), `id` (the id field), `date`, `as-of`, `date-from`, `promote` (columns beside the document), `vectors`, `flatten`, `partition-by`, `latest-by`, `pack`, `connector`, `dataset`, `archive` |
| `source.archive` | `max-mb`, `max-ratio`, `max-members`, `max-member-mb`, `max-line-mb` (the archive caps for this load, over `lake.archive.*`), `validate` (`rows`, the default, or `structure`) |
| `target` | `format` (`delta`, `iceberg`, `files`), `lake` (a lake file's name), `path` (the table's folder), `domain`, `kind`, `table`, `storage-options`, `mode`, `default-mode`, `batch-id`, `properties`, `iceberg`, `layout`, `contract` |
| `target.layout` | `sort-by`, `file-size-mb`, `row-group-mb`, `compression`, `vector-compression`, `byte-stream-split`, `shard-aligned`, `vector-type` |
| `parallel` | `readers`, `parsers`, `writers`, `queue-mb`, `split-mb` |
| `memory` | `budget-mb` (default half the heap, shared by the reader queue, the parsers' sort buffers and the writers), `sort-buffer-mb`, `spill-dir`, `check-spill-space` |
| `rejects` | `file`, `max-pct` (the share of rejected rows a load may have and still commit), `keep` |
| `report` | `summary`, `manifest`, `progress`, `run-log`, `dry-run` |
| `guard` | `future-days` (0), `zone`, `max-drop-share` (off unless set), `force-drop` (false): the accuracy guards below |

A table's place has two forms: `target.lake` names a lake file ([the lake file](#the-lake-file)) and the table is that file's entry for
`target.kind` (location, format, partitioning, promoted columns, vectors, id, date, latest-by, sort, layout, load mode; a load key that says
otherwise is refused with both values named; a kind the lake file lacks is refused), or `target.path` is the table's own folder
(`<root>/<domain>/<table>`, its layout given in the load). A folder given as `target.lake` is refused, naming both forms (kit case
`load/lake-folder-refused`); `datasets:` loads into a lake file's tables.

### Rules that apply to every load

- **Business date of a file**, in order: the date given (`--as-of`, a `.ready` file's `business-date`), the date in the file name, a tar's
  folder, the business today. A file name is `<table>.<date>.<format>[.<compression>]` (`trades.2026-11-20.jsonl.gz`); anything else is refused
  with the reason, never guessed. **No date after today** (the business zone's, `lake.business.zone`) is ever loaded.
- **Guards** (`guard:`, the same on every store and on the Python path). The **date guard**: a business date after today plus
  `guard.future-days` (0) is refused, whatever gave it (the name, a tar's folder, `--as-of`, a `.ready` file, the rows), before anything is
  written; `guard.zone` names the zone whose today it is (default `lake.business.zone`). The **drop guard**: with `guard.max-drop-share F`,
  a replace that would leave a date (this load's slice of a shared table) with more than F fewer rows than the table holds for it now is
  refused before anything is written, every such date named (`<date> holds N rows, the load brings M (P% fewer)`), a dry run too;
  `guard.force-drop` (or `--force-drop`) lets it through. An append, and a date the table does not hold yet, drop nothing. Off unless a
  share is set: set it for a feed whose dates must not shrink by accident (0.5: half a date). Retention's own guard is
  `lake maintain --keep-days` (below). Kit cases: `load/date-guard-future-days-and-zone`, `load/drop-guard-replace`.
- **Parquet files.** A `.parquet` file is an input like a `.jsonl` one (plain, one split; not a member of a zip or tar, where it is skipped with
  "skipped (not JSON Lines)"): its name is `<table>.<date>.parquet`, the date rules above apply, and each row becomes the JSON line the
  table below says, then goes through the row rule like any other line, so a Parquet file and the JSON Lines it means load the same rows on every
  store and on the Python path (kit cases `inputs/parquet-and-jsonl-twins`, `inputs/parquet-types`). The schema is the file's footer
  (columns by Parquet field id when every field has one, else by name; a file with ids on some fields only is refused). The lake's Parquet code
  loads, converts and writes; it does not query a loose Parquet file in place (that is DuckDB's, which types a decimal as DECIMAL where a
  loaded document holds a double).

  | Parquet | JSON line |
  |---|---|
  | boolean, int8 to int64, uint8 to uint32 | number (true or false) |
  | float, double | number; NaN and infinity become `null` (counted in the report) |
  | decimal(P,S) | a number with its exact digits; **a loaded document holds the nearest double**, as for JSON Lines (a decimal column wider than 15 digits is counted in the report) |
  | date | `"YYYY-MM-DD"` |
  | timestamp (ms, us, ns; with or without a zone) | `"YYYY-MM-DDTHH:MM:SS[.ffffff]"`, with `Z` when the file says UTC; six digits at most, so a nanosecond value is cut to microseconds (a floor, counted in the report); a year outside 1 to 9999 refuses the file |
  | time | `"HH:MM:SS[.ffffff]"` |
  | string, enum, json | string |
  | binary, fixed | base64 string |
  | UUID | its text |
  | list | array (the older two-level and `_tuple` layouts too) |
  | struct | object |
  | map | an object when the keys are text, else an array of `{"key":..., "value":...}` |
  | INT96 | timestamp (Hive and old Spark) |

  Refused by name before a row is read: UINT64 (no signed 64-bit number), FLOAT16, INTERVAL, a repeated field that is not a LIST or MAP, an
  encrypted file or one that is not Parquet. A row group is read whole, so the heap a Parquet input needs is about that of its largest row
  group (the report prints it); write files with row groups of 16 to 128 MB. A Parquet file is not expanded like a text input: the spill space
  check assumes it is eight times its size as JSON Lines.
- **JSON arrays.** A `.json` file or archive member (plain, `.gz`, `.zst`) whose text starts with `[` (after a byte-order mark and white
  space) is a JSON array whose elements are the rows: read as a stream, each element taken as the line a JSON Lines file would hold, so
  the same rows load alike either way (an element that is not an object, or lacks its id, is rejected as such a line is, numbered by
  element). A `.json` file that does not start with `[` is JSON Lines. An array that breaks off, or text after its closing `]`, fails the
  load naming the file and the element. Kit case `inputs/json-array`.
- **Archives.** A `zip` is one table and one business date, its JSON Lines files loose, dated by the archive's name. A tar
  (`.tar`, `.tar.gz`, `.tgz`) is `<table>/<YYYY-MM-DD>/<file>.jsonl[.gz|.zst]`: every member dated by its folder, each table loaded, and any
  other layout refuses the whole archive listing every problem. Absolute or `..` names, links, devices, encrypted members and nested archives
  are refused; the caps are checked from the listing before a byte is decompressed.
- **Archive caps.** Every archive (`.zip`, `.tar`, `.tar.gz`, `.tgz`, `.tar.zip`) and every compressed file (`.gz`, `.zst`) a loader reads
  (the parallel loader, the store loaders' feed, the inbox, the in-memory lake's file source; Java and Python alike) is held to five caps, checked
  from what an archive declares before a byte is decompressed and again on the bytes as they are read. A cap passed refuses the input with a
  message naming the cap and its setting (Java `ArchiveCaps.Exceeded`, Python `archives.LimitError`); reading stops and the load fails as for any other
  refused input. A load file's `source.archive.<cap>` overrides the setting for that load.

  | Setting (environment variable) | Default | Caps |
  |---|---|---|
  | `lake.archive.max-mb` (`LAKE_ARCHIVE_MAX_MB`) | 102400 (100 GB) | the bytes the input expands to in all |
  | `lake.archive.max-ratio` (`LAKE_ARCHIVE_MAX_RATIO`) | 200 | those bytes as a multiple of the input's own size; 1 MB times the ratio is always allowed |
  | `lake.archive.max-members` (`LAKE_ARCHIVE_MAX_MEMBERS`) | 100000 | the entries of an archive |
  | `lake.archive.max-member-mb` (`LAKE_ARCHIVE_MAX_MEMBER_MB`) | 20480 (20 GB) | the bytes one entry expands to: its stored bytes, and its JSON Lines text when it is compressed itself |
  | `lake.archive.max-line-mb` (`LAKE_ARCHIVE_MAX_LINE_MB`) | 256 | the bytes of one line of text (a row), which a reader holds whole before it parses it; it applies to plain files too |

  The defaults are sized for real feeds of hundreds of MB to a few GB: JSON Lines compresses 5 to 20 times, far under the ratio; one day's
  file of a table is far under the entry cap; and one row is far under the line cap. Nothing an archive holds is unpacked to disk: each
  entry is streamed, so the size caps bound the time and the work an input can cost, and the memory a reader holds is bounded by the line
  cap (one line, held whole to be parsed; a JSON array's element too, refused as it grows) and by the header entries of a tar (a long
  name or a pax header, at most 16 MB each and 256 MB for all of a tar's together, refused beyond; a sparse entry is refused),
  never by an entry's size. A ZIP's central directory is read only when it lies inside the file and has room for the entries it counts.
  Raise `max-member-mb` and `max-mb` for a single day's file larger than 20 GB, and `max-line-mb` for rows larger than 256 MB.
  The Python loader holds a row decoded as Python objects, which can take many times the row's size in memory (deeply nested arrays the
  most): size the Python loader's memory for the largest row it may meet, or load very large rows with the Java loader.
  A host checks a stored archive the same way before anything reads it (an upload) with `com.ash.drishtiplatform.lake.load.ArchiveCheck.check(Path)`
  (or `check(Path, settings)`): a `.zip`, `.xlsx`, `.tar`, `.tar.gz`, `.tgz`, `.tar.zip` or plain `.gz` or `.zst`, whatever it holds, through the loader's
  listing and name guard; every entry is decompressed and counted, nothing written. It returns the files and the bytes they expand to, or
  throws the loader's refusal (`ArchiveCheck.refused(e)` tells it from a failure to read the file, `ArchiveCheck.cap(e)` names the cap
  passed); `check(Path, name, settings)` reads the type from `name` (an upload stored under a temporary name). It reads `.zst` as it does
  `.gz`. The check does not parse rows: an archive that passes can still be refused at load by the line cap or a row rule.
- **Modes.** `replace-date` (the old words `replace` and `overwrite-dates` are accepted with one WARN per load; they are deprecated): each business date of the input replaces that date's rows in one commit;
  `overwrite-partitions`: of each business date only the partitions the input brings (its `partition-by` values after the date, an empty
  value as null) are replaced, in one commit, and the date's other partitions stay (a feed re-sending one legal entity's day, systems that
  each write their own partition of a shared table); without `partition-by` it replaces the date; with the drop guard (`guard.max-drop-share`,
  which counts whole dates) it is refused, so give one of the two; `append`: rows are added, and with `target.batch-id` each batch is
  committed once per date (a retry is skipped). The same on Delta, Iceberg, files and the Python path (kit case
  `load/overwrite-partitions`). Where the mode came from (given, the lake file, the inbox default, the rules' default) is in the summary's
  `modeFrom`, the mode in `mode`.
- **Table properties.** `target.properties` are set when the load creates the table (an existing table keeps its own). Two mean the same
  on every store and are written as the format's own property:

  | Product name | Delta | Iceberg | files |
  |---|---|---|---|
  | `lake.append-only: true` | `delta.appendOnly` | `lake.append-only` (Iceberg has none) | `lake.append-only` |
  | `lake.retention-hours: H` | `delta.deletedFileRetentionDuration` and `delta.logRetentionDuration` (`interval N days`, or hours) | `history.expire.max-snapshot-age-ms` | `lake.retention-hours` |

  Any format's native name of the two is taken too (Delta's on an Iceberg table, say) and written as the target's; two names of one
  property with different values, a value that is not one, and a key with the prefix of tables written before Drishti Lake are refused.
  Every other key is the format's own and is written as given (the files store keeps them in `_log/<table>/properties.json`). An
  **append-only** table takes appends only: a replace (`overwrite-dates`, `overwrite-partitions`), a delete of dates, row retention or
  keep-days that would remove rows, and an undo that would remove rows are refused with `<domain>/<table> is append-only (lake.append-only):
  ... is refused; the table takes appends only`; compaction, relayout, checkpoints and vacuum change no row and run (on Delta their removes
  carry `dataChange: false`, as OPTIMIZE's). The **retention** is a floor for `lake maintain --vacuum-hours` (below): time travel always
  reaches back that far. Kit case `properties/retention-and-append-only`; `TableStore.properties` and `TableProperties.effective` read
  them back.
- **Rows.** One line, one row: JSON, an object, the id, the date, the vectors, then `target.contract` ([Data contracts](#data-contracts)); a line
  with two faults is rejected for the first. Rejects are counted by reason; over `rejects.max-pct` nothing commits. Several rows of one id on
  one date: `latest-by` decides, else the last read.
- **Commits.** One commit per business date. A load never leaves a date half written. The summary's `commit.dates.<date>` gives
  `version`, one meaning on every store: a number that grows with every commit of the table (Delta's table version, the Iceberg
  snapshot's sequence number, the files store's log number), so a later commit always has a larger version; and `nativeVersion`, the
  store's own id of that commit, the one a read at a version takes (`TableStore.versions`, `AsOf`): Delta's and the files store's version
  itself, Iceberg's snapshot id. The manifest's dates carry both.
- **Loads at once.** A load's base is the table as it found it when it started. A replace is optimistic on every store (Delta, Iceberg,
  files; local disk, S3, memory): when another writer changed the date (this load's slice of it) after that, the load commits nothing for
  the date, says `<domain>/<table>: <date> was replaced or changed by another load while this one ran ... run it again` and exits 1; the
  other load's rows stand. Appends of one date at once all land. The lock (`--no-lock` turns it off) only makes loads of one lake on one
  machine wait for each other.
- **The newest load.** Where a date holds several loads' copies of an id (appends), the reader keeps the copy of the **later commit**
  (the table version, the data sequence number, the files log's order), whatever the loaders' clocks said: a run id (`--run-id`, or the
  loader's start time) is a name, never an order, and no value in the data decides between two commits. Every rewrite of a date keeps
  that answer: compaction, an undo and row retention write the rows readers see into files of their own and every older copy (by id,
  in the readers' order) into files marked as **files of older copies** (on Delta the add action's tag `lake.copies: older`, on Iceberg
  `-older-` in the file's name), which readers put before the commit's other files. Kit cases `maintain/compact-commit-order` (loads
  committed in the order opposite to their run ids, then compaction and undo) and `retention/ttl-keeps-commit-order`.
- **New columns.** A promoted or vector column first sent by a later load of an existing table is **added** to the table, nullable, on
  every store (Delta: one metadata commit, as merge-schema writes it; Iceberg: a schema update; files: the table's column list; the Python
  path: delta-rs's add-columns); no file is rewritten, so the rows written before read it as **null** (never filled from their documents,
  by the load or by maintenance). A Delta table under column mapping or in-commit timestamps (written by another engine) is not widened
  by the loader: such a load is **refused**, naming the column, nothing written. A column is never accepted and dropped. Kit case
  `load/new-promoted-column`.
- **Output.** A local lake gets `_drishti-lake/` beside its tables: `runs/<run>.json` (the summary), `runs/<run>.manifest.json` (every file
  written, with its row counts and key bounds), `runs.log`, `last-run.json`, and the lock.

### Undo, delete, retention, check

Every row carries the `_load_id` of its load (`<run-id>.<n>`, listed in the summary's `loads`).

```text
LakeUndo      --lake ROOT --load-id ID [--table domain/table ...] [--dry-run] [--json]
LakeRetention --lake ROOT --format delta|iceberg|files --table domain/table --dates 2026-11-20[,2026-11-01..2026-11-10] [--dry-run] [--json]
LakeRetention --lake ROOT --format delta|iceberg|files --table domain/table [--ttl 8h] [--on FIELD] [--max-rows N] [--dry-run] [--json]
LakeCheck     check [--dir LAKEFILES]
```

All in `com.ash.drishtiplatform.lake.load`, run like `LakeLoad`. **Undo** removes exactly a load's rows, one commit per table and date; a load that replaced a date
is undone by restoring the date as it was (rows appended by later loads kept). **Retention** removes whole business dates (`--dates`) in one
commit, or the rows older than `--ttl` on a field (default the `arrived_at` column, else the business date) or beyond `--max-rows`. **Check**
reads the lake files and the tables on disk and reports findings.
The same commands are `python -m drishti_lake undo|retention|check|maintain|lakes` ([the Python section](#the-python-package-drishti_lake)).

### Maintenance: `lake maintain`

One table's upkeep, the same options and the same order on every store (Delta, Iceberg, files; local disk, S3, memory), through the
official libraries (Delta Kernel, iceberg-core), each step an ordinary commit:

```text
LakeMaintain --lake ROOT --format delta|iceberg|files --table domain/table
    [--keep-days N [--as-of D] [--zone Z] [--max-drop-share F] [--force-drop]] [--floor-days D]
    [--ttl 8h [--on FIELD] [--max-rows N]] [--relayout [--file-rows N] [--dates D,D|D..D] [--force]] [--compact [--target-file-mb 128]] [--checkpoint] [--vacuum-hours H] [--dry-run] [--json]
```

| Step | Delta | Iceberg | Files |
|---|---|---|---|
| `--keep-days N` | the business dates before the day N business days (Monday to Friday) before `--as-of` (the business today in `--zone`) removed in one commit: `--as-of` and the N business days before it stay, counted on the calendar, never from the newest date the table holds (Monday with 2 keeps from the Thursday before); **refused, nothing removed, over `--max-drop-share` (0.5) of the table's rows** unless `--force-drop`; never a date within `--floor-days` of `--as-of` | same | same |
| `--relayout` | a table laid out by id: each date whose files drifted from it (two files sharing an id range, a file over the table's `lake.layout.file-rows`, 250,000, more files than its rows need) rewritten as readers see it (each id's newest copy), sorted by id into files of `file-rows` (`--file-rows N`: N instead, a host's own layout; `--dates` only those dates; `--force` even a date in the layout: another codec, smaller row groups), each file its own id range, one commit a date (Delta Kernel); a table laid out by more than the id (`lake.layout.sort-by`) is left in its order | the same, by iceberg-core | a day file that holds an id twice rewritten with the last copy of each, sorted by id |
| `--ttl` / `--max-rows` | the row retention above | same | same |
| `--compact` | each date in two or more files under `--target-file-mb` rewritten (OPTIMIZE), one commit a date, every row kept: the rows readers see in the table's order (by id, or its `sort-by` then the id), every older copy an append left in one more file of older copies (by id, in the readers' order: the commit, never the run id), so the newest copy is still the one read and an undo still finds the older; a date already in that form is left | each date in more files than its rows need (or with delete files, or drifted from its id order) rewritten into files of the table's `file-rows`, every row kept, the older copies as on Delta; a table laid out by more than the id keeps that order | nothing to do: a date is one day file |
| `--checkpoint` | a checkpoint of the latest version | the manifests regrouped one per month | nothing to do: the day files are the current state |
| `--vacuum-hours H` | the data files no version of the last H hours references deleted (VACUUM) | the snapshots older than H expired, then orphan files | the log's content files of versions older than H deleted |

Vacuum keeps every version committed in the last H hours and the version current at the cut, so time travel reaches back H hours; an older
version is then refused by name. A file no commit names (a load still running, or one that died) goes only when it is older than 72 hours
as well. `--floor-days D` raises H to D days, and the table's own retention (`lake.retention-hours` or its native name, above) raises it
to that (the line says `vacuum Nh (the table's lake.retention-hours)`). A dry run changes nothing and says what would change. The printed line is the same on every
store (the table's dates and rows before and after, the steps run); `--json` gives each step's detail (dates compacted, files and bytes
vacuumed). The run fails (exit 1) for an absent table, a negative `--vacuum-hours`, or the drop guard; a Delta vacuum that cannot match
every file of the latest version to the table's folder deletes nothing. The parity kit's cases: `maintain/compact-checkpoint-vacuum`,
`maintain/keep-days-and-drop-guard`, `maintain/sorted-layout`. `IcebergMaintenance` (an Iceberg lake's domains at once: relayout, `--columns`, undo) stays the Iceberg
store's own tool.

### The inbox: hand-over by `.ready` files

A host that wants files to arrive by dropping them in a folder runs the **data inbox** (`com.ash.drishtiplatform.lake.inbox`: `DataInbox`, `Cycle`; its
settings are `DataLoadSettings`, bound by the host). A cycle, on the owner node only: finds the ready, stable files (a file is ready when its
`<file>.ready` marker sits beside it, or `ready.all` is in the folder, and it is taken only once its size and time have not changed for `stableSeconds`; a file with no marker is never touched), claims the whole batch into `inprocess/<run>/`, skips
files whose SHA-256 was loaded before (the **ledger**), routes each file to a table (`Routes`, rules supplied by the host), loads the files of one
table in one loader run, records the outcome, moves the files with their reports to `outbox/` (or `failed/`), and finally signals the host. Every
step is written to the ledger before it is acted on, so a stopped run is finished by `Recovery`.

The inbox runs its cycles on its own clock (`start()`: every `interval`, the first after a minute or one interval if shorter), or a host's
scheduler drives them (`startDriven()`, then `fire(next)` at each due cycle). Either way a cycle due while a run still loads is recorded as
skipped, and Load now (`runNow`) works the same. The in-memory lake has the same pair: `start()` refills each table by its `every`;
`startDriven()` leaves every refill to the host, which calls `refillNow(table, trigger, next)` by the table's `every` or `cron` line.

A `.ready` file is empty or a YAML (or JSON) mapping of these keys only: `business-date`, `table`, `pack`, `kind`, `connector`, `mode`, `new-table`, `key`,
`folders`, `sha256` (checked against the file), `rows` (checked), `hold`, `lake`. A host may add rules (`ReadyRule`) that decide whether a hand-over
may load now.

### Tutorial: load, look, undo, delete

Run these in an empty folder with JDK 25 and the class path of the loader in `$CP` (see "Run a load").

**1. Data.** `in/trades.2026-11-20.jsonl`:

```json
{"TRADE_ID":"T-1","DESK":"FX","BOOK":"B1","NOTIONAL":1000000.5,"LEGS":[{"LEG":1,"RATE":0.012},{"LEG":2,"RATE":0.0131}]}
{"TRADE_ID":"T-2","DESK":"RATES","BOOK":"B2","NOTIONAL":250000,"LEGS":[]}
{"TRADE_ID":"T-3","DESK":"FX","BOOK":"B1","NOTIONAL":75000}
```

**2. Configuration.** `load.yaml` (use absolute paths; one file, the format is the only difference between the three stores):

```yaml
source:
  files: /work/in/*.jsonl
  id: TRADE_ID
  promote: [DESK, BOOK, NOTIONAL]
target:
  format: delta                 # or iceberg, or files
  path: /work/lake/risk/trade   # the table's folder (or lake: <name>, a lake file's entry)
  domain: risk
  kind: trade
```

**3. Load.**

```text
java -Xmx2g -cp "$CP" com.ash.drishtiplatform.lake.load.LakeLoad --config load.yaml
documents read: 3, rows written: 3, rejected: 0
  business date 2026-11-20 from the name of trades.2026-11-20.jsonl
  ...
... lake-build ok exit=0 run=<run id> domain=risk kind=trade engine=java-loader mode=append rows=3 rejected=0 dates=1 partitions=1 seconds=1.5
```

The table is `/work/lake/risk/trade` (Delta: `_delta_log/` and `business_date=2026-11-20/`); for `files` it is `/work/lake/risk/2026-11-20/trade.jsonl`. The
libraries print their own log lines to the console too. Read it back with the read API ([the read API](#the-read-api)).

**4. Undo, as a dry run, then for real.** The load id is the key in the summary's `loads` (`/work/lake/_drishti-lake/runs/<run>.json`):

```text
java -cp "$CP" com.ash.drishtiplatform.lake.load.LakeUndo --lake /work/lake --load-id <run id>.1 --dry-run --json
[ { "table" : "risk/trade", "date" : "2026-11-20", "removed" : 3, "restored" : 0, "replaced" : false, "version" : -1 } ]
```

**5. Delete a whole date, on any store.**

```text
java -cp "$CP" com.ash.drishtiplatform.lake.load.LakeRetention --lake /work/lake --format delta --table risk/trade --dates 2026-11-20 --dry-run --json
{"table":"risk/trade","format":"delta","dryRun":true,"held":["2026-11-20"],"dropped":3,"dates":[{"date":"2026-11-20","rows":3,"dropped":3}]}
```

The same lines, with `--format iceberg` or `files` on a lake loaded with that `target.format`, give the same answer. The same load runs from Python with
`python -m drishti_lake load --config load.yaml` ([the Python section](#the-python-package-drishti_lake)): `--engine auto` (the default, or `LAKE_ENGINE`) and `java` hand every store, Delta included, to the Java loader; without its jar the load is refused in words. `--engine python` is the one explicit Python path (delta-rs, a Delta table only).

## Parquet files: convert and write

Parquet is a format the lake reads and writes at its edge; it is not a store. The tool (`python -m drishti_lake parquet`, or `java -cp <class path>
com.ash.drishtiplatform.lake.load.ParquetTool`):

```text
parquet to-jsonl   IN.parquet OUT.jsonl|OUT.jsonl.gz|-       a Parquet file as JSON Lines (the table of the loader rules above); - is standard output
parquet to-parquet IN.jsonl[.gz] OUT.parquet [--codec zstd|snappy|gzip|uncompressed] [--row-group-mb N] [--sample N]
parquet columns    IN.parquet                                 the row count, then each column: its name, its Iceberg type, its Drishti column type
```

Exit 0 done, 1 refused (the words are on standard error after `parquet: `), 2 wrong arguments. `to-parquet` writes Iceberg field ids and, by default, zstd
with 16 MB row groups. Its schema is inferred over **the whole file** (`--sample N`: the first N lines only; a later line that does not fit is then
refused): numbers are long or double, a number of both kinds is double, text, dates and timestamps with a zone widen to string, objects are structs
(their fields united), arrays are lists (every element read), every column is optional. A line that does not fit a column is refused naming the
file, the line and the field (`trades.jsonl:3: field a: ...`), and no partial output is left. The Java API is `ParquetFiles` (`write`, `lines`, `rows`, `columns`).

### Tutorial: a Parquet file into a lake and out again

**1. A Parquet file.** `trades.2026-11-20.jsonl` as in the tutorial above, written as Parquet:

```text
python -m drishti_lake parquet to-parquet in/trades.2026-11-20.jsonl in/trades.2026-11-20.parquet
python -m drishti_lake parquet columns in/trades.2026-11-20.parquet
```

**2. Load it.** The same `load.yaml` with `source.files: in/*.parquet`; `java ... LakeLoad --config load.yaml` prints a `Parquet:` line (rows, files, the
largest row group, and any value cut). The lake's rows are those of the JSON Lines file.

**3. Back to lines.** `python -m drishti_lake parquet to-jsonl in/trades.2026-11-20.parquet -` prints the rows as JSON Lines; a decimal keeps its exact digits
there, where a loaded document holds the nearest double.

## The read API

How a host reads a lake: `com.ash.drishtiplatform.lake.read` (module `lake-api`), the same on Delta, Iceberg and files, and on each of them in memory. Own types
only (records, interfaces, `String`, `double[]`, `java.time`): no Delta Kernel, Iceberg or Parquet type is in a public signature, which a build
guard enforces. The reasoning is in [DESIGN.md](DESIGN.md), the measurements in [BENCHMARK.md](BENCHMARK.md).

```text
LakeRuntime -> TableStore.open(runtime, LakeAddress) -> LakeReader
                                                          LakeReader.table(name) -> TableReader
                                                                                      TableReader.snapshot(AsOf) -> TableSnapshot   (immutable)
```

| Type | What it gives |
|---|---|
| `LakeAddress` | where a domain's tables are: `LakeAddress.of(root, domain)`, or `of(runtime, settings)` from a connector's settings (`root`, `domain`, storage options, catalog, `relocate`, `table.<name>` for a table read from a folder of another name) |
| `LakeReader` | `format()`, `tables()`, `newTables(known)`, `health(now)`, `problems()`, `foreign(name, shape)` (a table another engine wrote), `refresh()`, `purge()`, `close()` |
| `TableReader` | `name()`, `identity()` (`delta:<id>`, `iceberg:<uuid>`, `files:<id>`), `snapshot(AsOf)` |
| `AsOf` | `AsOf.LATEST`, `AsOf.version(n)` (Delta version, Iceberg snapshot id, files commit number), `AsOf.time(instant)` (newest commit at or before it); a version no longer held is an `IOException` naming the table |
| `TableSnapshot` | `version()`, `committed()`, `columns()`, `idColumn()`, `promoted()`, `vectorColumns()`, `dates()`, `day(date)` (files, rows, bytes, per-file bounds: from the log alone, no data read), `ids(date)` (sorted `IdMap`), `document(date, file, id)`, `documents(date, sink)`, `columns(date, asks)` (promoted columns as arrays), `vectors(request, sink)`, `vectorsOf(date, file, ids, columns)`, `scanFile(date, file, columns, where, sink)`; deleted rows (deletion vectors, delete files) are never returned |
| `IdMaps` | a sorted id map written to and opened from a memory-mapped file (`IdMaps.write`, `open`) |
| `ReadProblems` | what could not be read (a missing file, a corrupt footer), recorded rather than thrown, so a reader serves what it can and says what it could not |

Whole-row scans, with projection and pushdown (`Expr`), stay on the store: `TableStore.scan(runtime, TableRef, ScanRequest)` returns a
`RowScan`. There is one way to do each job. Vector rows are delivered into one reused buffer per decoding piece (`VectorSink.row(id, buf,
length, texts)`), so no row is allocated on the way.

### Tutorial: one read, three stores

After the three loads of [the loader section](#the-loader-the-inbox-and-the-upkeep-tools) (lakes `/work/jl-delta`, `/work/jl-iceberg`, `/work/jl-files`, domain `risk`, kind `trade`), this program reads
each. Run it with `java -cp "$CP" ReadEx.java /work` (the loader's class path):

```java
import com.ash.drishtiplatform.lake.LakeRuntime;
import com.ash.drishtiplatform.lake.load.Stores;
import com.ash.drishtiplatform.lake.read.*;
import com.ash.drishtiplatform.lake.spi.AsOf;
import java.time.Instant;
import java.time.LocalDate;
import java.util.*;

public class ReadEx {
  public static void main(String[] a) throws Exception {
    LakeRuntime rt = LakeRuntime.fromProcess();
    for (String format : List.of("delta", "iceberg", "files")) {
      LakeAddress where = LakeAddress.of(a[0] + "/jl-" + format, "risk");
      try (LakeReader lake = Stores.of(rt, format).open(rt, where)) {
        System.out.println(format + ": reachable=" + lake.health(Instant.now()).reachable() + " tables=" + lake.tables());
        TableSnapshot t = lake.table("trade").snapshot(AsOf.LATEST).orElseThrow();
        LocalDate day = t.dates().last();
        System.out.println("  dates=" + t.dates() + " promoted=" + t.promoted().keySet() + " rows on " + day + "=" + t.day(day).orElseThrow().rows());
        List<String> ids = new ArrayList<>();
        t.documents(day, (id, json) -> ids.add(id + " " + json.length() + " chars"));
        Collections.sort(ids);
        System.out.println("  documents: " + ids);
      }
    }
  }
}
```

The output, identical for the three stores (the libraries' own log lines are not shown):

```text
delta: reachable=true tables=[trade]
  dates=[2026-11-20] promoted=[DESK, BOOK, NOTIONAL] rows on 2026-11-20=3
  documents: [T-1 119 chars, T-2 73 chars, T-3 59 chars]
iceberg: reachable=true tables=[trade]
  ...the same two lines...
files: reachable=true tables=[trade]
  ...the same two lines...
```

A runtime built for a host (own catalog, extra storage providers such as `mem://`) uses `LakeRuntime.builder()` (`.options`, `.settings`,
`.catalog`, `.storage`, `.store`); `LakeRuntime.fromProcess()` reads the process's `-D` properties and environment, as the command lines do.
There is no static registry, no `ServiceLoader` and no hidden system-property read: two runtimes in one JVM are independent.

### A table's history, protocol and properties

Three questions about one table, answered the same way on Delta, Iceberg and files, and in memory, from `TableStore` (module `lake-api`,
package `com.ash.drishtiplatform.lake.spi`):

| Call | What it gives |
|---|---|
| `history(runtime, table, n)` | the newest `n` commits, newest first, as `TableCommit`: `version`, `committed` (the time time travel uses), `operation`, `parameters`, `metrics`, `engine`. Each `version` is the one `versions` names at the same time, so a commit can be read back with `AsOf.version(n)`. Empty for an absent table; `n` below 1 is refused |
| `protocol(runtime, table)` | what a reader must support, as `TableProtocol` (`applicable`, `readerVersion`, `writerVersion`, sorted `readerFeatures` and `writerFeatures`, and `words`, one line for a page): Delta's reader and writer versions and table features, Iceberg's format version, and for files "not applicable" with the reason (plain JSON Lines and a log have no versions). Empty for an absent table |
| `properties(runtime, table)` | the table's properties as its store holds them: Delta's configuration, Iceberg's table properties, the files store's `properties.json` |

The operation is in the store's own words (Delta `WRITE`, Iceberg `append`, files `replace`, `append`, `delete` or `undo`); a commit that does not
say gives empty text or maps, never null. The history is read through Delta Kernel for Delta, iceberg-core's snapshot log for Iceberg and the
log for files: the same answer for the same commits on every store, and for a Delta table the same as delta-rs gives.

```java
List<TableCommit> last = store.history(runtime, table, 5);      // newest first
TableProtocol p = store.protocol(runtime, table).orElseThrow();  // p.words(): "Delta reader version 1, writer version 2"
Map<String, String> props = store.properties(runtime, table);
```

## Data contracts

A **data contract** is the shape of what may be loaded into one kind's table: its fields, their types and presence, the key, the date field,
the cadence and the validation rules. The loader checks every row against the contract **before the first write** (`target.contract`), so a
malformed row is rejected with a reason and never reaches a table. One YAML file per kind, `<kind>.contract.yaml`; one reader and one set of
checks in Java (`lake-contracts`, `com.ash.drishtiplatform.lake.contract`: `Contract`, `ContractChecker`) and in Python (`drishti_lake.contracts`), which say
the same words (`tck/fixtures/contracts/records.json` is their shared cases). The contract files of a product belong to that product; this
repository holds the schema, the readers, the checkers and the page generator.

### The format

The schema is `python/drishti_lake/contracts/schema.json` (JSON Schema, the one home of every key). Required: `kind`, `version` (`1.2`), `status`
(`active`, `retiring`, `planned`), `title`, `description`, `source`, `grain`, `key` (field names), `dated-by` (a field, `snapshot` or `on request`),
`cadence` (`frequency`: `daily`, `intraday`, `static`, `on change`; `due`), `fields`, `validation`, `review`. Optional: `retiring-in`, `replaced-by`,
`id-pattern`, `nested` (the fields of a record or record list, keyed by path such as `KYC` or `LEGS[]`), `links` (a field to another kind), `notes`.

A field has a `name`, a `type` (`text`, `id`, `integer`, `amount`, `rate`, `date`, `timestamp`, `boolean`, `vector`, `record`, `record list`, `text list`, `id list`,
`date list`, `list`, `unknown`) and a `presence` (`required`, `optional`, `derived`: computed, never loaded), and may carry `unit`, `description`, `example`,
`enum`, `pattern`, `note`. A validation rule is one of `required`, `unique`, `enum`, `pattern`, `link`, `range`, `vector-length`, `type`.

**A host's own keys** (an owner, a binding hint) are declared as a *profile* (`{"properties": {...}, "required": [...]}`): the core schema refuses an
unknown key, a profile accepts the host's, and the readers hand them back untouched (`Contract.host`, `Contract.node()`).

A sample, with its generated page: [tck/fixtures/contracts/desk/contracts/position.contract.yaml](../tck/fixtures/contracts/desk/contracts/position.contract.yaml) and
[contracts/desk.md](contracts/desk.md).

### Commands

```text
python -m drishti_lake contracts check FILE... [--profile PROFILE.json]       every file against the schema (with the host's keys when given)
python -m drishti_lake contracts pages FILE... --out DIR [--check]            one page per folder of contracts, and an index; --check writes nothing and fails when a page is stale
```

The pages in [docs/contracts/](contracts/README.md) are **generated** from the sample contracts by the second command and checked with
`--check`; edit the contracts, never the pages. A product regenerates its own pages from its own contract files, with its words through a
`PageProfile`.

### Use in a load

```yaml
target:
  format: delta
  domain: desk
  kind: position
  contract: /abs/path/to/position.contract.yaml
```

With the sample contract and three rows (one good, one `DESK: D9` outside its values, one `POSITION_ID: X-3` outside its pattern), the load commits the
good row and rejects the others by reason (the summary's `rejects`, exit code 2):

```text
the contract of position (version 1.2): DESK: not one of the contract's values                       1
the contract of position (version 1.2): POSITION_ID: does not match ^P-[0-9]+$                        1
```

The check order is part of the rule: JSON, an object, the id, the date, the vectors, then the document against the contract; a row with several
faults is rejected for the first ("; and N more" counts the rest). The words name the field and the rule, never the value. In code (Java):
`ContractChecker.standard().problems(Contract.read(path), recordNode)` returns the problem list and `ContractChecker.reason(contract, problems)` the reject
text; in Python `contracts.Contract.read(path)` then `contracts.record(contract, row)` and `contracts.reason(contract, problems)`. `contracts.drift`
compares a contract with the documents a table holds and with a host's link graph (id patterns, links, fields, required, enums, types).

## The Python package: `drishti_lake`

The Python path of the lake: the Java loader's configuration, rules and summary, writing **Delta** tables through delta-rs (Polars is used when
it is installed, the same table either way), plus the data-contract tools and a front for the Java upkeep tools. Distribution `drishti-lake`,
import `drishti_lake`, Python 3.11 or later, built from `python/` (`pyproject.toml`: `deltalake==1.6.6`, `pyarrow==26.0.1`, `pyyaml`,
`jsonschema==4.26.0`; optional `polars==2.1.0`, `zstandard`). The package never imports a host.

### Install

```text
cd python && pip install -e .                 # or: uv build --wheel python   then   pip install dist/drishti_lake-*.whl
python -m drishti_lake --help
```

### Commands

```text
python -m drishti_lake load --config FILE [--set key.path=value ...] [--as-of YYYY-MM-DD] [--table T] [--kind K] [--mode append|replace-date|overwrite-partitions]
        [--key FIELD] [--date-from auto|name] [--plan] [--summary FILE] [--progress FILE] [--future-days N] [--zone Z] [--max-drop-share F]
        [--force-drop] [--no-lock] [--no-run-log] [--dry-run] [--run-id ID] [--json] [-q] [--engine auto|java|python]
python -m drishti_lake contracts check|pages ...            (the Data contracts section)
python -m drishti_lake undo|retention|check|maintain|lakes|parquet ...    the Java tools, below
```

`load` takes **the same configuration file and flags as the Java loader** ([the loader section](#the-loader-the-inbox-and-the-upkeep-tools)), applies the same rules in the same order (the
configuration checked; each file's business date decided; every line through the row rule; the rows' dates and the reject share checked; one
id's copies on a date resolved; one commit per business date), prints the same summary keys and exits with the same codes (0 loaded, 2 loaded
with rejects, 1 failed, 3 locked). It writes Delta on the local disk (`target.path`, or a lake file's entry); what it does not do is refused **before a row
is read**, naming the Java loader: Iceberg and files, `s3://` and `mem://` tables, `datasets:`, `source.pack`, a lake named by a lake file.

The upkeep commands run the Java tools of the product (`LakeUndo`, `LakeRetention`, `LakeCheck`, `LakeMaintain`, `LakesCli`, `ParquetTool`) so there is
one implementation of each job. Point them at the product's class path with `LAKE_CLASSPATH` (the `lake-load` module's run-time class path, or one
runnable jar); the Java binary is `LAKE_JAVA`, else `$JAVA_HOME/bin/java`, else `java` (JDK 25). Without them the command says what to set.
A **Parquet input** of `python -m drishti_lake load` needs the Java tools on `LAKE_CLASSPATH` too: its lines are read by `parquet to-jsonl`, one implementation of the row rule.

### Modules

| Module | Job |
|---|---|
| `filedate` | table and business date from a file name or a tar's folders; the business today (`LAKE_BUSINESS_ZONE`, default `America/New_York`); no date after today |
| `rowrule` | one line to one row: the checks in their fixed order, the id, constants, flattened fields, vectors, the document text (the same bytes the Java loader writes), partition and promoted values |
| `inputs`, `archives` | `source.files` resolved to files and lines: plain, gzip, zstd, Parquet (through the Java tool), JSON arrays, zip, tar (`.tar.zip` too), with the archive guards and caps (local files only). `archives` is the one archive rule for every Python tool: `plan(path, dataset=None, configured=None, limits=None, layout="feed"\|"rows", today=None)` (a loader's feed, or a host's rows files whose folders are datasets), `Archive(plan)` (`.open(member)`, `.lines(member)`), `read_lines`, `row_counts`, `Limits.defaults(env)` / `Limits.from_env(env, max_mb=, max_ratio=, max_members=, max_member_mb=)`, `expanded(raw, name, size, limits)` (a compressed file held to the caps), `checked_zip(zipfile, name, size, limits)` / `zip_member(zipfile, entry, tally)` (any zip a tool reads, a download of CSV too, held to the guards and caps), `Member` (`archive`, `name`, `dataset`, `size`, `raw`, `day`, `label`), `Plan` (`archive`, `archive_name`, `datasets`, `folders`, `notes`, `size`, `kind`, `members()`, `require()`), `is_archive`, `stem`, `valid_name`, `safe_parts`, `ArchiveError` (a `ValueError`), `LimitError` (an `ArchiveError`: `cap`, `setting`) |
| `config` | the loader's configuration file, read and checked as the Java loader does |
| `delta` | the writer: one commit per business date; the table has `id`, `doc`, `business_date`, the partition and promoted columns, vectors, `_load_id`, `_source_file` |
| `load` | the load itself |
| `contracts` | schema, reader, record and data checks, pages |
| `java` | the front for the Java tools |
| `source` | the one source API: `connect()`, `Lake`, `Table`, `Vectors` (reads through the server, as the caller) |
| `hot` | the hot memory's admin calls: `Hot` |

### Reading through the server: `source` and `hot`

A worker (or a notebook) reads the lake's tables **through a Drishti server, as the person or token that connects**: the server applies masks, row rules and entitlements, and
the worker never opens a store itself. The contract is the Java source plugin's, so a table answers the same whether it sits in Delta, Iceberg, files, PostgreSQL or Aerospike.

```python
from drishti_lake.source import connect

lake = connect()                       # the server address and token from the environment (or url=, token=)
t = lake.table("trade")                # a symbolic table name, never a path
t.latest_date(); t.dates(); t.version()
t.columns(["TRADE_ID", "DESK"], on=day)          # a pyarrow.Table; a masked column is left out, never filled in
t.vectors("PNL", on=day).matrix                  # a read-only numpy view over the Arrow buffer: no copy on this side
t.columns(["TRADE_ID"], on=day, known_at="2026-12-01T09:00:00Z")   # the day as the source knew it then
```

`on` is a business date (none: the latest); `ids=` limits `vectors` to some ids (the table needs one key column; a composite key is refused in words); `known_at` is an ISO-8601 instant
(the source's own time travel; refused when a dated source keeps no earlier versions). A refusal is `SourceRefused` with the server's code and words.

**Two transports, one answer.** `flight` sends every read through the server's Arrow Flight forms as the caller. `mapped` reads the date's **hot** file: a worker the host launched is given a
hand-over function and maps the file it names (columns and the vector matrix are views over the mapping, no copy); outside such a worker it asks the server's route
(`POST /api/v1/sources/{kind}/handover`, as the caller) for a ticket and redeems it, and a hand-over gives the whole date, so filter rows after reading (a `where` or `ids` on a `mapped` read is refused in words). `auto`, the default, takes the
hand-over a worker was given and else `flight`; `LAKE_SOURCE_TRANSPORT` or `connect(transport=...)` forces one. A mapped hand-over ends with the server's release code `DRS-5611`, which the client expects;
any other refusal of that release is a warning. Nothing is cached in the package: two `Lake` objects share no state.

**The hot memory from Python.** A read never names a tier. The administrator's calls are one class over the server's `/api/v1/admin/hot` routes (admin role, audited there):

```python
from drishti_lake.hot import Hot

hot = Hot("http://localhost:18480", token)
hot.status(target="var")                                           # entries, tiers, stamps, warm-up progress
hot.load("var", "2026-12-01", variant="eur")                       # warm now
hot.load("var", "2026-12-31", tier="resident", at="2026-12-31T22:00:00Z")   # scheduled
hot.pin("var", "2026-11-30"); hot.unpin("var", "2026-11-30")
hot.delete(date="2026-10-30")                                      # hot files only, never the lake
hot.schedules(); hot.health()
```

What the tiers are and every `drishti.hot.*` setting: Drishti's OPERATIONS_GUIDE.md section 7.7 and CONFIGURATION.md.

### Tutorial: load Delta from Python and read it back

```text
cd /work                                   # in/trades.2026-11-20.jsonl as in the loader section
cat > load.yaml <<'YAML'
source: {files: /work/in/*.jsonl, id: TRADE_ID, promote: [DESK, BOOK, NOTIONAL]}
target: {format: delta, path: /work/lake/risk/trade, domain: risk, kind: trade}
YAML
python -m drishti_lake load --config load.yaml
loader: delta table /work/lake/risk/trade
  2026-11-20  3 rows
documents read: 3, rows written: 3, rejected: 0
... lake-build ok exit=0 run=<run id> domain=risk kind=trade engine=python mode=append rows=3 rejected=0 dates=1

python -m drishti_lake load --config load.yaml --mode replace-date -q          # the date is replaced, not doubled
python -c "from deltalake import DeltaTable; t=DeltaTable('/work/lake/risk/trade'); print(t.version(), t.to_pyarrow_table().schema.names)"
1 ['id', 'doc', 'business_date', 'DESK', 'BOOK', 'NOTIONAL', '_load_id', '_source_file']
```

The table is a standard Delta table: delta-rs, Spark and the Java read API ([the read API](#the-read-api)) all read it. The tests (`python -m pytest` in
`python/`) and the parity kit's Python row hold this path equal to the Java loader ([TCK.md](TCK.md)).
