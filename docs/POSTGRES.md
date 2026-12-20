<!-- Copyright (c) 2026 Ashutosh Sinha <ajsinha@gmail.com>. All rights reserved. Drishti Lake. Proprietary: see LICENSE. -->
# Reading a Drishti lake from PostgreSQL (pg_duckdb)

For a database administrator. PostgreSQL reads the Delta tables of a Drishti lake **in place**, through the
[pg_duckdb](https://github.com/duckdb/pg_duckdb) extension (DuckDB inside Postgres) and DuckDB's `delta` extension. The access is read-only and
nothing is copied. The lake itself, its tables and its read API: [GUIDE.md](GUIDE.md); why it is shaped so: [DESIGN.md](DESIGN.md).

**Status: verified against the published documentation; not yet run against a live Postgres** (no pg_duckdb image was present on the
machine that wrote this page, and none is pulled). The four commands that close that gap are at the end ("Run it once").

**Tested with / versions.** Documentation read on 2026-12-12: pg_duckdb README and `docs/functions.md`, `docs/settings.md`, `docs/secrets.md`,
`docs/types.md` (main branch; Docker tag shown in the README: `pgduckdb/pgduckdb:18-v1.2.2`; PostgreSQL 14 to 19 listed as supported); DuckDB
documentation 2.0, pages "Delta Extension" and "Iceberg Extension: Overview". Which DuckDB release a given pg_duckdb build embeds decides which
`delta_scan` options exist (see Time travel): take it from the release notes of your package.

## What Drishti Lake writes

- **One folder per table**, `<root>/<domain>/<table>/`, holding Parquet data files and a `_delta_log/` folder (the commit JSON files and checkpoints).
  A table's folder is the table; there is no catalog service to ask.
- **Partitioned by `business_date` first**, then the table's own `partition-by` columns ([GUIDE.md](GUIDE.md#the-lake-file)). Every table has `id`
  (text), `doc` (the JSON document as text), `business_date` (date), the partition and promoted columns as typed columns, the vector columns
  (`list<double>`), `_load_id` and `_source_file`.
- **Written with Delta Kernel** (the official library), one commit per business date, with the table's statistics for the columns the table keeps.
- **Protocol.** A table the loader creates takes Kernel's default: no table feature is switched on by Drishti Lake, so it uses **neither deletion
  vectors nor column mapping**, and the plain reader and writer versions (the guide's example reads "Delta reader version 1, writer version 2"). Ask a
  table what it uses: `TableStore.protocol(runtime, table)` (`words()`, `readerFeatures`). A table property given in a load's `target.properties`
  is written as given, so a site that sets a feature there has switched it on; the reader that matters is then the one the protocol names. Retention
  and `lake.append-only` are table properties and change nothing for a reader. DuckDB's `delta` extension reads deletion vectors and column mapping
  in any case, so neither blocks Postgres.
- **Interop** with other Delta readers is a tested property: delta-rs reads these tables, both directions, in every build's gate.
- **Not visible from outside:** a lake whose root is `mem://<store>` lives in the memory of the Drishti process; Postgres cannot read it. A table written as plain JSON
  Lines day files (`target.format: files` in a load file) is not a Delta table either: use a Delta or Iceberg lake for this page.

## Set up

1. **Install pg_duckdb** from the project's packages or its Docker image (README: `docker run -d -e POSTGRES_PASSWORD=duckdb
   pgduckdb/pgduckdb:18-v1.2.2`; or build from source with `make install`). Follow the README for `shared_preload_libraries` and
   `CREATE EXTENSION pg_duckdb;` on your version; the image does it for you.
2. **Load the Delta extension** (a superuser, by default; `duckdb.install_extension` is superuser-only unless granted, per the function docs):

   ```sql
   SELECT duckdb.install_extension('delta');
   ```

   DuckDB's page also says `delta` is autoloaded on first use from the official repository, which needs outbound access from the Postgres host;
   install it once on a host that has none, ahead of time.
3. **Give Postgres read access to the lake.**
   - *A folder on the Postgres host (or a mount):* the `postgres` OS user needs read access to the whole folder, `_delta_log` included. In
     pg_duckdb the local file system is available to superusers and to roles that are members of **both** `pg_read_server_files` and
     `pg_write_server_files` (setting `duckdb.disabled_filesystems` documents it); give the readers' role that membership only if you accept the write
     half, otherwise serve the lake from S3 or a read-only view layer below. `duckdb.postgres_role` names the one role allowed to use DuckDB execution
     and manage secrets (default: superusers only).
   - *S3:* a secret, from `docs/secrets.md`:

     ```sql
     SELECT duckdb.create_simple_secret(type := 'S3', key_id := 'your_access_key_id', secret := 'your_secret_access_key', region := 'us-east-1');
     ```

     The secrets page also shows a credential-chain form (`CREATE SERVER my_s3_secret ... OPTIONS (PROVIDER 'credential_chain');`) and a
     `CREATE USER MAPPING` for keys. Use a read-only key for the lake's bucket.
   - *ADLS / Azure:* `SELECT duckdb.create_azure_secret('<connection string>');` and paths `az://container/path` (DuckDB page).
   - Do not grant `USAGE` on the `duckdb` foreign data wrapper to ordinary users (secrets page).

## Queries

`delta_scan(path)` returns a `duckdb.row`; read columns with `r['column']` and give the call the alias `r` (functions page):

```sql
SELECT r['id'], r['business_date'], r['doc']
FROM delta_scan('/lake/risk/trade') r
WHERE r['business_date'] = '2026-11-20';
```

Paths as the DuckDB page writes them: `file:///path` or a plain path, `s3://bucket/path`, `az://container/path`. The path is the table's folder
(the folder that holds `_delta_log`), `<root>/<domain>/<table>`.

**A view per table, so users see ordinary Postgres relations.** Cast the columns once, here; users then query `lake.trade` like any table.
(`r['col']` has the type `duckdb.unresolved_type`; the types page asks for explicit casts in a SELECT list.)

```sql
CREATE SCHEMA lake;
CREATE VIEW lake.trade AS
SELECT r['id']::text AS id, r['business_date']::date AS business_date, r['doc']::text AS doc
FROM delta_scan('s3://bucket/lake/risk/trade') r;

SELECT business_date, count(*) FROM lake.trade GROUP BY 1 ORDER BY 1;
```

List the table's real columns once (`SELECT * FROM delta_scan('...') r LIMIT 0` in `psql`) and put the promoted columns you need in the view;
leave `_load_id` and `_source_file` out unless you want them. Give users `SELECT` on the schema only; they never need the path, the secret or the
extension rights.

**Partition pruning and file skipping.** DuckDB's page lists "skipping complete files (based on Delta partition information and file statistics)"
and filter pushdown. A filter on `business_date` (the first partition column) or on a `partition-by` column therefore reads only those folders'
files; filter on it whenever you can. A comparison in a `WHERE` clause needs no cast (types page).

**Joining with ordinary Postgres tables.** A scan joins like any relation; the view form is the easy one:

```sql
SELECT d.desk_name, count(*) AS trades
FROM lake.trade t JOIN public.desk d ON d.desk_id = t.desk
WHERE t.business_date = DATE '2026-11-20'
GROUP BY 1;
```

(`desk` here is a promoted column of the table; yours are named by the table's contract or `partition-by`.) The query runs in DuckDB's
engine when it touches a scan; `duckdb.force_execution = true` forces it for a query on Postgres tables only (settings page).

**Time travel.** DuckDB's Delta page: "`SELECT * FROM delta_scan('s3://my_bucket/path', version => 5);` -- since v1.5.4", and an `AT` clause and
timestamp travel since DuckDB 2.0. Drishti Lake's own versions are the Delta versions (`TableStore.versions`, `history`, [GUIDE.md](GUIDE.md#a-tables-history-protocol-and-properties)),
so the version Drishti reports is the one to pass. **Whether the `delta_scan` wrapper of your pg_duckdb build passes `version` through is not
stated by the pg_duckdb functions page (it shows `delta_scan(path TEXT)` only): try it in the run below, and if it is refused, use
Drishti's `AsOf` read.** Time travel reaches back only as far as Drishti's vacuum horizon (`lake maintain --vacuum-hours`, the table's retention floor).

### The version as one relation (aggregate pushdown)

An engine that wants PostgreSQL to aggregate a table's rows takes `snapshot.sqlRelation()` (`lake.read.SqlRelation`, backed by `PgPushdown`): a table expression (`from()`) over exactly the
rows a reader of that version sees, the live segments less the rows an older load shadowed, with the id and every promoted text column
exposed in `COLLATE "C"`. The caller binds its own values (a text with a 0x00 byte, which no row holds, is bound as a stand-in that
equals nothing) and runs on a connection of the lake's read pool (`with`). The relation is built for one version: a new load makes a new one.

## Iceberg lake

Per storage parity the same page works for an Iceberg lake. Install the extension and scan with `iceberg_scan` (functions page, with its named
parameters `version`, `allowed_moved_paths`, `mode`, `metadata_compression_codec`, `skip_schema_inference`, `version_name_format`):

```sql
SELECT duckdb.install_extension('iceberg');
SELECT count(*) FROM iceberg_scan('/lake/risk/trade');
SELECT * FROM iceberg_scan('/lake/risk/trade/metadata/<n>.metadata.json') r LIMIT 10;   -- the exact metadata file, when no version hint is found
```

DuckDB's Iceberg page: a direct read needs a version hint or an explicit version, unless version guessing is enabled; only gzip-compressed
metadata is supported (`metadata_compression_codec = 'gzip'`); a moved table needs `allow_moved_paths = true` (a lake whose root moved, e.g. by
`relocate`); a direct read is read-only; snapshots are chosen by `snapshot_from_id` or `snapshot_from_timestamp` (Drishti's Iceberg `nativeVersion` is
the snapshot id). Tables of a REST, Glue or S3 Tables catalog are reached through an attached catalog, which the pg_duckdb pages do not cover: read
the folder of a path table (catalog `none`) as above. The `iceberg_scan` forms of this section follow the documentation and have not been run.

## Rules and traps

- **Drishti is the only writer.** Postgres never writes to the folder. Do not run `INSERT`, `COPY` or any DuckDB write against a lake path, and give
  the Postgres key read-only rights.
- **Never point a plain Parquet reader at a Delta table** (`parquet_fdw`, `read_parquet('<table folder>/**')`, `read_parquet` on a `.parquet` file).
  A Parquet reader ignores `_delta_log`: it also reads data files an overwrite, a delete of dates, an undo or compaction has removed from the
  table (they stay on disk until vacuum), and it reads the older copies a rewrite keeps. The row counts and sums are **wrong**, without an error.
  Use `delta_scan` (or `iceberg_scan`) only.
- **Computed measures are not columns.** VaR, exposure and the like are computed by the Drishti server on demand; the lake holds trades, positions
  and market data (documents and typed columns). Ask the Drishti server for a measure, or read the result tables the server writes if a deployment
  keeps them; do not recompute a measure in SQL and compare it with the server's number.
- **Concurrency.** A scan reads the last committed version at the time it starts; a load that commits meanwhile is not seen by that query, a
  loader never leaves a date half written (one commit per date), and a query never sees a partial load. Two queries a minute apart may see
  different versions. Pin one version (Time travel) for a report that runs several queries.
- **Maintenance.** `lake maintain` vacuum and retention delete files no version of the horizon references; a query running during it reads a version
  Delta guarantees, but a version pinned older than the horizon is refused.
- **Cost.** Each scan reads the log and the Parquet footers; a view over a large table is as fast as its filters. Always filter on `business_date`.

## Verify it: row count and a sum per table

Compare Drishti's answer and Postgres's for the same table and the same version. Drishti's side (`TableSnapshot`, [GUIDE.md](GUIDE.md#the-read-api)):
`snapshot.version()` and `snapshot.dates()`, with `day(date)` giving the rows of a date from the log alone, and `TableStore.scan` for a sum of a promoted
column. Postgres's side:

```sql
SELECT r['business_date']::date AS d, count(*) AS rows, sum(r['notional']::double precision) AS notional   -- a promoted numeric column of your table
FROM delta_scan('/lake/risk/trade') r GROUP BY 1 ORDER BY 1;
```

The row counts must be equal per date and the sums equal to the last digit the column type holds. A difference means the folder is not the table
the server reads (a copy, a stale mount, a Parquet reader), or a load committed between the two reads: repeat both at the same version.

## Run it once (the commands this page is waiting on)

1. `docker run -d --name pgd -e POSTGRES_PASSWORD=duckdb -v <lake folder>:/lake:ro pgduckdb/pgduckdb:18-v1.2.2` (a port that is not the product's).
2. `psql ... -c "SELECT duckdb.install_extension('delta');"`
3. `psql ... -c "SELECT count(*) FROM delta_scan('/lake/<domain>/<table>');"` and compare with the Drishti count of that table.
4. `psql ... -c "SELECT count(*) FROM delta_scan('/lake/<domain>/<table>', version => 0);"` (settles Time travel), then replace the "Status" line of
   this page and fill "Tested with".
