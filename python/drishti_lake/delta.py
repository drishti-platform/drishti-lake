# Copyright (c) 2026 Ashutosh Sinha <ajsinha@gmail.com>. All rights reserved.
# Drishti Lake. Proprietary: see the LICENSE file at the root of this repository.
"""The Python path's Delta writer (the Java loader's ``DeltaTarget``): ONE commit for every business date of a load, through delta-rs;
and ``write_rows``, the one-file write of rows already in order (the generators'). The only Delta writer of the Python path: one
delta-rs call (``_write``) for both.

The table: ``id``, ``doc`` (text), ``business_date`` (date), the partition columns (text), the promoted columns (``double``, ``array<string>``
or text), the vector columns (``array<double>``), ``_load_id`` and ``_source_file``; partitioned by ``business_date`` then the partition
columns. An existing table keeps its partitioning (another partitioning is refused in the Java loader's words); a column the load sends
that it lacks (a promoted or vector column first sent by a later load) is added, nullable, at the end, as the Java loader adds it: the
rows written before read it as null. A load's dates are ONE commit (Lake 0.9.4: the table moves once, however many dates; a load that
fails before it leaves the table as it was): a replace takes out the dates' files and adds the new ones, an append adds; a batch's append
records ``drishti-batch:<batch>:<date>`` (version 1) for every date in that commit, and is never committed twice. The rows stream into the
commit one date at a time (each date's Arrow table built when the write reaches it). A new table names its statistics columns
(``delta.dataSkippingStatsColumns``, ``stats_columns``: the Java loader's same rule).

**One mechanism, Polars when installed.** A date's rows, in the layout's order (``sort-by``, then the id), become one Arrow table:
built by Polars when it is installed, by pyarrow otherwise. Both give the same table (a test holds them equal), and the same delta-rs
call writes it."""
from __future__ import annotations

import json
import os
import re
from datetime import date

import pyarrow as pa

from . import props, rowrule

LOAD_ID, SOURCE_FILE = "_load_id", "_source_file"
STATS_COLUMNS = "delta.dataSkippingStatsColumns"
ONE_FILE = 1 << 40                    # write_rows: a target file size no write reaches (one file a partition)
_PLAIN = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")


def polars_installed() -> bool:
    if os.environ.get("LAKE_PYTHON_NO_POLARS") == "1":       # the plain path, asked for (its parity test)
        return False
    try:
        import polars  # noqa: F401
        return True
    except ImportError:
        return False


def rows_per_date(path: str, dates: set) -> dict:
    """The rows the Delta table at ``path`` holds on each of ``dates`` (counted, the table read through delta-rs); none when absent."""
    from deltalake import DeltaTable
    if not DeltaTable.is_deltatable(path):
        return {}
    import pyarrow.compute as pc
    t = DeltaTable(path).to_pyarrow_table(columns=["business_date"], partitions=[("business_date", "in", [d.isoformat() for d in sorted(dates)])])
    out = {}
    for d, n in zip(*[c.to_pylist() for c in pc.value_counts(t.column("business_date")).flatten()]):
        out[d] = n
    return out


def stats_columns(columns: list, partitions: list) -> str:
    """The statistics columns of a new table (``delta.dataSkippingStatsColumns``; the Java loader's ``DeltaTarget.statsColumns``): every
    scalar column (text, number, date) but the document and the partition columns, in the table's order, a name that is not a plain
    identifier in backticks. Not the document: two copies of every document in the log; not a partition column: its value is the folder's,
    and Spark refuses one there; not a list or a vector: no minimum."""
    out = []
    for name, kind in columns:
        if kind in ("string", "double", "date") and name != "doc" and name not in partitions:
            out.append(name if _PLAIN.fullmatch(name) else "`" + name.replace("`", "``") + "`")
    return ",".join(out)


def _write(target, data, **kw) -> None:
    """The one delta-rs write of the Python path (the loader's commit and ``write_rows``)."""
    from deltalake import write_deltalake
    write_deltalake(target, data, **kw)


class TableError(Exception):
    """The table refuses the load (its partitioning, its state): the Java loader's words."""


def _type(kind: str):
    return {"double": pa.float64(), "list": pa.list_(pa.string()), "vector": pa.list_(pa.float64()),
            "vector32": pa.list_(pa.float32())}.get(kind, pa.string())


def _field(name: str, kind: str):
    """A nullable Delta column of the loader's kind (``_type``), for a column added to an existing table."""
    from deltalake.schema import ArrayType, Field, PrimitiveType
    element = {"list": "string", "vector": "double", "vector32": "float"}.get(kind)
    t = ArrayType(PrimitiveType(element), True) if element else PrimitiveType({"double": "double", "date": "date"}.get(kind, "string"))
    return Field(name, t, nullable=True)


def _kind_of(t: pa.DataType) -> str:
    if pa.types.is_list(t) or pa.types.is_large_list(t):
        if pa.types.is_string(t.value_type) or pa.types.is_large_string(t.value_type):
            return "list"
        return "vector32" if pa.types.is_float32(t.value_type) else "vector"
    if pa.types.is_floating(t):
        return "double"
    if pa.types.is_date(t):
        return "date"
    return "string"


class Writer:
    """The table of one load (module doc)."""

    def __init__(self, path: str, plan: rowrule.Plan, kinds: list[str], vectors: list[str], batch_id: str | None, appends: bool,
                 float32: bool = False, properties: dict | None = None, partitions_only: bool = False, name: str = ""):
        from deltalake import DeltaTable
        self.path = path
        self.properties = dict(properties or {})       # a new table's (props.for_delta)
        self.partitions_only = partitions_only and not appends
        self.plan = plan
        self.batch_id = batch_id
        self.appends = appends
        self.parts = ["business_date"] + [rowrule.column_name(p) for p in plan.partition_by]
        wanted = [("id", "string"), ("doc", "string"), ("business_date", "date")]
        wanted += [(rowrule.column_name(p), "string") for p in plan.partition_by]
        wanted += [(rowrule.column_name(p), k) for p, k in zip(plan.promote, kinds)]
        wanted += [(rowrule.column_name(v), "vector32" if float32 else "vector") for v in vectors]   # target.layout.vector-type
        wanted += [(LOAD_ID, "string"), (SOURCE_FILE, "string")]
        self.table = DeltaTable(path) if DeltaTable.is_deltatable(path) else None
        self.left_out = []
        if self.table is None:
            self.columns = wanted
            self.properties.setdefault(STATS_COLUMNS, stats_columns(wanted, self.parts))
        else:
            if not appends:
                try:
                    props.refuse_replace(self.table.metadata().configuration, name, partitions_only)
                except ValueError as e:
                    raise TableError(str(e)) from None
            have = list(self.table.metadata().partition_columns)
            if have != self.parts:
                raise TableError(f"{path} is partitioned by [{', '.join(have)}], this load by [{', '.join(self.parts)}] (give the table's "
                                 "partition-by, or write a new table)")
            schema = pa.schema(self.table.schema().to_arrow())
            names = {f.name for f in schema}
            missing = [(n, k) for n, k in wanted if n not in names]
            if missing:                                    # schema evolution: one metadata commit, no file rewritten
                self.table.alter.add_columns([_field(n, k) for n, k in missing])
                self.table = DeltaTable(path)
                schema = pa.schema(self.table.schema().to_arrow())
            self.columns = [(f.name, _kind_of(f.type)) for f in schema]
            names = {n for n, _ in self.columns}
            self.left_out = [n for n, _ in wanted if n not in names]
        self.kinds = dict(zip([rowrule.column_name(p) for p in plan.promote], kinds))
        self.schema = pa.schema([pa.field(n, _type(k) if k != "date" else pa.date32(), True) for n, k in self.columns])

    def column_types(self) -> dict:
        return {n: "vector" if k == "vector32" else k for n, k in self.columns}

    def appended(self, day: date) -> bool:
        """Whether this batch's append of ``day`` is committed already."""
        if not (self.appends and self.batch_id and self.table is not None):
            return False
        return self.table.transaction_version(self._app(day)) is not None

    def _app(self, day: date) -> str:
        return f"drishti-batch:{self.batch_id}:{day.isoformat()}"

    def frame(self, day: date, rows: list, load_ids: dict, sources: dict, sort: list) -> pa.Table:
        """One date's rows as the table's Arrow table, in the layout's order (module doc)."""
        promote_index = {rowrule.column_name(p): i for i, p in enumerate(self.plan.promote)}
        part_index = {rowrule.column_name(p): i for i, p in enumerate(self.plan.partition_by)}
        vector_index = {rowrule.column_name(v): i for i, v in enumerate(self.plan.vectors)}
        ordered = order(rows, sort, self.plan)
        data = {}
        for name, kind in self.columns:
            if name == "id":
                data[name] = [r.ident for r in ordered]
            elif name == "doc":
                data[name] = [r.doc for r in ordered]
            elif name == "business_date":
                data[name] = [day] * len(ordered)
            elif name == LOAD_ID:
                data[name] = [load_ids[r.file] for r in ordered]
            elif name == SOURCE_FILE:
                data[name] = [sources[r.file] for r in ordered]
            elif name in part_index:
                i = part_index[name]
                data[name] = [None if r.partitions[i] in (None, "") else r.partitions[i] for r in ordered]
            elif name in promote_index:
                i = promote_index[name]
                is_id = rowrule.is_id_field(self.plan.promote[i], self.plan.key)
                data[name] = [rowrule.cell(r.promoted[i], kind if kind not in ("vector", "vector32") else "none", is_id) for r in ordered]
            elif name in vector_index:
                i = vector_index[name]
                data[name] = [r.vectors[i] for r in ordered] if kind in ("vector", "vector32") else [None] * len(ordered)
            else:
                data[name] = [None] * len(ordered)                 # a column of the table this load does not give
        if polars_installed():
            import polars as pl
            return pl.DataFrame(data, schema={f.name: pl.from_arrow(pa.array([], f.type)).dtype for f in self.schema},
                                strict=False).to_arrow().cast(self.schema)
        return pa.Table.from_pydict(data, schema=self.schema)

    def commit(self, days: list, frame_of, partitions: dict | None = None) -> int:
        """ONE commit of every date of ``days`` (oldest first): each date's rows (``frame_of(day)``, its Arrow table, built when the
        write reaches it: one date's rows at a time) replace the date (its earlier files out in the same commit) or are added (an append,
        every date's batch id recorded in it). ``partitions``: per date, the partition values its rows bring (overwrite-partitions). A
        failure before the commit (building a date, the write) commits nothing. Returns the table's new version."""
        from deltalake import CommitProperties, DeltaTable, Transaction
        failed = []

        def batches():
            for d in days:
                try:
                    t = frame_of(d)
                except BaseException as e:                       # the date's own error, not the stream's words for it
                    failed.append(e)
                    raise
                yield from t.to_batches()
        reader = pa.RecordBatchReader.from_batches(self.schema, batches())
        props = None
        if self.appends and self.batch_id:
            props = CommitProperties(app_transactions=[Transaction(app_id=self._app(d), version=1) for d in days])
        try:
            if self.table is None:
                _write(self.path, reader, partition_by=self.parts, mode="append", commit_properties=props, configuration=self.properties or None)
                self.table = DeltaTable(self.path)
            elif self.appends:
                _write(self.table, reader, partition_by=self.parts, mode="append", commit_properties=props)
            else:
                _write(self.table, reader, partition_by=self.parts, mode="overwrite", predicate=self._replaced(days, partitions or {}),
                       commit_properties=props)
        except BaseException:
            if failed:
                raise failed[0] from None
            raise
        self.table.update_incremental()
        return self.table.version()

    def _replaced(self, days: list, partitions: dict) -> str:
        """What a replace of ``days`` takes out: each date; with overwrite-partitions only the partition values its rows bring (the Java
        loader's partitionsOnly), an empty value as null."""
        cols = self.parts[1:]
        each = []
        for day in days:
            where = f"business_date = '{day.isoformat()}'"
            if self.partitions_only and cols:
                tuples = sorted({tuple(None if v in (None, "") else v for v in t) for t in partitions.get(day, ())},
                                key=lambda t: [(x is not None, x or "") for x in t])
                one = [" AND ".join(f"{_ident(c)} IS NULL" if v is None else f"{_ident(c)} = {_quote(v)}" for c, v in zip(cols, t)) for t in tuples]
                where += " AND (" + " OR ".join(f"({e})" for e in one) + ")" if one else " AND FALSE"
            each.append(where)
        return each[0] if len(each) == 1 else " OR ".join(f"({w})" for w in each)


def write_rows(path: str, table: pa.Table, mode: str = "append", day: date | None = None, *, row_group_rows: int | None = None,
               stats: list | None = None) -> int:
    """One write of rows already in order (the generators' write: one Parquet file a partition, in one commit): ``mode`` ``append``,
    ``replace-date`` (the business date ``day`` replaced; new columns merge into the schema) or ``overwrite`` (the whole table, its
    schema replaced). Partitioned as the table is (``business_date`` for a new one); a partition column the rows lack is read from each
    document's field of that name. A new table names its statistics columns (``stats``, else ``stats_columns``). Returns the version."""
    from deltalake import DeltaTable, WriterProperties
    if mode not in ("append", "replace-date", "overwrite"):
        raise ValueError(f"write_rows: mode {mode}: append, replace-date or overwrite")
    if mode == "replace-date" and day is None:
        raise ValueError("write_rows: replace-date needs the date it replaces")
    exists = DeltaTable.is_deltatable(path)
    parts = (list(DeltaTable(path).metadata().partition_columns) if exists and mode != "overwrite" else None) or ["business_date"]
    for c in parts:
        if c not in table.column_names:
            values = [json.loads(d).get(c) if d else None for d in table.column("doc").to_pylist()]
            table = table.append_column(c, pa.array([None if v is None else str(v) for v in values], pa.string()))
    if table.column("doc").nbytes > 1_900_000_000:                   # past what one string array's 32-bit offsets address
        table = table.set_column(table.schema.get_field_index("doc"), "doc", table.column("doc").cast(pa.large_string()))
    kw: dict = {"partition_by": parts, "target_file_size": ONE_FILE}
    if row_group_rows:
        kw["writer_properties"] = WriterProperties(max_row_group_size=row_group_rows, compression="SNAPPY")
    if not exists or mode == "overwrite":
        cols = [(f.name, _kind_of(f.type)) for f in table.schema]
        kw["configuration"] = {STATS_COLUMNS: ",".join(stats) if stats is not None else stats_columns(cols, parts)}
    if mode == "overwrite":
        kw.update(mode="overwrite", schema_mode="overwrite")
    elif mode == "replace-date":
        kw.update(mode="overwrite", schema_mode="merge", predicate=f"business_date = '{day.isoformat()}'")
    else:
        kw.update(mode="append", **({"schema_mode": "merge"} if exists else {}))
    _write(path, table.combine_chunks(), **kw)                      # one batch: the rows keep their order in the file
    return DeltaTable(path).version()


def _quote(v: str) -> str:
    return "'" + v.replace("'", "''") + "'"


def _ident(c: str) -> str:
    return '"' + c.replace('"', '""') + '"'


def order(rows: list, sort: list, plan: rowrule.Plan) -> list:
    """The rows of a date in the layout's order: the partition values, then ``sort`` (promoted fields, partition fields, ``id``), then
    the id; a missing value first, a number before text, numbers by value, text by its UTF-8 bytes."""
    keys = []
    for name in sort:
        if name in ("id", plan.key):
            keys.append(("i", 0))
            continue
        hit = None
        for i, p in enumerate(plan.partition_by):
            if name in (p, rowrule.column_name(p)):
                hit = ("p", i)
        for i, p in enumerate(plan.promote):
            if hit is None and name in (p, rowrule.column_name(p)):
                hit = ("c", i)
        if hit is not None:
            keys.append(hit)
    if ("i", 0) not in keys:
        keys.append(("i", 0))

    def comp(v, is_id=False):
        if v is None:
            return (0, b"")
        if rowrule.is_number(v) and not is_id:
            return (1, float(v))
        return (2, (rowrule.id_text(v) if rowrule.is_number(v) else v if isinstance(v, str) else rowrule.text(v)).encode("utf-8"))

    def key(r):
        out = [comp(v) for v in r.partitions]
        for k, i in keys:
            if k == "i":
                out.append((2, r.ident.encode("utf-8")))
            elif k == "p":
                out.append(comp(r.partitions[i]))
            else:
                out.append(comp(r.promoted[i], rowrule.is_id_field(plan.promote[i], plan.key)))
        return out
    return sorted(rows, key=key)
