# Copyright (c) 2026 Ashutosh Sinha <ajsinha@gmail.com>. All rights reserved.
# Drishti Lake. Proprietary: see the LICENSE file at the root of this repository.
"""One source API for Python, the same contract as the Java source plugin (design: one source plugin, section 4).

    lake = connect()                                   # the server-address and token environment variables (or url=, token=)
    t = lake.table("trade")                            # a symbolic table name, never a path
    t.latest_date(); t.dates(); t.version(); t.fetch("T-1")
    t.columns(["TRADE_ID", "DESK"], on=day)            # pyarrow.Table, as the caller (masks, row rules, entitlements applied by the server)
    t.vectors("PNL", on=day).matrix                    # read-only numpy view over the Arrow buffer (no client-side copy)

Two transports, invisible to the caller: ``flight`` (every read goes through the server's Flight forms as the caller) and ``mapped``
(a file the host maps for a worker it launched: the vector column is a numpy view over the mapping). the ``LAKE_SOURCE_TRANSPORT`` environment variable
(``auto``, ``flight``, ``mapped``) or ``connect(transport=...)`` forces one. Nothing is cached: two ``Lake`` objects share no state, so two
people in one process never see each other's answers. A refusal is ``SourceRefused`` with the server's code and words. No server, no source
API: this module never reads a store by itself."""
from __future__ import annotations

import os
import warnings
from dataclasses import dataclass, field
from datetime import date, datetime, timezone

from . import _flight

__all__ = ["connect", "Lake", "Table", "Vectors", "Stamp", "Health", "SourceRefused"]

TRANSPORTS = ("auto", "flight", "mapped")


class SourceRefused(RuntimeError):
    """A call the source refuses, in words; ``code`` is the server's code (``LK-...`` and the like) when it gave one."""

    def __init__(self, words: str, code: str = ""):
        super().__init__(f"{code}: {words}" if code else words)
        self.code = code
        self.words = words


@dataclass(frozen=True)
class Stamp:
    """The truth about an answer: the data version it is as of, when it was last refreshed (None until the hot memory says), when checked."""

    as_of: str
    refreshed_at: datetime | None
    checked_at: datetime


@dataclass(frozen=True)
class Health:
    state: str                                  # UP, DEGRADED or DOWN
    reasons: list[str] = field(default_factory=list)
    checked_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))


class Vectors:
    """One vector column of a date: ``ids`` (one per row) and ``matrix``, a read-only C-order numpy view (rows x width) over the Arrow
    buffer: this object makes no copy, and keeps the table alive while the view is in use."""

    def __init__(self, ids: list[str], table, column: str):
        import pyarrow as pa

        col = table.column(column)
        arr = col.chunk(0) if col.num_chunks == 1 else col.combine_chunks()          # one chunk: the buffers themselves, not a copy
        if not pa.types.is_fixed_size_list(arr.type):
            raise SourceRefused(f"{column} is not a vector column (fixed-size list of numbers)")
        if arr.null_count:
            raise SourceRefused(f"{column} has rows without a vector on this date")
        width = arr.type.list_size
        values = arr.flatten()
        try:
            flat = values.to_numpy(zero_copy_only=True)
        except pa.ArrowInvalid:
            raise SourceRefused(f"{column} cannot be viewed without a copy") from None
        self.ids = ids
        self._table = table                      # keeps the buffers (and a mapping) alive
        self.matrix = flat.reshape(len(arr), width)
        self.matrix.flags.writeable = False


def _day(d) -> str | None:
    return None if d is None else d.isoformat() if isinstance(d, (date, datetime)) else str(d)


def _instant(k) -> str | None:
    """``known_at`` as the ISO-8601 instant the server reads (UTC, ``Z``); a date alone says no time of day and is refused in words."""
    if k is None:
        return None
    if isinstance(k, datetime):
        return (k if k.tzinfo else k.replace(tzinfo=timezone.utc)).astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f").rstrip("0").rstrip(".") + "Z"
    if isinstance(k, date):
        raise SourceRefused(f"known_at {k.isoformat()} is a date: give an instant (a datetime, or text like 2026-12-01T00:00:00Z)")
    return str(k)


def _lines(where) -> list[str] | None:
    return None if not where else [where] if isinstance(where, str) else list(where)


class Table:
    """One table of the lake. Every method reads as the caller; ``on`` is a business date (None: the latest), ``known_at`` an instant."""

    def __init__(self, lake: "Lake", name: str):
        self._lake = lake
        self.name = name

    # ---- metadata (HTTP) ---------------------------------------------------------------------------------------------------

    def _info(self) -> dict:
        return self._lake._wire.get(f"/data/{self.name}")

    def dates(self) -> list[date]:
        return sorted(date.fromisoformat(d) for d in self._info().get("dates", []))

    def latest_date(self) -> date | None:
        ds = self.dates()
        return ds[-1] if ds else None

    def version(self, on: date | None = None) -> str:
        """An opaque string that changes when the readable rows of the date change (the table's latest date when ``on`` is None)."""
        on = on or self.latest_date()
        if on is None:
            return ""
        c = self._lake._wire.get(f"/data/{self.name}/count", date=_day(on))
        return f"{c.get('total', c.get('rows', 0))}:{c.get('bytes', 0)}"

    def stamp(self, on: date) -> Stamp:
        return Stamp(self.version(on), None, datetime.now(timezone.utc))

    def fetch(self, id: str, *, on=None, known_at=None) -> dict | None:
        """The entity's document, or None when the table holds no such id on that date."""
        try:
            return self._lake._wire.get(f"/entities/{self.name}/{id}/raw", as_of=_day(on), known_at=_instant(known_at))
        except _flight.Refusal as e:
            if e.status == 404:
                return None
            raise SourceRefused(e.words, e.code) from None

    # ---- bulk reads (the transport decides how the bytes travel) ------------------------------------------------------------

    def _request(self, on, columns=None, where=None, known_at=None, **more) -> dict:
        req: dict = {"kind": self.name}
        if on is not None:
            req["on"] = _day(on)
        if known_at is not None:
            req["known_at"] = _instant(known_at)
        if columns is not None:
            req["columns"] = list(columns)
        if where:
            req["where"] = _lines(where)
        req.update({k: v for k, v in more.items() if v is not None})
        return req

    def _table(self, request: dict):
        lake = self._lake
        if lake._transport != "flight":
            h = lake._handover(self.name, request) if lake._handover else None
            if h is not None:
                return _read_mapped(h, request)
            if lake._transport == "mapped":
                return lake._read_handed_over(self.name, request)
        return lake._read(request)

    def columns(self, names: list[str], *, on=None, where=None, known_at=None):
        """The named columns of the date as a ``pyarrow.Table`` (masked columns are left out by the server, never filled in)."""
        return self._table(self._request(on, names, where, known_at))

    def scan(self, columns, *, on=None, where=None, batch_rows: int = 65536):
        """The columns as a ``pyarrow.RecordBatchReader`` of at most ``batch_rows`` rows per batch."""
        import pyarrow as pa

        t = self._table(self._request(on, columns, where, None, batch_rows=batch_rows))
        return pa.RecordBatchReader.from_batches(t.schema, t.to_batches(max_chunksize=batch_rows))

    def documents(self, *, on=None, where=None, known_at=None):
        """Every row of the date as a dict, in the server's order."""
        yield from self._table(self._request(on, None, where, known_at)).to_pylist()

    def vectors(self, column: str, *, on=None, ids=None, known_at=None) -> Vectors:
        """The vector column of the date (of ``ids`` when given) as ``Vectors``; a masked vector column is refused by name."""
        key = self._info().get("key")
        if not key:
            raise SourceRefused(f"{self.name} has no single key column: its vectors cannot be told apart by id")
        req = self._request(on, [key, column], None, known_at, vectors=column, ids=None if ids is None else list(ids))
        t = self._table(req)
        return Vectors([str(i) for i in t.column(key).to_pylist()], t, column)


def _read_mapped(handover: dict, request: dict):
    """A hot date's file the host mapped for this worker: columns come back as views over the mapping (no copy)."""
    import pyarrow as pa

    if request.get("where"):
        raise SourceRefused("a mapped read gives the whole date: filter the rows after reading, or use transport 'flight'")
    loc = str(handover.get("location", ""))
    path = loc[len("file://"):] if loc.startswith("file://") else loc
    table = pa.ipc.open_file(pa.memory_map(path, "r")).read_all()
    cols = request.get("columns")
    if cols:
        missing = [c for c in cols if c not in table.column_names]
        if missing:
            raise SourceRefused("the mapped file has no column " + ", ".join(missing))
        table = table.select(cols)
    ids = request.get("ids")
    if ids is not None:
        key = request["columns"][0]
        import pyarrow.compute as pc

        table = table.filter(pc.is_in(table.column(key), value_set=pa.array([str(i) for i in ids])))
    return table


class Lake:
    """A connection to one server as one caller. Holds no data between calls."""

    def __init__(self, url: str, token: str, transport: str, flight_url: str | None, handover=None, wire=None):
        self.url = url
        self._transport = transport
        self._handover = handover
        self._flight_url = flight_url
        self._wire = wire or _flight.FlightTransport(url, token, flight_url)

    def tables(self) -> list[str]:
        """The symbolic table names this caller may read."""
        return [d["kind"] for d in self._wire.get("/data").get("datasets", [])]

    def table(self, name: str) -> Table:
        return Table(self, name)

    def health(self) -> Health:
        now = datetime.now(timezone.utc)
        try:
            self._wire.get("/health/live")
        except _flight.Refusal as e:
            return Health("DOWN", [e.words or e.code], now)
        return Health("UP", [], now)

    def _read(self, request: dict):
        try:
            return self._wire.read(request)
        except _flight.Refusal as e:
            raise SourceRefused(e.words, e.code) from None

    def _read_handed_over(self, name: str, request: dict):
        """Transport ``mapped`` outside a worker: ask the server's hand-over route (as the caller) for the date, then redeem the one-use
        ticket. A file the host maps is read as a view; a Flight ticket is redeemed through Flight. The server's refusal comes back in its words."""
        body = {"on": request.get("on"), "columns": request.get("columns"), "vectors": request.get("vectors")}
        if request.get("where") or request.get("ids") is not None:
            raise SourceRefused("a hand-over gives the whole date: filter the rows after reading, or use transport 'flight'")
        try:
            h = self._wire.handover(name, {k: v for k, v in body.items() if v is not None})
            if str(h.get("kind", "")).upper() == "MAPPED_FILE":
                table = _read_mapped(h, request)
                try:
                    self._wire.read({"ticket": h.get("ticket")})        # redeeming releases the host's hold; a mapped ticket is no Flight ticket
                except _flight.Refusal as r:
                    # The server releases the hold when it redeems a ticket, then answers with the code the hand-over named (``releaseCode``): that
                    # answer is the expected end. Any other refusal (unknown, someone else's, expired) leaves the hold to its expiry.
                    if not h.get("releaseCode") or str(r.code) != h["releaseCode"]:
                        warnings.warn(f"the release of the mapped hand-over of '{name}' was refused ({r.code}: {r.words}); the server keeps "
                                      f"the hold on the file until the ticket expires (60 s by default)", RuntimeWarning, stacklevel=2)
                return table
            return self._wire.read({"ticket": h.get("ticket")})
        except _flight.Refusal as e:
            raise SourceRefused(e.words, e.code) from None

    def write(self, name: str, data, *, business_date=None, mode=None, load_id=None, batch_id=None) -> dict:
        """Hands rows to the server's data inbox as the caller; the server's JSON answer (the file received, its rows counted). The Java loader
        commits it in the inbox's next cycle, into whatever store the lake file names for ``name``: this method never names a store.

        ``data`` is a ``pyarrow.Table``, a ``RecordBatchReader`` or the path of a JSONL file (plain or ``.gz``). It is staged as JSONL.gz under
        ``TMPDIR`` named ``<name>.<business_date>.jsonl.gz`` (the load name rules: ``filedate``, the one parser; without a date the server
        takes its business today), uploaded, and the staging file removed. ``mode``, ``load_id`` and ``batch_id`` are not carried by the upload
        (they belong to a route rule of the inbox): giving one is refused in words, not dropped."""
        import json
        import gzip
        import shutil
        import tempfile

        from . import filedate

        for k, v in (("mode", mode), ("load_id", load_id), ("batch_id", batch_id)):
            if v is not None:
                raise SourceRefused(f"write({k}=...): the upload carries no {k}; set it in the inbox's route rule for {name}")
        if not name or "/" in name or name.startswith("."):
            raise SourceRefused(f"write: {name!r} is not a table name")
        day = _day(business_date)
        staged = f"{name}.{day}.jsonl.gz" if day else f"{name}.jsonl.gz"
        parsed = filedate.parse(staged)
        if parsed.error or (day and parsed.date != date.fromisoformat(day)):
            raise SourceRefused(f"write: {staged} does not read back as table {name}" + (f" on {day}" if day else "") + f" ({parsed.error or 'the name rules'})")
        folder = tempfile.mkdtemp(prefix="drishti-lake-write-")
        path = os.path.join(folder, staged)
        try:
            if isinstance(data, (str, os.PathLike)):
                src = os.fspath(data)
                if src.endswith(".gz"):
                    shutil.copyfile(src, path)
                else:
                    with open(src, "rb") as f, gzip.open(path, "wb") as g:
                        shutil.copyfileobj(f, g)
            else:
                import pyarrow as pa
                batches = data.to_batches() if isinstance(data, pa.Table) else data
                with gzip.open(path, "wt", encoding="utf-8", newline="\n") as g:
                    for b in batches:
                        for row in b.to_pylist():
                            g.write(json.dumps(row, ensure_ascii=False, default=str, separators=(",", ":")) + "\n")
            try:
                return self._wire.upload(staged, path)
            except _flight.Refusal as e:
                raise SourceRefused(e.words, e.code) from None
        finally:
            shutil.rmtree(folder, ignore_errors=True)

    def close(self):
        self._wire.close()


def connect(url: str | None = None, token: str | None = None, *, transport: str | None = None, flight_url: str | None = None,
            handover=None) -> Lake:
    """Connect as the caller. ``url``/``token``/``flight_url`` beat the host client's own settings (it is their one reader: ``_flight.connection``); a missing one is refused
    in the client's words. ``transport`` beats ``LAKE_SOURCE_TRANSPORT``. ``handover`` is the worker context's function
    ``(table, request) -> {"kind": "MAPPED_FILE", "location": path} | None`` (a worker the host launched)."""
    try:
        url, token, flight_url = _flight.connection(url, token, flight_url)
    except ValueError as e:
        raise SourceRefused(str(e)) from None
    transport = transport or os.environ.get("LAKE_SOURCE_TRANSPORT") or "auto"
    if transport not in TRANSPORTS:
        raise SourceRefused(f"transport is one of {', '.join(TRANSPORTS)}, not '{transport}'")
    return Lake(url, token, transport, flight_url, handover)
