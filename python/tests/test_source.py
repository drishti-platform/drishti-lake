# Copyright (c) 2026 Ashutosh Sinha <ajsinha@gmail.com>. All rights reserved.
# Drishti Lake. Proprietary: see the LICENSE file at the root of this repository.
"""drishti_lake.source against fakes of the wire (no server): argument precedence, refusals in words, the Flight requests it sends, the vector
view (read-only, no copy), the mapped transport (zero copy over a memory-mapped Arrow file) and the isolation of two callers."""
from datetime import date

import pyarrow as pa
import pytest

from drishti_lake import _flight, source
from drishti_lake.source import SourceRefused, connect

CODE = "X-"                                  # any server code: the package names none

np = pytest.importorskip("numpy")


class FakeFlight:
    def __init__(self, table):
        self.table = table
        self.requests = []

    def read(self, request):
        self.requests.append(request)
        return self.table

    def close(self):
        pass


class FakeHttp:
    def __init__(self, routes):
        self.routes = routes
        self.calls = []

    def _get(self, path, as_of=None, known_at=None, **params):
        self.calls.append((path, as_of, known_at, params))
        r = self.routes.get(path)
        if r is None:
            raise HttpError(404, CODE + "404", "no such thing")
        return r


class HttpError(Exception):
    def __init__(self, status, code, detail):
        super().__init__(detail)
        self.status, self.code, self.detail = status, code, detail


def vector_table(n=3, width=4):
    values = pa.array([float(i) for i in range(n * width)], pa.float64())
    return pa.table({"ID": [f"T{i}" for i in range(n)], "PNL": pa.FixedSizeListArray.from_arrays(values, width)})


def lake_with(table=None, routes=None, token="tok-a", transport="flight", handover=None):
    flight = FakeFlight(table if table is not None else vector_table())
    http = FakeHttp(routes or {"/data": {"datasets": [{"kind": "trade"}, {"kind": "curve"}]},
                               "/data/trade": {"key": "ID", "dates": ["2026-12-02", "2026-12-01"]},
                               "/data/trade/count": {"total": 3, "bytes": 99},
                               "/entities/trade/T0/raw": {"id": "T0"}, "/health/live": {"status": "UP"}})
    wire = _flight.FlightTransport("http://s", token, "grpc+tls://s:1", flight=flight, http=http)
    return source.Lake("http://s", token, transport, "grpc+tls://s:1", handover, wire), flight, http


def fake_client(monkeypatch, env=None):
    """A stand-in for the host's client (the one reader of the connection settings): url/token given beat ``env``; missing: its words."""
    import sys
    import types
    env = env if env is not None else {}

    def connection(url=None, token=None, flight_url=None):
        url, token = url or env.get("url"), token or env.get("token")
        if not url:
            raise ValueError("give the server's address")
        if not token:
            raise ValueError("give a personal API token")
        return url.rstrip("/"), token, flight_url or env.get("flight")
    monkeypatch.setitem(sys.modules, "drishti_client", types.SimpleNamespace(connection=connection, client=lambda u, t: None))
    return env


def test_url_token_and_transport_precedence(monkeypatch):
    env = fake_client(monkeypatch, {"url": "http://env/", "token": "env-token"})
    monkeypatch.setenv("LAKE_SOURCE_TRANSPORT", "flight")
    assert connect().url == "http://env"
    assert connect("http://arg/", "t", transport="auto")._transport == "auto"
    assert connect()._transport == "flight"
    del env["url"]
    with pytest.raises(SourceRefused, match="server's address"):
        connect()
    del env["token"]
    with pytest.raises(SourceRefused, match="personal API token"):
        connect("http://x")
    with pytest.raises(SourceRefused, match="transport is one of"):
        connect("http://x", "t", transport="carrier-pigeon")


def hand_over_by_http(lake, answers):
    """Replaces the wire's hand-over POST by a fake: records (kind, body); ``answers`` is a dict to return or a Refusal to raise."""
    calls = []

    def post(kind, body):
        calls.append((kind, body))
        if isinstance(answers, Exception):
            raise answers
        return answers
    lake._wire.handover = post
    return calls


def test_mapped_outside_a_worker_asks_the_handover_route_and_redeems_the_ticket_once():
    lake, flight, _ = lake_with(transport="mapped")
    calls = hand_over_by_http(lake, {"kind": "FLIGHT", "location": "grpc://s:1", "ticket": "tk-1"})
    t = lake.table("trade").columns(["ID"], on=date(2026, 12, 1))
    assert calls == [("trade", {"on": "2026-12-01", "columns": ["ID"]})]
    assert flight.requests == [{"form": "kind", "request": {"ticket": "tk-1"}}]                      # redeemed once, through Flight, as the caller
    assert t.column_names == ["ID", "PNL"]


def test_mapped_outside_a_worker_sends_the_vector_column_and_reads_a_mapped_file(tmp_path):
    path = tmp_path / "day.arrow"
    t = vector_table(3, 4)
    with pa.OSFile(str(path), "wb") as sink, pa.ipc.new_file(sink, t.schema) as w:
        w.write_table(t)
    lake, flight, _ = lake_with(transport="mapped")
    calls = hand_over_by_http(lake, {"kind": "MAPPED_FILE", "location": path.as_uri(), "ticket": "tk-2"})
    v = lake.table("trade").vectors("PNL", on=date(2026, 12, 1))
    assert calls == [("trade", {"on": "2026-12-01", "columns": ["ID", "PNL"], "vectors": "PNL"})]
    assert v.matrix.shape == (3, 4) and not v.matrix.flags.owndata
    assert flight.requests == [{"form": "kind", "request": {"ticket": "tk-2"}}]                      # the redeem releases the host's hold


def _mapped_with_release_answer(tmp_path, words, code=CODE + "1", release_code=CODE + "11"):
    path = tmp_path / "day.arrow"
    t = vector_table(3, 4)
    with pa.OSFile(str(path), "wb") as sink, pa.ipc.new_file(sink, t.schema) as w:
        w.write_table(t)
    lake, flight, _ = lake_with(transport="mapped")
    hand_over_by_http(lake, {"kind": "MAPPED_FILE", "location": path.as_uri(), "ticket": "tk-3", "releaseCode": release_code})

    def read(request):
        raise _flight.Refusal(code, words)
    lake._wire.read = read
    return lake


def test_a_refused_release_of_a_mapped_ticket_warns_that_the_hold_stays_until_expiry(tmp_path, recwarn):
    lake = _mapped_with_release_answer(tmp_path, "this hand-over ticket is unknown, already used or expired: ask for a new one")
    lake.table("trade").vectors("PNL", on=date(2026, 12, 1))
    w = [x for x in recwarn if issubclass(x.category, RuntimeWarning)]
    assert len(w) == 1 and "'trade'" in str(w[0].message) and "until the ticket expires" in str(w[0].message)


def test_the_expected_answer_to_redeeming_a_mapped_ticket_is_not_a_warning(tmp_path, recwarn):
    lake = _mapped_with_release_answer(tmp_path, "any words at all", code=CODE + "11")
    lake.table("trade").vectors("PNL", on=date(2026, 12, 1))
    assert not [x for x in recwarn if issubclass(x.category, RuntimeWarning)]


def test_the_servers_words_without_its_code_are_not_the_expected_end(tmp_path, recwarn):
    lake = _mapped_with_release_answer(tmp_path, "this hand-over ticket is not a Flight ticket")
    lake.table("trade").vectors("PNL", on=date(2026, 12, 1))
    assert len([x for x in recwarn if issubclass(x.category, RuntimeWarning)]) == 1


def test_a_handover_refusal_is_surfaced_in_the_servers_words():
    lake, flight, _ = lake_with(transport="mapped")
    hand_over_by_http(lake, _flight.Refusal(CODE + "400", "no source of 'trade' hands over here"))
    with pytest.raises(SourceRefused, match="hands over here") as e:
        lake.table("trade").columns(["ID"], on=date(2026, 12, 1))
    assert e.value.code == CODE + "400" and not flight.requests
    with pytest.raises(SourceRefused, match="whole date"):
        lake.table("trade").columns(["ID"], on=date(2026, 12, 1), where="ID = T1")

def test_flight_off_is_refused_in_words(monkeypatch):
    import sys
    import types
    fake_client(monkeypatch)

    def no_address(url, token, ca=None):
        raise ValueError("give the Flight address")
    monkeypatch.setitem(sys.modules, "drishti_flight", types.SimpleNamespace(Flight=no_address))
    lake = connect("http://x", "t", transport="flight")
    with pytest.raises(SourceRefused, match="Flight is off"):
        lake.table("trade").columns(["ID"])


def test_metadata_reads_use_the_http_routes():
    lake, _, _ = lake_with()
    t = lake.table("trade")
    assert lake.tables() == ["trade", "curve"]
    assert t.dates() == [date(2026, 12, 1), date(2026, 12, 2)] and t.latest_date() == date(2026, 12, 2)
    assert t.version() == "3:99" and t.stamp(date(2026, 12, 2)).refreshed_at is None
    assert t.fetch("T0") == {"id": "T0"} and t.fetch("MISSING") is None
    assert lake.health().state == "UP"


def test_columns_scan_and_documents_send_the_contract_fields():
    table = pa.table({"ID": ["b", "a", "c"], "DESK": ["x", "y", "z"]})
    lake, flight, _ = lake_with(table)
    t = lake.table("trade")
    assert t.columns(["ID", "DESK"], on=date(2026, 12, 1), where="DESK = x", known_at=None).equals(table)
    assert flight.requests[-1] == {"form": "kind", "request": {"kind": "trade", "on": "2026-12-01", "columns": ["ID", "DESK"], "where": ["DESK = x"]}}
    batches = list(t.scan(["ID"], on=date(2026, 12, 1), batch_rows=2))
    assert [b.num_rows for b in batches] == [2, 1] and flight.requests[-1]["request"]["batch_rows"] == 2
    assert [d["ID"] for d in t.documents(on=date(2026, 12, 1))] == ["b", "a", "c"]          # the server's order, never sorted here


def test_known_at_is_sent_as_a_utc_instant_and_a_bare_date_is_refused_in_words():
    from datetime import datetime, timedelta, timezone

    table = pa.table({"ID": ["a"]})
    lake, flight, _ = lake_with(table)
    t = lake.table("trade")
    t.columns(["ID"], on=date(2026, 12, 1), known_at=datetime(2026, 11, 30, 12, 0, tzinfo=timezone.utc))
    assert flight.requests[-1]["request"]["known_at"] == "2026-11-30T12:00:00Z"
    t.columns(["ID"], on=date(2026, 12, 1), known_at=datetime(2026, 11, 30, 13, 0, 0, 500000, tzinfo=timezone(timedelta(hours=1))))
    assert flight.requests[-1]["request"]["known_at"] == "2026-11-30T12:00:00.5Z"              # an offset is turned to UTC
    t.columns(["ID"], on=date(2026, 12, 1), known_at="2026-11-30T12:00:00Z")
    assert flight.requests[-1]["request"]["known_at"] == "2026-11-30T12:00:00Z"
    with pytest.raises(SourceRefused, match="is a date: give an instant"):
        t.columns(["ID"], on=date(2026, 12, 1), known_at=date(2026, 11, 30))
    t.columns(["ID"], on=date(2026, 12, 1))
    assert "known_at" not in flight.requests[-1]["request"]


def test_vectors_are_a_read_only_view_without_a_copy():
    lake, flight, _ = lake_with()
    allocated = pa.total_allocated_bytes()
    v = lake.table("trade").vectors("PNL", on=date(2026, 12, 1), ids=["T0", "T2"])
    assert flight.requests[-1]["request"] == {"kind": "trade", "on": "2026-12-01", "columns": ["ID", "PNL"], "vectors": "PNL", "ids": ["T0", "T2"]}
    assert v.ids == ["T0", "T1", "T2"] and v.matrix.shape == (3, 4)
    assert not v.matrix.flags.owndata and not v.matrix.flags.writeable
    assert pa.total_allocated_bytes() == allocated
    with pytest.raises(ValueError):
        v.matrix[0, 0] = 1.0


def test_a_masked_vector_refusal_keeps_the_servers_code_and_words():
    class Refusing(FakeFlight):
        def read(self, request):
            raise HttpError(0, "", "x") if False else _Refused(CODE + "5602", "PNL is masked for you")

    lake, _, _ = lake_with()
    lake._wire._flight = Refusing(None)
    with pytest.raises(SourceRefused, match="PNL is masked") as e:
        lake.table("trade").vectors("PNL", on=date(2026, 12, 1))
    assert e.value.code == CODE + "5602"


class _Refused(Exception):
    def __init__(self, code, detail):
        super().__init__(detail)
        self.code, self.detail = code, detail


def test_mapped_transport_is_zero_copy_over_the_mapping(tmp_path):
    path = tmp_path / "day.arrow"
    t = vector_table(5, 8)
    with pa.OSFile(str(path), "wb") as sink, pa.ipc.new_file(sink, t.schema) as w:
        w.write_table(t)
    calls = []

    def handover(table, request):
        calls.append((table, request))
        return {"kind": "MAPPED_FILE", "location": path.as_uri()}

    lake, flight, _ = lake_with(transport="auto", handover=handover)
    allocated = pa.total_allocated_bytes()
    v = lake.table("trade").vectors("PNL", on=date(2026, 12, 1))
    assert calls and not flight.requests                              # no Flight call: the mapping answered
    assert v.matrix.shape == (5, 8) and not v.matrix.flags.owndata and not v.matrix.flags.writeable
    assert pa.total_allocated_bytes() == allocated                    # nothing was allocated: the bytes are the file's pages
    buf = v._table.column("PNL").chunk(0).flatten().buffers()[1]
    assert v.matrix.__array_interface__["data"][0] == buf.address
    assert np.array_equal(v.matrix, np.arange(40, dtype=float).reshape(5, 8))
    with pytest.raises(SourceRefused, match="whole date"):
        lake.table("trade").columns(["ID"], where="ID = T1")


def test_two_callers_in_one_process_share_nothing():
    a, fa, _ = lake_with(token="tok-a")
    b, fb, _ = lake_with(table=pa.table({"ID": ["only-b"], "PNL": [1.0]}), token="tok-b")
    assert a._wire is not b._wire and a._wire.token == "tok-a" and b._wire.token == "tok-b"
    a.table("trade").columns(["ID"])
    assert fa.requests and not fb.requests
    assert b.table("trade").columns(["ID"]).column("ID").to_pylist() == ["only-b"]
    leaks = [n for n, v in vars(source).items() if isinstance(v, (dict, list, set)) and not n.startswith("__")]
    assert leaks == []
