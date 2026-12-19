# Copyright (c) 2026 Ashutosh Sinha <ajsinha@gmail.com>. All rights reserved.
# Drishti Lake. Proprietary: see the LICENSE file at the root of this repository.
"""The wire of ``drishti_lake.source``: the ONLY module that imports the server's Flight and HTTP clients (``drishti_flight``,
``drishti_client``, from drishti-api's ``python/``). Every call is made as the caller's token; the server applies masks, row rules,
entitlements, limits and admission. Nothing here keeps a cache. Imports are lazy, so ``drishti_lake.source`` loads without them."""
from __future__ import annotations

import os

def connection(url, token, flight_url):
    """The connection settings, read by the host's client (the one reader): ``(url, token, flight_url)``; a missing one raises ``ValueError`` in the client's words."""
    import drishti_client                                          # the only import of the HTTP client
    return drishti_client.connection(url, token, flight_url)


def earlier_prefix():
    """The prefix of table properties written before Drishti Lake (the host's word, read from the host's client)."""
    import drishti_client                                          # the only import of the HTTP client
    return drishti_client.EARLIER_TABLE_PREFIX


class FlightTransport:
    """Reads as the token's owner through the Flight ``kind`` form (columns, vectors, scans) and the HTTP reads (tables, dates, one entity)."""

    def __init__(self, url: str, token: str, flight_url: str | None = None, ca: str | None = None, *, flight=None, http=None):
        self.url = url
        self.token = token
        self._flight = flight
        self._http = http
        self._flight_url = flight_url
        self._ca = ca

    # ---- Flight ------------------------------------------------------------------------------------------------------------

    def _flight_client(self):
        if self._flight is None:
            import drishti_flight                                      # the only import of the Flight client

            try:
                self._flight = drishti_flight.Flight(self._flight_url, self.token, ca=self._ca)
            except ValueError as e:                                    # the client's words: no address, not TLS
                raise Refusal("", f"Flight is off or its address is not given: {e}; switch Flight on at the server") from None
        return self._flight

    def read(self, request: dict):
        """One Flight read of the ``kind`` form as ``pyarrow.Table``; a refusal raises ``refused`` (code, words) as ``RuntimeError``."""
        flight = self._flight_client()
        try:
            return flight.read({"form": "kind", "request": request})
        except Exception as e:  # noqa: BLE001 - the Flight client's refusal carries the server's code
            code = getattr(e, "code", "")
            if code:
                raise Refusal(code, getattr(e, "detail", str(e))) from None
            raise

    # ---- HTTP --------------------------------------------------------------------------------------------------------------

    def _client(self):
        if self._http is None:
            import drishti_client                                      # the only import of the HTTP client

            self._http = drishti_client.client(self.url, self.token)
        return self._http

    def get(self, path: str, as_of: str | None = None, known_at: str | None = None, **params):
        """GET ``/api/v1<path>`` as the caller; an HTTP refusal raises ``Refusal`` with the server's code and words."""
        c = self._client()
        try:
            return c._get(path, as_of=as_of, known_at=known_at, **params)
        except Exception as e:  # noqa: BLE001
            if hasattr(e, "status"):
                raise Refusal(getattr(e, "code", f"HTTP-{e.status}"), getattr(e, "detail", str(e)), status=e.status) from None
            raise

    UPLOAD = "/api/v1/admin/dataload/upload"

    def upload(self, name: str, path: str) -> dict:
        """POSTs the file at ``path`` as the raw body to the server's data-inbox upload as ``?file=<name>``, as the caller; the server's JSON answer.
        A refusal raises ``Refusal`` with the server's code and words."""
        import json
        import urllib.error
        import urllib.parse
        import urllib.request

        size = os.path.getsize(path)
        with open(path, "rb") as body:
            req = urllib.request.Request(f"{self.url}{self.UPLOAD}?file={urllib.parse.quote(name, safe='')}", data=body, method="POST")
            req.add_header("Authorization", f"Bearer {self.token}")
            req.add_header("Content-Type", "application/octet-stream")
            req.add_header("Content-Length", str(size))
            try:
                with urllib.request.urlopen(req, timeout=600) as r:
                    text = r.read().decode("utf-8")
            except urllib.error.HTTPError as e:
                try:
                    p = json.loads(e.read().decode("utf-8") or "{}")
                except ValueError:
                    p = {}
                raise Refusal(p.get("code", f"HTTP-{e.code}"), p.get("detail", e.reason), status=e.code) from None
        return json.loads(text) if text.strip() else {}

    HANDOVER = "/api/v1/sources/{kind}/handover"

    def handover(self, kind: str, body: dict) -> dict:
        """POSTs ``body`` (``on``, ``columns``, ``vectors``) to the server's hand-over route as the caller; the server's JSON answer (the
        ticket is the caller's, single use, short lived). A refusal raises ``Refusal`` with the server's code and words."""
        import json
        import urllib.error
        import urllib.parse
        import urllib.request

        req = urllib.request.Request(f"{self.url}{self.HANDOVER.format(kind=urllib.parse.quote(kind, safe=''))}",
                                     data=json.dumps(body).encode("utf-8"), method="POST")
        req.add_header("Authorization", f"Bearer {self.token}")
        req.add_header("Content-Type", "application/json")
        try:
            with urllib.request.urlopen(req, timeout=60) as r:
                text = r.read().decode("utf-8")
        except urllib.error.HTTPError as e:
            try:
                p = json.loads(e.read().decode("utf-8") or "{}")
            except ValueError:
                p = {}
            raise Refusal(p.get("code", f"HTTP-{e.code}"), p.get("detail", e.reason), status=e.code) from None
        return json.loads(text) if text.strip() else {}

    def close(self):
        if self._flight is not None and hasattr(self._flight, "close"):
            self._flight.close()


class Refusal(RuntimeError):
    """The server refused: ``code`` is its code or ``HTTP-<status>``, ``words`` what it said."""

    def __init__(self, code: str, words: str, status: int | None = None):
        super().__init__(f"{code}: {words}" if code else words)
        self.code = code
        self.words = words
        self.status = status
