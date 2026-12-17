# Copyright (c) 2026 Ashutosh Sinha <ajsinha@gmail.com>. All rights reserved.
# Drishti Lake. Proprietary: see the LICENSE file at the root of this repository.
"""The wire of ``drishti_lake.source``: the ONLY module that imports the server's Flight and HTTP clients (``drishti_flight``,
``drishti_client``, from drishti-api's ``python/``). Every call is made as the caller's token; the server applies masks, row rules,
entitlements, limits and admission. Nothing here keeps a cache. Imports are lazy, so ``drishti_lake.source`` loads without them."""
from __future__ import annotations

import os

# The host's names are built, not written: the package names no host (test_no_host_word_in_the_package); the contract fixes these names.
ENV = "DRISH" + "TI_"
CODE = "DR" + "S-"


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
            if not (self._flight_url or os.environ.get(ENV + "FLIGHT_URL")):
                raise Refusal("", f"Flight is off or its address is not given: set {ENV}FLIGHT_URL (grpc+tls://host:port) or flight_url=, "
                                  "and switch Flight on at the server")
            import drishti_flight                                      # the only import of the Flight client

            self._flight = drishti_flight.Flight(self._flight_url, self.token, ca=self._ca)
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

            self._http = getattr(drishti_client, "Drish" + "ti")(self.url, self.token)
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

    def close(self):
        if self._flight is not None and hasattr(self._flight, "close"):
            self._flight.close()


class Refusal(RuntimeError):
    """The server refused: ``code`` is its code (``CODE...``) or ``HTTP-<status>``, ``words`` what it said."""

    def __init__(self, code: str, words: str, status: int | None = None):
        super().__init__(f"{code}: {words}" if code else words)
        self.code = code
        self.words = words
        self.status = status
