# Copyright (c) 2026 Ashutosh Sinha <ajsinha@gmail.com>. All rights reserved.
# Drishti Lake. Proprietary: see the LICENSE file at the root of this repository.
"""The hot memory's admin calls from Python (HM section 3): status, load (now or scheduled), pin, unpin, delete, schedules, health. Every call is
one request to the server's ``/api/v1/admin/hot`` routes (admin role, audited there); nothing here touches a hot file. Reads never name a tier:
they are ``Table.columns`` / ``Table.vectors``, which arrive mapped when the date is hot. Standard library only.

    hot = Hot("http://localhost:18480", token)
    hot.status(target="var")
    hot.load("var", "2026-12-01", variant="eur")                    # warm now
    hot.load("var", "2026-12-31", tier="resident", at="2026-12-31T22:00:00Z")   # scheduled
"""
from __future__ import annotations

import json
import urllib.error
import urllib.parse
import urllib.request
from datetime import date, datetime, timezone

ROOT = "/api/v1/admin/hot"
TIERS = ("resident", "mapped")


class HotError(RuntimeError):
    """The server refused (``status`` is the HTTP code, the message is the server's words)."""

    def __init__(self, status: int, message: str):
        super().__init__(f"hot {status}: {message}")
        self.status = status


def _day(d) -> str:
    return d.isoformat() if isinstance(d, date) else str(d)


def _instant(at) -> str:
    if isinstance(at, datetime):
        if at.tzinfo is None:
            at = at.replace(tzinfo=timezone.utc)
        return at.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    return str(at)


class Hot:
    def __init__(self, base_url: str, token: str | None = None, *, transport=None, timeout: float = 30.0):
        self.base = base_url.rstrip("/")
        self.token = token
        self.timeout = timeout
        self._send = transport or self._http

    def _http(self, method: str, url: str, headers: dict) -> tuple[int, bytes]:
        req = urllib.request.Request(url, method=method, headers=headers, data=b"" if method == "POST" else None)
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as r:
                return r.status, r.read()
        except urllib.error.HTTPError as e:
            return e.code, e.read()

    def _call(self, method: str, path: str, **params):
        q = urllib.parse.urlencode({k: v for k, v in params.items() if v is not None and v != ""})
        headers = {"Accept": "application/json"}
        if self.token:
            headers["Authorization"] = f"Bearer {self.token}"
        status, body = self._send(method, f"{self.base}{path}" + (f"?{q}" if q else ""), headers)
        text = body.decode("utf-8") if body else ""
        if status >= 400:
            try:
                text = json.loads(text).get("message", text)
            except (ValueError, AttributeError):
                pass
            raise HotError(status, text)
        return json.loads(text) if text else {}

    def status(self, *, module=None, target=None, date=None, variant=None) -> dict:
        return self._call("GET", ROOT, module=module, target=target, date=_day(date) if date else None, variant=variant)

    def load(self, target: str, date, *, tier: str = "mapped", at=None, variant: str | None = None) -> dict:
        self._tier(tier)
        return self._call("POST", ROOT + "/load", target=target, date=_day(date), variant=variant, tier=tier, at=_instant(at) if at else None)

    def pin(self, target: str, date, *, tier: str = "resident") -> dict:
        self._tier(tier)
        return self._call("POST", ROOT + "/pin", target=target, date=_day(date), tier=tier)

    def unpin(self, target: str, date) -> dict:
        return self._call("POST", ROOT + "/unpin", target=target, date=_day(date))

    def delete(self, *, date=None, module=None, target=None, variant=None, everything: bool = False) -> dict:
        if not (date or module or target or variant or everything):
            raise ValueError("name what to delete (date, module, target, variant) or pass everything=True")
        return self._call("DELETE", ROOT, date=_day(date) if date else None, module=module, target=target, variant=variant,
                          all="true" if everything else None)

    def schedules(self) -> dict:
        return self._call("GET", ROOT + "/schedules")

    def health(self) -> dict:
        return self._call("GET", ROOT + "/health")

    @staticmethod
    def _tier(tier: str) -> None:
        if tier not in TIERS:
            raise ValueError(f"tier is resident or mapped, not {tier!r}")
