# Copyright (c) 2026 Ashutosh Sinha <ajsinha@gmail.com>. All rights reserved.
# Drishti Lake. Proprietary: see the LICENSE file at the root of this repository.
"""The hot admin client: one request per call to the admin routes, the variant in the key, refusals as errors."""
import json
from datetime import date, datetime, timezone

import pytest

from drishti_lake.hot import Hot, HotError


def make(answer=(200, b"{}")):
    calls = []

    def send(method, url, headers):
        calls.append((method, url, headers))
        return answer

    return Hot("http://h:1/", "tok", transport=send), calls


def test_each_call_is_one_request_with_the_variant_and_the_token():
    h, calls = make()
    h.status(target="var", date=date(2026, 12, 1), variant="eur")
    h.load("var", "2026-12-01", variant="eur")
    h.load("var", date(2026, 12, 31), tier="resident", at=datetime(2026, 12, 31, 22, tzinfo=timezone.utc))
    h.pin("var", "2026-12-01")
    h.unpin("var", "2026-12-01")
    h.delete(date="2026-12-01", variant="eur")
    h.delete(everything=True)
    assert [(m, u.split("?")[0][len("http://h:1"):]) for m, u, _ in calls] == [
        ("GET", "/api/v1/admin/hot"), ("POST", "/api/v1/admin/hot/load"), ("POST", "/api/v1/admin/hot/load"), ("POST", "/api/v1/admin/hot/pin"),
        ("POST", "/api/v1/admin/hot/unpin"), ("DELETE", "/api/v1/admin/hot"), ("DELETE", "/api/v1/admin/hot")]
    assert "variant=eur" in calls[0][1] and "date=2026-12-01" in calls[0][1]
    assert "at=2026-12-31T22%3A00%3A00Z" in calls[2][1] and "tier=resident" in calls[2][1]
    assert calls[5][1].endswith("?date=2026-12-01&variant=eur") and calls[6][1].endswith("?all=true")
    assert all(c[2]["Authorization"] == "Bearer tok" for c in calls)


def test_refusals_and_bad_arguments():
    h, _ = make((403, json.dumps({"message": "bob is not an administrator"}).encode()))
    with pytest.raises(HotError, match="not an administrator") as e:
        h.pin("var", "2026-12-01")
    assert e.value.status == 403
    with pytest.raises(ValueError):
        h.delete()
    with pytest.raises(ValueError):
        h.pin("var", "2026-12-01", tier="cold")
