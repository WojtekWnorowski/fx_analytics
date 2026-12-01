from datetime import date, timedelta

import pytest
import requests

from ingest.backfill import chunk_path, should_skip, write_json_atomic
from ingest.nbp_client import MAX_RANGE_DAYS, NbpApiError, chunk_date_range, fetch_tables


# ---------- chunk_date_range ----------

def test_chunks_cover_range_without_gaps_or_overlaps():
    start, end = date(2002, 1, 2), date(2025, 6, 30)
    chunks = list(chunk_date_range(start, end))
    assert chunks[0][0] == start and chunks[-1][1] == end
    for (_, prev_end), (next_start, _) in zip(chunks, chunks[1:]):
        assert next_start == prev_end + timedelta(days=1)


def test_chunks_respect_max_days_and_year_boundaries():
    for chunk_start, chunk_end in chunk_date_range(date(2010, 1, 1), date(2013, 12, 31)):
        assert (chunk_end - chunk_start).days + 1 <= MAX_RANGE_DAYS
        assert chunk_start.year == chunk_end.year


def test_single_day_range():
    assert list(chunk_date_range(date(2024, 5, 5), date(2024, 5, 5))) == [(date(2024, 5, 5), date(2024, 5, 5))]


def test_end_before_start_raises():
    with pytest.raises(ValueError):
        list(chunk_date_range(date(2024, 5, 6), date(2024, 5, 5)))


# ---------- fetch_tables ----------

class FakeResponse:
    def __init__(self, status_code, payload=None, headers=None):
        self.status_code = status_code
        self._payload = payload
        self.headers = headers or {}

    def json(self):
        return self._payload


class FakeSession:
    def __init__(self, *results):
        self._results = list(results)
        self.calls = []

    def get(self, url, params=None, timeout=None):
        self.calls.append((url, params))
        result = self._results.pop(0)
        if isinstance(result, Exception):
            raise result
        return result


def no_sleep(_):
    pass


def test_success_returns_payload_and_builds_url():
    payload = [{"table": "A", "effectiveDate": "2024-01-02", "rates": []}]
    session = FakeSession(FakeResponse(200, payload))
    out = fetch_tables("a", date(2024, 1, 1), date(2024, 1, 31), session=session, sleep=no_sleep)
    assert out == payload
    assert session.calls[0][0].endswith("/A/2024-01-01/2024-01-31/")
    assert session.calls[0][1] == {"format": "json"}


def test_404_means_no_data():
    session = FakeSession(FakeResponse(404))
    assert fetch_tables("A", date(2024, 1, 6), date(2024, 1, 7), session=session, sleep=no_sleep) == []
    assert len(session.calls) == 1


def test_retries_on_server_error_then_succeeds():
    session = FakeSession(FakeResponse(503), FakeResponse(500), FakeResponse(200, [{"ok": 1}]))
    out = fetch_tables("A", date(2024, 1, 1), date(2024, 1, 31), session=session, sleep=no_sleep)
    assert out == [{"ok": 1}] and len(session.calls) == 3


def test_retries_on_network_error():
    session = FakeSession(requests.ConnectionError("boom"), FakeResponse(200, [{"ok": 1}]))
    out = fetch_tables("A", date(2024, 1, 1), date(2024, 1, 31), session=session, sleep=no_sleep)
    assert out == [{"ok": 1}]


def test_gives_up_after_max_retries():
    session = FakeSession(*[FakeResponse(500) for _ in range(3)])
    with pytest.raises(NbpApiError):
        fetch_tables("A", date(2024, 1, 1), date(2024, 1, 31), session=session, max_retries=2, sleep=no_sleep)
    assert len(session.calls) == 3


def test_unexpected_status_raises_immediately():
    session = FakeSession(FakeResponse(400))
    with pytest.raises(NbpApiError):
        fetch_tables("A", date(2024, 1, 1), date(2024, 1, 31), session=session, sleep=no_sleep)
    assert len(session.calls) == 1


def test_backoff_delays_grow_and_retry_after_is_respected():
    delays = []
    session = FakeSession(FakeResponse(429, headers={"Retry-After": "10"}), FakeResponse(500), FakeResponse(200, []))
    fetch_tables("A", date(2024, 1, 1), date(2024, 1, 31), session=session, backoff=1.0, sleep=delays.append)
    assert delays == [10.0, 2.0]


def test_too_long_range_and_bad_table_rejected():
    with pytest.raises(ValueError):
        fetch_tables("A", date(2024, 1, 1), date(2024, 12, 31), session=FakeSession(), sleep=no_sleep)
    with pytest.raises(ValueError):
        fetch_tables("Z", date(2024, 1, 1), date(2024, 1, 31), session=FakeSession(), sleep=no_sleep)


# ---------- backfill helpers ----------

def test_chunk_path_layout(tmp_path):
    p = chunk_path(tmp_path, "A", date(2024, 1, 1), date(2024, 3, 29))
    assert p == tmp_path / "table=A" / "year=2024" / "2024-01-01_2024-03-29.json"


def test_should_skip_logic(tmp_path):
    today = date(2026, 12, 1)
    path = tmp_path / "x.json"
    assert should_skip(path, date(2020, 1, 31), today, force=False) is False  # plik nie istnieje
    write_json_atomic(path, [])
    assert should_skip(path, date(2020, 1, 31), today, force=False) is True   # stary, kompletny
    assert should_skip(path, date(2020, 1, 31), today, force=True) is False   # wymuszone
    assert should_skip(path, date(2026, 12, 1), today, force=False) is False  # sięga dziś


def test_atomic_write_roundtrip(tmp_path):
    path = tmp_path / "a" / "b.json"
    write_json_atomic(path, [{"zł": 1}])
    assert path.read_text(encoding="utf-8") == '[{"zł": 1}]'
    assert [p.name for p in path.parent.iterdir()] == ["b.json"]
