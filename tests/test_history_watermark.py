"""History watermark is the newest record read ("cluster.proc"), not a
CompletionDate.

Schedd history is stored in the order jobs leave the queue. CRAB jobs
leave it ~1h after CompletionDate, so a "CompletionDate < watermark"
stop condition ended each scan at the first late record and missed
~99% of analysis completions (32 of 3262 in an hour on crab3@vocms0121,
2026-10-06).
"""

from gwmsmon import query
from gwmsmon.query import (
    HISTORY_MATCH_CAP,
    _history_since,
    _next_watermark,
    _worker_query_history,
)


def test_job_id_watermark_stops_at_that_record():
    assert _history_since("159423407.0") == ("159423407.0", HISTORY_MATCH_CAP)


def test_timestamp_watermark_keeps_completion_date_bootstrap():
    since, match = _history_since(1759700000.7)
    assert since == "CompletionDate < 1759700000"
    assert match == -1


def test_next_watermark():
    now = 1759700300.0
    # Newest record read becomes the watermark (from either kind).
    assert _next_watermark("10.0", "12.3", now) == "12.3"
    assert _next_watermark(1759700000.0, "12.3", now) == "12.3"
    # Nothing written since the job-id watermark: keep it, don't fall
    # back to a timestamp.
    assert _next_watermark("10.0", None, now) == "10.0"
    # Bootstrap with no records yet: timestamp as before.
    assert _next_watermark(1759700000.0, None, now) == now


def test_worker_passes_since_and_returns_newest_id(monkeypatch):
    calls = []

    class FakeSchedd:
        def __init__(self, ad):
            pass

        def history(self, constraint, projection, match, since):
            calls.append((since, match))
            # newest first, like schedd.history()
            return [
                {"ClusterId": 12, "ProcId": 3, "CompletionDate": 100},
                {"ClusterId": 12, "ProcId": 1, "CompletionDate": 50},
            ]

    monkeypatch.setattr(query.htcondor, "Schedd", FakeSchedd)
    monkeypatch.setattr(query, "_reset_worker_signals", lambda: None)
    proj = ["ClusterId", "ProcId", "CompletionDate"]
    jobs, name, newest = _worker_query_history(
        "crab3@x", "<1.2.3.4:9618>", "crabschedd", "12.0", proj)
    assert calls == [("12.0", HISTORY_MATCH_CAP)]
    assert name == "crab3@x"
    assert newest == "12.3"
    assert [j["_schedd_type"] for j in jobs] == ["crabschedd"] * 2


def test_timestamp_bootstrap_with_empty_scan_takes_newest_id(monkeypatch):
    """CRAB schedd: the newest record already has an older
    CompletionDate than the timestamp watermark, so the scan returns
    nothing. The worker must still return the newest record's id, or
    the schedd never leaves the timestamp watermark."""
    calls = []

    class FakeSchedd:
        def __init__(self, ad):
            pass

        def history(self, constraint, projection, match, since=None):
            calls.append((since, match))
            if match == 1:
                return [{"ClusterId": 165546632, "ProcId": 0}]
            return []

    monkeypatch.setattr(query.htcondor, "Schedd", FakeSchedd)
    monkeypatch.setattr(query, "_reset_worker_signals", lambda: None)
    jobs, _name, newest = _worker_query_history(
        "crab3@x", "<1.2.3.4:9618>", "crabschedd", 1759700000.0,
        ["ClusterId", "ProcId", "CompletionDate"])
    assert jobs == []
    assert newest == "165546632.0"
    assert calls == [("CompletionDate < 1759700000", -1), (None, 1)]


def test_job_id_watermark_with_no_new_records_skips_newest_query(monkeypatch):
    calls = []

    class FakeSchedd:
        def __init__(self, ad):
            pass

        def history(self, constraint, projection, match, since=None):
            calls.append((since, match))
            return []

    monkeypatch.setattr(query.htcondor, "Schedd", FakeSchedd)
    monkeypatch.setattr(query, "_reset_worker_signals", lambda: None)
    jobs, _name, newest = _worker_query_history(
        "crab3@x", "<1.2.3.4:9618>", "crabschedd", "12.0", ["ClusterId"])
    assert (jobs, newest) == ([], None)
    assert calls == [("12.0", HISTORY_MATCH_CAP)]


def test_projection_carries_job_id():
    assert "ClusterId" in query.HISTORY_PROJECTION
    assert "ProcId" in query.HISTORY_PROJECTION
