"""What gwmsmon asks of the pool, and its back-off (gwmsmon.load, M13).

The owner: "The only thing that we should avoid overloading is the
collectors, i.e. asking for a lot more data from them or schedds or
doing it too frequently" (spec-gwmsmon-mcp.md, 2026-12-05).
"""

import json

from gwmsmon import load, query
from tests.test_history_deadline import _completed, _history, _info


def test_estimate_bytes_scales_a_sample():
    recs = [{"a": "x" * 10}] * 1000
    one = len(json.dumps(recs[0]))
    assert load.estimate_bytes(recs) == one * 1000
    assert load.estimate_bytes([]) == 0


def test_busy_schedds_and_history_skips():
    info = [(None, "a", "t", {"RecentDaemonCoreDutyCycle": 0.99}),
            (None, "b", "t", {"RecentDaemonCoreDutyCycle": 0.5}),
            (None, "c", "t", {})]
    busy = load.busy_schedds(info)
    assert busy == {"a": 0.99}
    in_a_row = {}
    for _ in range(load.HISTORY_MAX_SKIPS):
        assert load.history_skips(busy, in_a_row) == {"a"}
    # then read anyway, and the count starts again
    assert load.history_skips(busy, in_a_row) == set()
    assert load.history_skips(busy, in_a_row) == {"a"}
    # no longer busy: forgotten
    assert load.history_skips({}, in_a_row) == set() and not in_a_row


def test_dropping():
    assert load.dropping({"c1": {"RecentDroppedQueries": 3},
                          "c2": {"RecentDroppedQueries": 0},
                          "c3": {"error": "timeout"}}) == ["c1"]


def test_write_keeps_a_day_of_cycles(tmp_path):
    log = load.QueryLog()
    log.add("jobs", "s1", 2.0, 100, 5000)
    log.add("jobs", "s2", 1.0, 50, 2500, failed=True)
    log.skip("history", "s3", "schedd busy")
    old = {"cycles": [{"t": 1000, "by_kind": {}},          # over a day ago
                      {"t": 100_000 - 600, "by_kind": {}}]}
    (tmp_path / load.LOAD_FILE).write_text(json.dumps(old))
    log.started = 100_000 - 120
    out = load.write(str(tmp_path), log, 100_000, 120.0, {}, {"s3": 0.97})
    # a cycle by its start, not by when the file was written
    assert [c["t"] for c in out["cycles"]] == [100_000 - 600, 100_000 - 120]
    k = out["last_cycle"]["by_kind"]["jobs"]
    assert k == {"queries": 2, "seconds": 3.0, "ads": 150, "bytes": 7500,
                 "failed": 1}
    assert out["last_cycle"]["queries"][0]["target"] == "s1"   # slowest first
    assert out["cycles"][-1]["skipped"] == 1
    assert json.loads((tmp_path / load.LOAD_FILE).read_text()) == out


def test_history_skips_busy_schedds_and_keeps_their_place(monkeypatch):
    monkeypatch.setattr(query, "_worker_query_history", _history)
    monkeypatch.setattr(query, "_worker_query_completed", _completed)
    load.LOG.reset()
    hist, completed, watermarks = query.query_history_parallel(
        _info("ok", "busy"), {"ok": "6.0", "busy": "5.0"},
        completed_since=0, timeout=30, skip={"busy"})
    assert {k: v for k, v in watermarks.items()
            if not k.startswith(query.COMPLETED_KEY)} == {"ok": "7.0",
                                                          "busy": "5.0"}
    assert [j["_schedd"] for j in hist] == ["ok"]
    assert [j["_schedd"] for j in completed] == ["ok"]
    assert load.LOG.skipped == [{"kind": "history", "target": "busy",
                                 "why": "schedd busy"}]
    kinds = load.by_kind(load.LOG.queries)
    assert kinds["history"]["queries"] == 1 and kinds["history"]["ads"] == 1
    assert kinds["completed"]["queries"] == 1


def test_failed_queries_carry_since_when(tmp_path):
    log = load.QueryLog()
    log.started = 1000
    log.add("jobs", "vocms0823.cern.ch", 20.0, failed=True)
    out = load.write(str(tmp_path), log, 1100, 100.0, {}, {})
    assert out["last_cycle"]["failed"][0]["failing_since"] == 1000
    log = load.QueryLog()
    log.started = 1300
    log.add("jobs", "vocms0823.cern.ch", 20.0, failed=True)
    out = load.write(str(tmp_path), log, 1400, 100.0, {}, {})
    assert out["last_cycle"]["failed"][0]["failing_since"] == 1000
