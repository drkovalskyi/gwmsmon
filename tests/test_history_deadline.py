"""The history phase must finish even when a schedd never answers.

The HTCondor bindings set no timeout, and twice (2026-11-04,
2026-11-19) one blocked call held the cycle until the systemd watchdog
killed the collector an hour later. query_history_parallel now gives
all queries one deadline, skips schedds that miss it (keeping their
watermark) and kills the stuck workers.
"""

import time

from gwmsmon import query


def _history(name, my_address, stype, watermark, projection):
    if name == "hung":
        time.sleep(120)
    return [{"ClusterId": 7, "ProcId": 0, "_schedd": name}], name, "7.0"


def _completed(name, my_address, stype, projection, since):
    if name == "hung":
        time.sleep(120)
    return [{"ClusterId": 8, "ProcId": 0, "_schedd": name}], name


def _info(*names):
    return [({"MyAddress": "<192.0.2.1:9618>"}, n, "crabschedd",
             {"TotalRunningJobs": 1}) for n in names]


def test_hung_schedd_skipped_at_deadline(monkeypatch):
    monkeypatch.setattr(query, "_worker_query_history", _history)
    monkeypatch.setattr(query, "_worker_query_completed", _completed)
    t0 = time.monotonic()
    hist, completed, watermarks = query.query_history_parallel(
        _info("ok", "hung"), {"ok": "6.0", "hung": "5.0"},
        completed_since=0, timeout=2)
    assert time.monotonic() - t0 < 20
    assert watermarks == {"ok": "7.0", "hung": "5.0"}  # hung: unchanged
    assert [j["_schedd"] for j in hist] == ["ok"]
    assert [j["_schedd"] for j in completed] == ["ok"]


def test_no_deadline_hit_reads_everything(monkeypatch):
    monkeypatch.setattr(query, "_worker_query_history", _history)
    monkeypatch.setattr(query, "_worker_query_completed", _completed)
    hist, completed, watermarks = query.query_history_parallel(
        _info("a", "b"), {}, completed_since=0, timeout=30)
    assert watermarks == {"a": "7.0", "b": "7.0"}
    assert len(hist) == 2 and len(completed) == 2
