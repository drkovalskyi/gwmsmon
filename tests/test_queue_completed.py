"""Completions counted from the queue, and exit-code files that outlive
their data.

A job reaches schedd history only when it leaves the queue: CRAB
schedds keep completed jobs ~1-2h, Tier-0 schedds 10 days. Counting
from history alone showed 1 completion for a Tier-0 owner with ~400
completed jobs in the queue (2026-10-29). update_exit_codes therefore
counts a JobStatus 4 job the first time the queue query returns it and
skips its history record later.

Per-workflow exit-code files of workflows with no buckets left used to
stay on disk with their last counts; they are now deleted, at prune
time and by a sweep of files older than the window.
"""

import configparser
import os
import time

from gwmsmon import query
from gwmsmon.query import _worker_query_completed
from gwmsmon.state import (
    EXIT_CODE_STATE_FILE,
    EXIT_CODE_WINDOW,
    QUEUE_COMPLETED_KEEP,
    State,
)

T0 = "vocms047.cern.ch"


def _job(proc, schedd=T0, **overrides):
    """A completed Tier-0 job record, as the queue or history returns it."""
    base = {
        "ClusterId": 497539,
        "ProcId": proc,
        "JobUniverse": 5,
        "ExitCode": 0,
        "CompletionDate": int(time.time()) - 600,
        "_schedd_type": "tier0schedd",
        "_schedd": schedd,
        "MATCH_GLIDEIN_CMSSite": "T2_CH_CERN",
        "Owner": "dmytro",
        "RemoteUserCpu": 3600,
        "RemoteSysCpu": 0,
        "RemoteWallClockTime": 3600,
        "RequestCpus": 1,
    }
    base.update(overrides)
    return base


def _total(s, key="dmytro/unknown"):
    buckets = s.exit_codes.get("globalview", {}).get(key, {})
    return sum(n for codes in buckets.values() for n in codes.values())


def _make_cfg(tmp_path):
    cfg = configparser.ConfigParser()
    for view in ("prodview", "analysisview", "globalview",
                 "poolview", "factoryview"):
        cfg.add_section(view)
        d = tmp_path / view
        d.mkdir()
        cfg.set(view, "basedir", str(d))
    return cfg


# --- counting each job once ---

def test_queue_job_counted_once_across_cycles():
    s = State()
    s.update_exit_codes([], [_job(0), _job(1)])
    s.update_exit_codes([], [_job(0), _job(1)])  # still in the queue
    assert _total(s) == 2


def test_history_record_of_queue_counted_job_skipped():
    s = State()
    s.update_exit_codes([], [_job(0)])
    s.update_exit_codes([_job(0)], [])  # left the queue
    assert _total(s) == 1
    assert s.queue_completed.get(T0, {}) == {}


def test_history_job_not_seen_in_queue_counted():
    s = State()
    s.update_exit_codes([], [_job(0)])
    s.update_exit_codes([_job(1)], [])
    assert _total(s) == 2


def test_same_job_id_on_another_schedd_counted():
    s = State()
    s.update_exit_codes([], [_job(0)])
    s.update_exit_codes([_job(0, schedd="vocms0500.cern.ch")], [])
    assert _total(s) == 2


def test_queue_completed_expires():
    s = State()
    old = int(time.time()) - QUEUE_COMPLETED_KEEP - 60
    s.queue_completed = {T0: {"1.0": old, "2.0": int(time.time())}}
    s._expire_queue_completed()
    assert s.queue_completed == {T0: {"2.0": s.queue_completed[T0]["2.0"]}}


def test_queue_completed_saved_with_state(tmp_path):
    cfg = _make_cfg(tmp_path)
    s = State()
    s.update_exit_codes([], [_job(0)])
    s.flush_exit_code_state(cfg)
    assert (tmp_path / "globalview" / EXIT_CODE_STATE_FILE).exists()

    r = State()
    r.restore_exit_code_state(cfg)
    r.update_exit_codes([_job(0)], [])  # history after restart
    assert _total(r) == 1


def test_worker_queries_completed_jobs_since(monkeypatch):
    calls = []

    class FakeSchedd:
        def __init__(self, ad):
            pass

        def query(self, constraint, projection):
            calls.append(constraint)
            return [{"ClusterId": 5, "ProcId": 0, "CompletionDate": 200}]

    monkeypatch.setattr(query.htcondor, "Schedd", FakeSchedd)
    monkeypatch.setattr(query, "_reset_worker_signals", lambda: None)
    jobs, name = _worker_query_completed(
        T0, "<1.2.3.4:9618>", "tier0schedd",
        ["ClusterId", "ProcId", "CompletionDate"], 100.7)
    assert calls == ["JobStatus == 4 && CompletionDate >= 100"]
    assert name == T0
    assert jobs[0]["_schedd"] == T0
    assert jobs[0]["_schedd_type"] == "tier0schedd"


# --- exit-code files of workflows with no data left ---

def _flush_gv(s, cfg):
    s._flush_one_view(cfg, "globalview")
    for v in s._dead_wfs:
        s._dead_wfs[v].clear()


def test_pruned_workflow_files_deleted(tmp_path):
    cfg = _make_cfg(tmp_path)
    gv = tmp_path / "globalview"
    s = State()
    s.update_exit_codes([], [_job(0), _job(1, Owner="alice")])
    _flush_gv(s, cfg)
    assert (gv / "dmytro" / "unknown" / "exit_codes.json").exists()
    assert (gv / "dmytro" / "exit_codes.json").exists()

    # dmytro's only bucket leaves the window; alice's stays
    old = int(time.time()) - EXIT_CODE_WINDOW - 3600
    s.exit_codes["globalview"]["dmytro/unknown"] = {
        old // 600 * 600: {"0": 1}}
    s._prune_exit_code_window()
    _flush_gv(s, cfg)

    assert not (gv / "dmytro" / "unknown").exists()
    assert not (gv / "dmytro" / "exit_codes.json").exists()
    assert (gv / "alice" / "unknown" / "exit_codes.json").exists()
    assert (gv / "alice" / "exit_codes.json").exists()


def test_prune_dirs_removes_stale_exit_code_files(tmp_path):
    cfg = _make_cfg(tmp_path)
    gv = tmp_path / "globalview"
    stale_t = time.time() - EXIT_CODE_WINDOW - 7200

    def put(rel, mtime=None, name="exit_codes.json"):
        p = gv / rel / name
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text("{}")
        if mtime:
            os.utime(p, (mtime, mtime))
        return p

    put("cmst0/Repack_old", stale_t)
    put("Wf_only_stale", stale_t)  # prodview-like: emptied, then removed
    put("cmst0/Repack_old", stale_t, "completion_histogram.json")
    fresh = put("cmst0/Repack_new")
    owner_rollup = put("dmytro", stale_t)
    live = put("dmytro", name="detail.json")  # live snapshot file
    code_detail = put("_exitcodes", stale_t, "8028.json")

    State().prune_dirs(cfg)

    assert not (gv / "cmst0" / "Repack_old").exists()
    assert not (gv / "Wf_only_stale").exists()
    assert fresh.exists()
    assert not owner_rollup.exists()
    assert live.exists()
    assert code_detail.exists()


def test_subtask_completions_and_memory_saved_with_state(tmp_path):
    """Per-subtask completions (the request page, the MCP's finish) and
    finished jobs' memory were lost at every restart (2026-12-05)."""
    cfg = _make_cfg(tmp_path)
    s = State()
    job = _job(0, WMAgent_RequestName="Req", WMAgent_SubTaskName="/Req/Proc",
               RequestMemory=2000, ResidentSetSize=1500 * 1024)
    s.update_exit_codes([job], [])
    assert s.exit_codes_by_subtask["Req"]["/Req/Proc"]
    assert s.memory_finished["Req"]["/Req/Proc"]["2000"]["jobs"] == 1
    s.flush_exit_code_state(cfg)
    r = State()
    r.restore_exit_code_state(cfg)
    assert r.exit_codes_by_subtask == s.exit_codes_by_subtask
    assert r.memory_finished == s.memory_finished
