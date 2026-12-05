"""EOS log lookups for failed jobs, and failed-job retention.

The per-view flush children looked logs up, so the results never
reached the parent and all records were looked up again every cycle:
190K lookups, the prodview flush growing from 45s to 99s over 4 days
(2026-11-23). Lookups now run in the parent on a schedule, and restore
keeps the 7d of records kept at runtime instead of the last few hours.
"""

import configparser
import json
import time

from gwmsmon import state as state_mod
from gwmsmon.state import (
    LOG_RECHECK_FOUND,
    LOG_RECHECK_MISSING,
    LOG_RECHECK_MISSING_UNTIL,
    State,
    _log_check_due,
)

NOW = 1_800_000_000


def test_log_check_schedule():
    young = NOW - 3600
    old = NOW - LOG_RECHECK_MISSING_UNTIL - 3600
    assert _log_check_due({"ts": young}, NOW)  # never looked up
    assert not _log_check_due(
        {"ts": young, "has_log": False, "log_checked": NOW - 600}, NOW)
    assert _log_check_due(
        {"ts": young, "has_log": False,
         "log_checked": NOW - LOG_RECHECK_MISSING}, NOW)
    assert not _log_check_due(  # missing after a day: final
        {"ts": old, "has_log": False, "log_checked": NOW - 86400}, NOW)
    assert not _log_check_due(
        {"ts": old, "has_log": True, "log_checked": NOW - 3600}, NOW)
    assert _log_check_due(  # found logs leave EOS "recent" after ~3d
        {"ts": old, "has_log": True,
         "log_checked": NOW - LOG_RECHECK_FOUND}, NOW)


def _cfg(tmp_path):
    cfg = configparser.ConfigParser()
    for view in ("prodview", "analysisview", "globalview",
                 "poolview", "factoryview"):
        cfg.add_section(view)
        (tmp_path / view).mkdir()
        cfg.set(view, "basedir", str(tmp_path / view))
    return cfg


def _rec(jobid, age):
    return {"code": "8028", "task": "/WF-A/Task1", "schedd": "vocms0100",
            "jobid": jobid, "retry": 0, "ts": int(time.time()) - age}


def test_lookups_survive_the_flush_fork(tmp_path, monkeypatch):
    monkeypatch.setattr(state_mod, "EOS_LOG_BASE", str(tmp_path / "eos"))
    log = tmp_path / "eos/PRODUCTION/WF-A/Task1/vocms0100-1-0-log.tar.gz"
    log.parent.mkdir(parents=True)
    log.write_bytes(b"x" * 3 * 1024 * 1024)
    s = State()
    s.updated = int(time.time())
    s.failed_job_records = {"prodview": {"T2_CH_CERN": {
        "WF-A": [_rec(1, 600), _rec(2, 600)]}}}

    s.flush_exit_codes(_cfg(tmp_path))

    with_log, without = s.failed_job_records["prodview"]["T2_CH_CERN"]["WF-A"]
    assert with_log["has_log"] and with_log["log_mb"] == 3.0
    assert without["has_log"] is False
    assert s._check_failed_job_logs() == 0  # nothing due again yet
    jobs = json.load(open(tmp_path / "prodview" / "failed_jobs.json"))["jobs"]
    assert {j["jobid"]: j["has_log"] for j in jobs} == {1: True, 2: False}
    assert all("log_checked" not in j for j in jobs)


def test_restore_keeps_7d_of_failed_jobs(tmp_path):
    cfg = _cfg(tmp_path)
    s = State()
    s.failed_job_records = {"prodview": {"T2_CH_CERN": {
        "WF-A": [_rec(1, 2 * 86400), _rec(2, 8 * 86400)]}}}
    s.flush_exit_code_state(cfg)

    r = State()
    r.restore_exit_code_state(cfg)
    kept = r.failed_job_records["prodview"]["T2_CH_CERN"]["WF-A"]
    assert [x["jobid"] for x in kept] == [1]


def test_eos_failure_leaves_records_alone(tmp_path, monkeypatch):
    # an expired ticket or a dead mount: not a missing log, and for
    # records over a day old a missing log would be final
    (tmp_path / "eos").mkdir()
    monkeypatch.setattr(state_mod, "EOS_LOG_BASE", str(tmp_path / "eos"))

    def denied(path):
        raise PermissionError(13, "Permission denied", path)
    monkeypatch.setattr(state_mod.os.path, "getsize", denied)
    s = State()
    s.failed_job_records = {"prodview": {"T2_CH_CERN": {
        "WF-A": [_rec(1, 600)]}}}
    assert s._check_failed_job_logs() == 0
    rec = s.failed_job_records["prodview"]["T2_CH_CERN"]["WF-A"][0]
    assert "has_log" not in rec and "log_checked" not in rec

    monkeypatch.setattr(state_mod, "EOS_LOG_BASE", str(tmp_path / "gone"))
    assert s._check_failed_job_logs() == 0      # EOS not there: skipped
