"""Held jobs, restarted jobs and memory of production requests (spec
M7, M4), and when a request's jobs in the pool would finish (M9).

The owner, on memory: "we can see how memory is used and we can as for
less memory with condor edit (potentially)"; "Before we worry about who
and how will do it, we need the information to decide if it's even
worth it" (spec-gwmsmon-mcp.md, 2026-12-05).
"""

import json

from gwmsmon import config as gw_config
from gwmsmon.mcp import Files, _pct_at_most, workflow
from gwmsmon.state import MEMORY_BUCKETS, State, _job_health
from tests.test_mcp import _job


def _cfg(tmp_path):
    lines = ["[htcondor]", "pool = test-collector.local:9618"]
    for view in ("prodview", "analysisview", "globalview",
                 "poolview", "factoryview"):
        (tmp_path / view).mkdir()
        lines += [f"[{view}]", f"basedir = {tmp_path / view}"]
    path = tmp_path / "gwmsmon.conf"
    path.write_text("\n".join(lines))
    return gw_config.load(str(path))


def _running(rss_mb, asked=2000, starts=1):
    j = _job("Req", "Proc", 110000, 2, 4, "T2_A", "T2_A")
    j.update(RequestMemory=asked, ResidentSetSize=rss_mb * 1024,
             NumJobStarts=starts)
    return j


def _held(code, reason, site="T2_B"):
    j = _job("Req", "Proc", 110000, 5, 4, "T2_A", site)
    j.update(HoldReasonCode=code, HoldReason=reason)
    return j


def test_job_health_counts():
    view = {}
    for j in ([_running(1000), _running(1500, starts=3), _running(2500)]
              + [_held(34, "memory usage exceeded")] * 2
              + [_held(13, "transfer input failed", site=None)]):
        _job_health(view, j, j["JobStatus"], j["RequestCpus"], "Req")
    idle = _job("Req", "Proc", 110000, 1, 4, "T2_A")
    idle["NumJobStarts"] = 1          # started once, back to idle
    _job_health(view, idle, 1, 4, "Req")
    h = view["_health"]["Req"]
    assert h["held"]["jobs"] == 3 and h["held"]["cores"] == 12
    assert h["held"]["by_code"]["34"] == {"jobs": 2,
                                          "example": "memory usage exceeded"}
    assert h["held"]["by_site"] == {"T2_B": 2, "none": 1}
    # the running job with 3 starts started twice before; the idle one once
    assert h["restarted"] == {"2-3": 1, "1": 1, "running": 1, "idle": 1}
    m = h["memory"]["/Req/Proc"]["2000"]
    assert m["running"] == 3 and m["measured"] == 3
    assert m["used_mb_max"] == 2500 and m["used_mb_sum"] == 5000
    assert sum(m["hist"]) == 3 and len(m["hist"]) == MEMORY_BUCKETS
    assert m["hist"][5] == 1 and m["hist"][7] == 1 and m["hist"][12] == 1


def test_pct_at_most():
    hist = [0] * MEMORY_BUCKETS
    hist[5] = 9                    # 50-60%
    hist[MEMORY_BUCKETS - 1] = 1   # above 300%
    assert _pct_at_most(hist, 0.5) == 60
    assert _pct_at_most(hist, 0.95) is None
    assert _pct_at_most([0] * MEMORY_BUCKETS, 0.5) is None


def test_health_file_and_workflow(tmp_path):
    cfg = _cfg(tmp_path)
    s = State()
    jobs = ([_running(1000)] * 5 + [_running(1800)]
            + [_held(34, "memory usage exceeded")])
    s.update(jobs, summary_ads={}, factory_data={})
    # a finished job, from history, that used more than it asked
    s._add_finished_memory("Req", "/Req/Proc",
                           {"RequestMemory": 2000,
                            "ResidentSetSize": 2600 * 1024}, failed=True)
    s._append_timeseries()
    s.flush_snapshot(cfg)
    prodview = tmp_path / "prodview"
    data = json.loads((prodview / "health.json").read_text())
    r = data["requests"]["Req"]
    assert r["memory_peak"]["/Req/Proc"]["2000"]["used_mb_max"] == 1800
    assert r["memory_finished"]["/Req/Proc"]["2000"]["used_over_asked"] == 1

    # the peak survives a restart and a cycle with less memory used
    s2 = State()
    s2._restore_health(str(prodview))
    s2.update([_running(900)], summary_ads={}, factory_data={})
    s2.flush_snapshot(cfg)
    data = json.loads((prodview / "health.json").read_text())
    assert data["requests"]["Req"]["memory_peak"]["/Req/Proc"]["2000"][
        "used_mb_max"] == 1800

    out = workflow(Files(str(prodview)), "", "Req")
    mem = out["jobs_health"]["memory"][0]
    assert mem["subtask"] == "Proc" and mem["asked_mb"] == 2000
    assert mem["used_mb_max"] == 900 and mem["peak_mb_running_ever"] == 1800
    assert mem["finished"]["used_mb_max"] == 2600
    assert out["finish"]["main_jobs_in_pool"] == 1
