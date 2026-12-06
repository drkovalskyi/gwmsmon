"""What the collector works out from its snapshot over time
(gwmsmon.trends, spec-gwmsmon-mcp.md section 6), and the MCP tools
that read it: free cores (M1), stuck work (M3), drops (M5), requests
that left the pool (M6), history and finished requests (M12), and
gwmsmon's own load (M13).
"""

import json
import time

from gwmsmon import load, trends
from gwmsmon.mcp import (
    Files,
    finished_requests,
    free_cores,
    gwmsmon_load,
    signals,
    trend,
)

H = 3600


def _snap(run_a=0, idle_cfg=None, requests=None, cats=None):
    """A minimal collector snapshot."""
    wf = {}
    for req, cores in (requests or {}).items():
        wf[req] = {"_metadata": {"CMS_CampaignName": "Camp1",
                                 "CMS_RequestType": "TaskChain"},
                   f"/{req}/Proc": {"Summary": {"CpusInUse": cores,
                                                "CpusPending": 0},
                                    "_priority": {"_min": 110000}}}
    if idle_cfg:
        wf.setdefault("IdleReq", {"_metadata": {}})["/IdleReq/Proc"] = {
            "Summary": {"CpusPending": idle_cfg[3] * idle_cfg[0]},
            "_priority": {"_min": 90000},
            "_debug": {"k": {"MatchingIdle": idle_cfg[3],
                             "CpusPending": idle_cfg[3] * idle_cfg[0],
                             "Cpus": idle_cfg[0], "Memory": idle_cfg[1],
                             "WallTime": idle_cfg[2],
                             "DesiredSites": idle_cfg[4]}}}
    return {"prodview": {
        "totals": {"CpusInUse": run_a, "CpusPending": 0, "Running": 0,
                   "MatchingIdle": 0},
        "sites": {"T2_A": {"CpusInUse": run_a, "CpusPending": 0}},
        "schedds": {}, "priorities": {}, "workflows": wf},
        "_site_cpus_cat": cats if cats is not None else
        {"T2_A": {"production": run_a, "analysis": 0, "tier0": 0,
                  "other": 0}}}


def test_free_slots_by_shape_io_apart():
    by_site = {}
    now = 1000
    trends.add_free_slot(by_site, "T2_A", trends.free_shape(
        {"Cpus": 8, "Memory": 16500, "GLIDEIN_ToDie": now + 10 * H,
         "MyCurrentTime": now, "SlotTypeID": 1}, now))
    trends.add_free_slot(by_site, "T2_A", trends.free_shape(
        {"Cpus": 1, "Memory": 3000, "SlotTypeID": 3}, now))
    assert by_site["T2_A"] == {"slots": 1, "cores": 8, "io_slots": 1,
                               "shapes": {"8|16500|600": 1}}


def test_why_free():
    assert trends.why_free("8|16000|600", []) == "no_idle_job"
    # (cores, memory MB, wall time min, idle jobs)
    assert trends.why_free("8|16000|600", [(4, 8000, 600, 5)]) == \
        "fits_idle_jobs"
    assert trends.why_free("2|16000|600", [(4, 8000, 600, 5)]) == \
        "too_few_cores"
    assert trends.why_free("8|4000|600", [(4, 8000, 600, 5)]) == \
        "too_little_memory"
    assert trends.why_free("8|16000|300", [(4, 8000, 600, 5)]) == \
        "pilot_ends_too_soon"


def test_free_cores_and_stuck():
    snap = _snap(idle_cfg=(4, 8000, 600, 10, "T2_A"))
    out = trends.free_cores({"T2_A": {"slots": 2, "cores": 10, "io_slots": 3,
                                      "shapes": {"8|16000|600": 1, "2|4000|600": 1}}},
                            snap["prodview"]["workflows"], 0)
    a = out["sites"]["T2_A"]
    assert a["free_cores_by_reason"] == {"fits_idle_jobs": 8,
                                         "too_few_cores": 2}
    # 400 free cores of a fitting shape, 1 idle 4-core job: 4 fit, the
    # rest wait for work, not for matching
    one = _snap(idle_cfg=(4, 8000, 600, 1, "T2_A"))
    out1 = trends.free_cores({"T2_A": {"slots": 50, "cores": 400,
                                       "io_slots": 0,
                                       "shapes": {"8|16000|600": 50}}},
                             one["prodview"]["workflows"], 0)
    assert out1["sites"]["T2_A"]["free_cores_by_reason"] == {
        "not_enough_idle_work": 396, "fits_idle_jobs": 4}
    # memory exact in MB: 7999 MB free does not fit an 8000 MB job
    assert trends.why_free("8|7999|600", [(4, 8000, 600, 5)]) == \
        "too_little_memory"
    assert a["idle_production_jobs_may_run"] == 10
    assert out["totals"]["io_slots"] == 3
    # T2_DOWN runs nothing: the work that may run only there is stuck
    snap = _snap(idle_cfg=(4, 8000, 600, 10, "T2_DOWN"))
    st = trends.stuck(snap["prodview"]["workflows"],
                      snap["_site_cpus_cat"], 0)
    assert st["groups"][0]["sites"] == ["T2_DOWN"]
    assert st["groups"][0]["requests"]["IdleReq"]["idle_jobs"] == 10
    snap = _snap(idle_cfg=(4, 8000, 600, 10, "T2_A,T2_DOWN"), run_a=100)
    assert trends.stuck(snap["prodview"]["workflows"],
                        snap["_site_cpus_cat"], 0)["groups"] == []


def test_history_normals_drops_and_lives(tmp_path):
    tr = trends.Trends(str(tmp_path))
    t0 = 1_800_000_000 // H * H
    # 24 hours at 5000 cores at T2_A, request R running 2000 cores
    for i in range(0, 24 * 12):
        tr.update(_snap(5000, requests={"R": 2000}), {}, t0 + i * 300)
    rows = (tmp_path / "history" / "5min" / "site_T2_A.tsv").read_text()
    assert rows.splitlines()[0].startswith("t\tProdCpus")
    assert len(rows.splitlines()) == 1 + 24 * 12
    hourly = trends.read_tsv(str(tmp_path / "history" / "hourly"
                                 / "site_T2_A.tsv"))
    assert hourly["ProdCpus"][:2] == [5000.0, 5000.0]
    assert any(tr.normals["site:T2_A"].values())
    # the site drops to 1000 and the request leaves the pool
    t1 = t0 + 24 * H
    drops = tr.update(_snap(1000), {}, t1)[0]
    d = {x["entity"]: x for x in drops["drops"]}
    assert d["site:T2_A"]["normal"] == 5000
    assert d["site:T2_A"]["basis"] == "last 24 hours"
    # a request with no idle main jobs is not held back: no drop
    assert "request:R" not in d
    # not left yet: tail requests have gaps between batches
    assert json.loads((tmp_path / "left_pool.json").read_text())[
        "requests"] == []
    # left after 6 hours with no job in the pool, recorded once
    tr.update(_snap(1000), {}, t1 + 6 * H)
    tr.update(_snap(1000), {}, t1 + 6 * H + 300)
    left = json.loads((tmp_path / "left_pool.json").read_text())["requests"]
    assert left[0]["request"] == "R" and left[0]["campaign"] == "Camp1"
    assert left[0]["left"] == t0 + 287 * 300
    assert left[0]["core_hours"] > 40000
    fin = (tmp_path / "history" / "finished_requests.jsonl").read_text()
    assert len(fin.splitlines()) == 1
    rec = json.loads(fin)
    assert rec["hours_in_pool"] == 23.9
    # first seen when tracking began: its time in the pool is not known
    assert rec["first_seen_at_tracking_start"] is True
    # back within the day: no longer listed
    tr.update(_snap(5000, requests={"R": 10}), {}, t1 + 7 * H)
    left = json.loads((tmp_path / "left_pool.json").read_text())["requests"]
    assert left == []
    # the state survives a restart: the drop's normal is not reset
    tr2 = trends.Trends(str(tmp_path))
    assert tr2.recent["site:T2_A"] == tr.recent["site:T2_A"]
    assert tr2.tracking_start == t0


def test_mcp_tools_over_trends(tmp_path):
    now = int(time.time())
    pv, pool = tmp_path / "prodview", tmp_path / "poolview"
    pv.mkdir()
    pool.mkdir()
    snap = _snap(idle_cfg=(4, 8000, 600, 10, "T2_DOWN"))
    trends.write_snapshot_files(str(pv), snap, {"T2_A": {
        "slots": 1, "cores": 8, "io_slots": 0, "shapes": {"8|16000|600": 1}}},
        now)
    tr = trends.Trends(str(pv))
    for i in range(3):
        tr.update(_snap(4000, requests={"R": 100}), {}, now - 9 * H + i * H)
    # R has had no job in the pool for 7 hours: it left
    tr.update(_snap(4000), {}, now)
    files = Files(str(pv), {"poolview": str(pool)})

    out = free_cores(files, "")
    assert out["sites"][0]["site"] == "T2_A"
    assert out["sites"][0]["free_cores_by_reason"] == {"no_idle_job": 8}
    assert isinstance(out["weekly_pressure"], list)
    assert free_cores(files, "", site="T2_A")["site"]["free_cores"] == 8

    out = signals(files, "")
    assert out["stuck_at_sites_running_nothing"][0]["sites"] == ["T2_DOWN"]
    assert out["left_pool"][0]["request"] == "R"

    out = trend(files, "", "site:T2_A", days=2, step="hour")
    assert out["ProdCpus"][0] == 4000 and len(out["t"]) >= 3
    # the current hour is there, from the 5-minute rows, and the data's
    # age is the last 5-minute row's, not an hour
    assert out["t"][-1] == time.strftime("%Y-%m-%dT%H:00:00Z",
                                         time.gmtime(now))
    assert out["data_age_seconds"] < 600
    assert not any("may have stopped" in n for n in out["notes"])
    assert finished_requests(files, "")["requests"][0]["request"] == "R"

    log = load.QueryLog()
    log.add("jobs", "s1", 1.5, 10, 100)
    load.write(str(pool), log, now, 100.0,
               {"c1": {"RecentDroppedQueries": 2}}, {"s1": 0.99})
    out = gwmsmon_load(files, "")
    assert out["last_cycle"]["by_kind"]["jobs"]["queries"] == 1
    assert out["collectors_dropping_queries"] == ["c1"]
    assert out["busy_schedds"] == {"s1": 0.99}
    assert out["last_day"]["cycles"] == 1


def test_campaign_is_the_first_steps():
    assert trends.campaign_of({"CMS_CampaignName": "A,B,C"}) == "A"
    assert trends.campaign_of({"CMS_CampaignName": "A"}) == "A"
    assert trends.campaign_of({}) is None
    snap = _snap(requests={"R": 10})
    snap["prodview"]["workflows"]["R"]["_metadata"]["CMS_CampaignName"] = \
        "Camp1,Camp2"
    assert "campaign:Camp1" in trends.Trends.rows(snap, {})
