"""Fixes from the independent review of what gwmsmon shows (2026-12-06):
each test pins a figure or a statement the review found wrong."""

import json
import time

from gwmsmon import trends
from tests.test_mcp import _ok
from tests.test_mcp_entities import env  # noqa: F401


def test_schedd_accepts_crab_names(env):   # noqa: F811
    client, tmp = env
    pool = json.load(open(tmp / "poolview" / "summary.json"))
    pool["schedds"]["crab3@vocms0121.cern.ch"] = dict(
        next(iter(pool["schedds"].values())))
    (tmp / "poolview" / "summary.json").write_text(json.dumps(pool))
    out = _ok(client, "schedd", name="crab3@vocms0121.cern.ch")
    assert out["url"].endswith("crab3%40vocms0121.cern.ch")


def test_list_answers_carry_their_data_time(env):   # noqa: F811
    client, tmp = env
    (tmp / "prodview" / "history").mkdir(exist_ok=True)
    (tmp / "prodview" / "history" / "request_life.json").write_text("{}")
    for what in ("sites", "campaigns"):
        out = _ok(client, "list", what=what)
        assert out["data_as_of"] is not None, what
        assert not any("unknown age" in n for n in out["notes"]), what


def test_stuck_work_shows_main_jobs_priority():
    wf = {"Req": {
        "/Req/Proc": {"_priority": {"_min": 999999},
                      "_debug": {"c": {"MatchingIdle": 6, "CpusPending": 6,
                                       "DesiredSites": "T2_IT_Pisa"}}},
        "/Req/LogCollect": {"_priority": {"_min": 20_070_000},
                            "_debug": {"c": {"MatchingIdle": 1,
                                             "CpusPending": 1,
                                             "DesiredSites": "T2_IT_Pisa"}}}}}
    out = trends.stuck(wf, {}, time.time())
    assert out["groups"][0]["requests"]["Req"]["priority"] == 999999


H = 3600


def test_hourly_mean_counts_every_cycle_of_the_hour(tmp_path):
    """A campaign present in 4 of 10 cycles at 10 cores: its hour's mean
    is 4, not 10."""
    from tests.test_trends import _snap
    tr = trends.Trends(str(tmp_path))
    t0 = 1_800_000_000 // H * H
    for i in range(10):
        snap = _snap(requests={"R": 10} if i < 4 else {})
        tr.update(snap, {}, t0 + i * 300)
    tr.update(_snap(), {}, t0 + H)
    rows = trends.read_tsv(str(tmp_path / "history" / "hourly"
                               / "campaign_Camp1.tsv"))
    assert rows["CpusInUse"] == [4.0]


def test_vanished_schedd_counts_zero_for_drops(tmp_path):
    from tests.test_trends import _snap
    tr = trends.Trends(str(tmp_path))
    t0 = 1_800_000_000 // H * H
    for i in range(12):
        snap = _snap()
        snap["prodview"]["schedds"] = {"vocms0823.cern.ch": {
            "CpusInUse": 3000, "CpusPending": 0}}
        tr.update(snap, {}, t0 + i * 300)
    drops = tr.update(_snap(), {}, t0 + 12 * 300)[0]["drops"]
    assert [d["entity"] for d in drops] == ["schedd:vocms0823.cern.ch"]
    assert drops[0]["running_cores"] == 0


def test_request_metadata_from_first_step_main_jobs():
    from gwmsmon.state import State
    from tests.test_mcp import _job
    later = dict(_job("R", "GEN/SIM", 90000, 1, 4, "T2_A"),
                 CMS_CampaignName="SIM", CMSSW_Versions="CMSSW_B",
                 OriginalMemory=4000)
    first = dict(_job("R", "GEN", 90000, 1, 4, "T2_A"),
                 CMS_CampaignName="GEN", CMSSW_Versions="CMSSW_A",
                 OriginalMemory=2000)
    merge = dict(_job("R", "GEN/GENMerge", 40_090_000, 1, 1, "T2_A"),
                 CMS_CampaignName="", OriginalMemory=1000)
    s = State()
    s.update([merge, later, first, later], summary_ads={}, factory_data={})
    meta = s.snapshot["prodview"]["workflows"]["R"]["_metadata"]
    assert (meta["CMS_CampaignName"], meta["CMSSW_Versions"],
            meta["OriginalMemory"]) == ("GEN", "CMSSW_A", 2000)


def test_finished_requests_one_record_each_and_not_if_back(tmp_path):
    from gwmsmon.mcp import Files, finished_requests
    hist = tmp_path / "history"
    hist.mkdir()
    now = int(time.time())
    recs = [{"request": "A", "first_seen": now - 30 * H, "left": now - 9 * H,
             "last_seen": now - 9 * H, "hours_in_pool": 1.0,
             "campaign": "C1,C2", "core_hours": 10},
            {"request": "A", "first_seen": now - 30 * H, "left": now - 7 * H,
             "last_seen": now - 7 * H, "hours_in_pool": 23.0,
             "campaign": "C1,C2", "core_hours": 30},
            {"request": "B", "first_seen": now - 20 * H, "left": now - 8 * H,
             "last_seen": now - 8 * H, "hours_in_pool": 12.0,
             "campaign": "C1", "core_hours": 20},
            {"request": "Back", "first_seen": now - 20 * H,
             "left": now - 8 * H, "last_seen": now - 8 * H,
             "hours_in_pool": 2.0, "campaign": "C1", "core_hours": 5}]
    (hist / "finished_requests.jsonl").write_text(
        "\n".join(json.dumps(r) for r in recs) + "\n")
    (hist / "request_life.json").write_text(json.dumps({
        "Back": {"first_seen": now - 20 * H, "last_seen": now}}))
    out = finished_requests(Files(str(tmp_path)), "")
    assert [r["request"] for r in out["requests"]] == ["A", "B"]
    assert out["requests"][0]["hours_in_pool"] == 23.0
    typ = out["typical_by_campaign"]["C1"]
    # A was already running when tracking began: not in the medians
    assert typ == {"requests": 2, "requests_with_known_time": 1,
                   "median_hours_in_pool": 12.0, "median_core_hours": 20}


def test_lifetime_efficiency_kept_while_completions_continue():
    from gwmsmon.state import LIFETIME_KEEP, State
    s = State()
    now = int(time.time())
    s.efficiency_lifetime = {
        "Absent": {"cpu": 1, "wall_cpus": 2, "slot_ok": 1, "slot_all": 1,
                   "last": now - 3600},
        "Old": {"cpu": 1, "wall_cpus": 2, "slot_ok": 1, "slot_all": 1,
                "last": now - LIFETIME_KEEP - 60}}
    s.snapshot = {"prodview": {"workflows": {"Other": {}}}}
    s.maintenance()
    assert set(s.efficiency_lifetime) == {"Absent"}


def test_retiring_pilot_and_unread_collector():
    now = 1000
    shape = trends.free_shape({"Cpus": 8, "Memory": 16000,
                               "GLIDEIN_ToDie": now + 10 * H,
                               "GLIDEIN_ToRetire": now - 60,
                               "MyCurrentTime": now}, now)
    assert shape[2] == 0          # retiring: no time for a new job
    out = trends.free_cores({}, {}, now, missing=[
        {"collector": "vocms0824.cern.ch", "why": "query failed"}])
    assert out["collectors_not_read"][0]["collector"] == "vocms0824.cern.ch"


def test_schedd_queue_order_for_agents(env):   # noqa: F811
    """BTV-00034 (2026-12-06): on vocms0255, BTV-00036's jobs at the same
    JobPrio and number of sites but an older agent task (PostJobPrio2)
    ranked ahead of all of its jobs. gwmsmon gives the order and the
    counts; agents draw the conclusion."""
    from gwmsmon.state import State
    from tests.test_mcp import _job
    client, tmp = env

    def job(req, p2, status, qdate):
        return dict(_job(req, "Proc", 110000, status, 4, "T2_A,T2_B"),
                    PostJobPrio1=-2, PostJobPrio2=p2, QDate=qdate,
                    RequestDisk=7_000_000, OriginalMemory=8000,
                    _schedd="vocms0255.cern.ch")
    jobs = ([job("B36", -13792, 1, 2000)] * 3 + [job("B36", -13792, 2, 0)] * 5
            + [job("B34", -13826, 1, 1000)] * 7)
    s = State()
    s.update(jobs, summary_ads={}, factory_data={})
    from tests.test_state_aggregate import _make_cfg
    (tmp / "x").mkdir()
    cfg = _make_cfg(tmp / "x")
    s.flush_snapshot(cfg)
    q = json.load(open(tmp / "x" / "prodview" / "schedd_queue.json"))
    (tmp / "prodview" / "schedd_queue.json").write_text(json.dumps(q))
    pool = json.load(open(tmp / "poolview" / "summary.json"))
    pool["schedds"]["vocms0255.cern.ch"] = dict(
        next(iter(pool["schedds"].values())))
    (tmp / "poolview" / "summary.json").write_text(json.dumps(pool))
    out = _ok(client, "schedd", name="vocms0255.cern.ch", include="queue")
    assert [(r["request"], r["idle_jobs"], r["idle_jobs_ahead"])
            for r in out["queue"]] == [("B36", 3, 0), ("B34", 7, 3)]
    assert out["queue"][0]["running_jobs"] == 5
    assert out["queue"][1]["post_job_prio2"] == -13826
    from gwmsmon.mcp import Files, _request_queue
    rq = _request_queue(Files(str(tmp / "prodview")), "B34",
                        ["vocms0255.cern.ch"])
    row = rq[0]["its_rows"][0]
    assert row["idle_jobs"] == 7
    assert row["idle_jobs_of_others_ahead"] == 3
    assert row["idle_jobs_of_others_ahead_same_shape"] == 3
    assert row["largest_ahead_same_shape"][0]["request"] == "B36"
