"""The MCP's tools by gwmsmon's own entities, over all five views.

The owner (2026-12-05): "gwmsmon is not made for the console. it's just
the first agentic user"; the tools are overview, request, site, schedd,
user, list, history and gwmsmon, and the analyses written for the Ops
Console are their sections.
"""

import json
import time

import pytest

from gwmsmon import config as gw_config
from gwmsmon.mcp import NOTES_LEFT_OUT, create_app
from gwmsmon.state import State
from tests.test_mcp import _call, _job, _ok

SCHEDD = "vocms0100.cern.ch"
CRAB = "vocms0155.cern.ch"


def _crab(user, task, status, site=None):
    j = {"JobStatus": status, "JobUniverse": 5, "RequestCpus": 1,
         "Owner": "cms" + user, "AcctGroup": "analysis",
         "AccountingGroup": "analysis." + user, "DESIRED_Sites": "T2_A",
         "CRAB_UserHN": user, "CRAB_ReqName": task,
         "_schedd": CRAB, "_schedd_type": "crabschedd"}
    if site:
        j["MATCH_GLIDEIN_CMSSite"] = site
    return j


def _finished(request, code, site="T2_A", proc=0):
    return {"JobUniverse": 5, "ExitCode": 0 if code == "0" else 1,
            "Chirp_WMCore_cmsRun_ExitCode": int(code),
            "CompletionDate": int(time.time()) - 600,
            "MATCH_GLIDEIN_CMSSite": site, "WMAgent_RequestName": request,
            "WMAgent_SubTaskName": f"/{request}/Proc",
            "WMAgent_JobID": 100 + proc, "ClusterId": 7, "ProcId": proc,
            "RemoteWallClockTime": 3600, "RemoteUserCpu": 3000,
            "RequestCpus": 1, "_schedd": SCHEDD,
            "_schedd_type": "prodschedd"}


@pytest.fixture
def env(tmp_path):
    lines = ["[htcondor]", "pool = test-collector.local:9618"]
    for view in ("prodview", "analysisview", "globalview",
                 "poolview", "factoryview"):
        (tmp_path / view).mkdir()
        lines += [f"[{view}]", f"basedir = {tmp_path / view}"]
    path = tmp_path / "gwmsmon.conf"
    path.write_text("\n".join(lines))
    cfg = gw_config.load(str(path))
    jobs = ([_job("Req", "Proc", 110000, 2, 4, "T2_A,T2_B", "T2_A")] * 3
            + [_job("Req", "Proc", 110000, 1, 4, "T2_A,T2_B")] * 2
            + [_crab("alice", "261205_1:alice_crab_x", 2, "T2_A")] * 4
            + [_crab("alice", "261205_1:alice_crab_x", 1)])
    health = {"TotalRunningJobs": 7, "TotalIdleJobs": 3, "TotalHeldJobs": 0,
              "MaxJobsRunning": 10, "RecentDaemonCoreDutyCycle": 0.97,
              "CMSGWMS_Type": "prodschedd"}
    factory = {"sites": {"T2_A": {"CE_A": {"CERN": {
        "running": 5, "idle": 2, "held": 0, "maxIdle": 10, "maxHeld": 10,
        "maxMem": 16000, "maxWalltime": 172800, "maxCpus": 8}}}},
        "errors": []}
    s = State()
    s.update(jobs, summary_ads={"schedd_health": {SCHEDD: health}},
             factory_data=factory)
    s.update_exit_codes([_finished("Req", "0", proc=i) for i in range(8)]
                        + [_finished("Req", "8021", proc=9)])
    s._append_timeseries()
    s.flush_snapshot(cfg)
    s.flush_exit_codes(cfg)
    s.flush_timeseries(cfg)
    app = create_app(str(path))
    app.config["TESTING"] = True
    return app.test_client(), tmp_path


def test_overview_of_each_view(env):
    client, _ = env
    out = _ok(client, "overview")
    assert out["view"] == "production" and out["now"]["running_cores"] == 12
    assert out["completions"]["3h"]["failed"] == 1
    assert out["completions"]["3h"]["top_failures"][0]["code"] == "8021"
    assert out["completions"]["3h"]["top_failures"][0]["meaning"]
    out = _ok(client, "overview", view="analysis")
    assert out["largest_running"][0]["user"] == "alice"
    assert _ok(client, "overview", view="global")["now"]["running_jobs"] == 7
    out = _ok(client, "overview", view="pool")
    assert out["schedds_busy"][0]["schedd"] == SCHEDD    # duty cycle 0.97
    out = _ok(client, "overview", view="factory")
    assert out["sites_most_pilots"][0]["site"] == "T2_A"


def test_request_summary_and_sections(env):
    client, _ = env
    out = _ok(client, "request", name="Req")
    assert out["main_jobs"]["running_cores"] == 12
    assert out["completions"]["3h"]["jobs"] == 9
    assert "history" not in out and "failed_jobs" not in out
    assert list(out)[:4] == ["data_as_of", "data_age_seconds", "request",
                             "url"]
    out = _ok(client, "request", name="Req", include="sites,failures,history")
    assert list(out)[-1] == "history"
    assert out["failed_jobs"]["jobs"][0]["code"] == "8021"
    a = {r["site"]: r for r in out["sites"]}["T2_A"]
    assert a["completions"]["3h"]["failures"] == 1
    task = "alice/261205_1:alice_crab_x"
    out = _ok(client, "request", name=task, view="analysis")
    assert out["now"]["running_jobs"] == 4 and out["now"]["idle_jobs"] == 1


def test_site_in_each_view(env):
    client, _ = env
    out = _ok(client, "site", name="T2_A", include="all")
    assert out["view"] == "production"
    assert out["completions"]["3h"]["total"] == 9
    assert out["pilots"]["Running"] == 5
    assert {r["request"] for r in out["requests"]} == {"Req"}
    assert out["failed_jobs"]["jobs"][0]["request"] == "Req"
    assert out["pilot_entries"]["CE_A"]["CERN"]["maxCpus"] == 8
    out = _ok(client, "site", name="T2_A", view="analysis")
    assert out["now"]["running_jobs"] == 4
    out = _ok(client, "site", name="T2_A", view="factory")
    assert out["pilots"]["Running"] == 5


def test_schedd_and_users(env):
    client, _ = env
    out = _ok(client, "schedd", name=SCHEDD)
    assert out["share_of_limit"] == 0.7 and out["duty_cycle"] == 0.97
    assert out["production_running_cores"] == 12
    out = _ok(client, "user", name="alice")
    assert out["now"]["running_jobs"] == 4 and out["tasks"] == 1
    out = _ok(client, "user", name="cmsalice", view="global")
    assert out["now"]["running_jobs"] == 4
    assert _ok(client, "user", name="cmsalice", view="pool")["now"][
        "Running"] == 4


def test_list_everything(env):
    client, _ = env
    out = _ok(client, "list", what="requests")
    assert out["requests"][0]["request"] == "Req"
    assert out["requests"][0]["completed_24h"] == 9
    assert _ok(client, "list", what="requests", site="T2_B")["total"] == 1
    assert _ok(client, "list", what="requests", min_priority=120000)[
        "total"] == 0
    out = _ok(client, "list", what="requests", view="analysis")
    assert out["requests"][0]["task"] == "alice/261205_1:alice_crab_x"
    out = _ok(client, "list", what="sites")
    assert out["sites"][0]["site"] == "T2_A"
    assert _ok(client, "list", what="sites", view="factory")["sites"][0][
        "Running"] == 5
    assert _ok(client, "list", what="schedds", sort="duty")["schedds"][0][
        "schedd"] == SCHEDD
    # analysis: CRAB users; global and pool: every owner (cmst1 too)
    for view, n in (("analysis", 1), ("global", 2), ("pool", 2)):
        assert _ok(client, "list", what="users", view=view)["total"] == n
    out = _ok(client, "list", what="exit_codes", hours=3)
    assert out["exit_codes"][0]["code"] == "0" and out["failed"] == 1
    out = _ok(client, "list", what="exit_codes", code="8021")
    assert out["exit_codes"][0]["request"] == "Req"
    out = _ok(client, "list", what="failed_jobs", site="T2_A")
    assert out["jobs"][0]["code"] == "8021" and out["matching"] == 1
    res = _call(client, "list", what="failed_jobs")
    assert res["isError"] and "needs a site" in res["content"][0]["text"]
    assert "groups" in _ok(client, "list", what="groups")
    assert _ok(client, "list", what="campaigns")["what"] == "campaigns"


def test_history_and_gwmsmon(env):
    client, _ = env
    out = _ok(client, "history", entity="request:Req")
    assert out["CpusInUse"][-1] == 12
    out = _ok(client, "history", entity="site:T2_A", view="analysis")
    assert out["CpusInUse"][-1] == 4
    out = _ok(client, "gwmsmon")
    assert "overview(view)" in out["guide"]
    assert set(out["data_as_of_by_part"]) >= {"production", "analysis",
                                              "global", "pool", "factory"}
    json.dumps(out)


def test_max_chars_cuts_from_the_end(env):
    client, _ = env
    out = _ok(client, "request", name="Req", include="all", max_chars=3000)
    assert len(json.dumps(out)) <= 3000
    assert "history" in out["left_out"]["sections"]
    # what matters most stays: the request, its reason, how jobs finish;
    # the notes go before the facts, leaving a pointer
    assert out["request"] == "Req" and "reason" in out
    assert "completions" in out and "main_jobs" in out
    assert out["notes"] == [NOTES_LEFT_OUT]
    assert "left_out" not in _ok(client, "request", name="Req",
                                 max_chars=1_000_000)


def test_memory_by_campaign_and_release(env):
    client, tmp = env
    pv = tmp / "prodview"
    hist = [0] * 31
    hist[5] = 9
    hist[11] = 1
    (pv / "health.json").write_text(json.dumps({"updated": time.time(),
        "requests": {"Req": {
            "campaign": "Camp1", "cmssw": "CMSSW_14_0_1,CMSSW_14_0_2",
            "memory": {"/Req/Proc": {"2000": {
                "running": 10, "measured": 10, "used_mb_sum": 11000,
                "used_mb_max": 2300, "hist": hist}},
                "/Req/Proc/Merge": {"1000": {"running": 1, "measured": 1,
                                             "used_mb_max": 2900,
                                             "hist": [0] * 31}}}}}}))
    out = _ok(client, "list", what="releases")
    r = out["releases"][0]
    assert r["release"] == "CMSSW_14_0_1"
    assert r["running_used_pct_median_at_most"] == 60
    assert r["running_used_pct_p95_at_most"] == 120
    assert r["running_used_mb_max"] == 2300      # main jobs only
    camps = _ok(client, "list", what="campaigns")["campaigns"]
    assert all("memory" in c for c in camps)


def test_site_pilot_inventory(env):
    client, tmp = env
    (tmp / "prodview" / "pilots.json").write_text(json.dumps({
        "updated": time.time(), "totals": {"pilots": 3},
        "sites": {"T2_A": {"pilots": 3, "cores": 24, "free_cores": 4}}}))
    out = _ok(client, "site", name="T2_A")
    assert out["pilot_inventory"]["cores"] == 24
    assert _ok(client, "overview")["pilots_in_pool"] == {"pilots": 3}
    rows = _ok(client, "list", what="sites", sort="pilot_cores")["sites"]
    assert rows[0]["pilot_cores"] == 24
