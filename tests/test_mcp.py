"""The MCP server (gwmsmon.mcp) and what the collector records for it.

The Ops Console asks whether high-priority production work is held
back while lower-priority work runs (spec-gwmsmon-mcp.md). Special
jobs (Merge, Cleanup, LogCollect) carry 10,000,000 times an offset
more than their request's priority, so they are all in B0: the
collector now records them apart at each site and in each request's
series, and main jobs' running cores at each site by priority.
"""

import json
import time

import pytest

from gwmsmon import config as gw_config
from gwmsmon.mcp import create_app
from gwmsmon.state import State


def _job(request, subtask, prio, status, cpus, sites, site=None):
    j = {"JobStatus": status, "JobUniverse": 5, "RequestCpus": cpus,
         "Owner": "cmst1", "AccountingGroup": "production.cmst1",
         "AcctGroup": "production", "DESIRED_Sites": sites,
         "JobPrio": prio, "WMAgent_RequestName": request,
         "WMAgent_SubTaskName": f"/{request}/{subtask}",
         "OriginalMemory": 2000, "OriginalMaxWallTimeMins": 600,
         "_schedd": "vocms0100.cern.ch", "_schedd_type": "prodschedd"}
    if site:
        j["MATCH_GLIDEIN_CMSSite"] = site
    return j


def _jobs():
    return (
        # high priority, idle at T2_A or T2_B; its merges run at T2_A
        [_job("HighReq", "Proc", 110000, 1, 8, "T2_A,T2_B")] * 10
        + [_job("HighReq", "Proc/Merge", 40_110_000, 2, 1, "T2_A",
                "T2_A")] * 2
        # lower priority, running at T2_A and T2_C
        + [_job("LowReq", "Proc", 85000, 2, 8, "T2_A,T2_C", "T2_A")] * 5
        + [_job("LowReq", "Proc", 85000, 2, 8, "T2_A,T2_C", "T2_C")] * 3
        # higher than HighReq, mostly running: not held back
        + [_job("MidReq", "Proc", 120000, 2, 8, "T2_B", "T2_B")] * 2
        + [_job("MidReq", "Proc", 120000, 1, 8, "T2_B")]
        # highest, idle at T2_C only
        + [_job("High2", "Proc", 130000, 1, 4, "T2_C")] * 2
    )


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
    s = State()
    s.update(_jobs(), summary_ads={}, factory_data={})
    s._append_timeseries()
    s.flush_snapshot(cfg)
    s.flush_timeseries(cfg)
    app = create_app(str(path))
    app.config["TESTING"] = True
    return app.test_client(), tmp_path / "prodview", s.updated


def _idle_for(prodview, request, now, hours, idle_cores):
    """A request series idle for hours: past the just-submitted rule."""
    now = int(now)
    (prodview / "timeseries" / f"request_{request}.json").write_text(
        json.dumps({"updated": now, "entity": f"request:{request}",
                    "series": {"CpusPending": {
                        "t": [now - int(hours * 3600), now],
                        "v": [idle_cores, idle_cores]}}}))


def _rpc(client, method, params=None, mid=1, headers=None):
    msg = {"jsonrpc": "2.0", "id": mid, "method": method}
    if params is not None:
        msg["params"] = params
    return client.post("/mcp", data=json.dumps(msg), headers=headers or {},
                       content_type="application/json")


def _call(client, tool, **args):
    r = _rpc(client, "tools/call", {"name": tool, "arguments": args})
    assert r.status_code == 200
    return r.get_json()["result"]


def _ok(client, tool, **args):
    res = _call(client, tool, **args)
    assert res["isError"] is False, res["content"][0]["text"]
    assert json.loads(res["content"][0]["text"]) == res["structuredContent"]
    return res["structuredContent"]


# --- What the collector records ---

def test_collector_keeps_special_jobs_apart(env):
    _, prodview, _ = env
    sp = json.load(open(prodview / "site_priorities.json"))["sites"]
    assert sp["T2_A"] == {"special": 2, "main": {"85000": 40}}
    assert sp["T2_B"] == {"special": 0, "main": {"120000": 16}}
    assert sp["T2_C"] == {"special": 0, "main": {"85000": 24}}
    ts = prodview / "timeseries"
    special = json.load(open(ts / "site_priority_T2_A_Special.json"))
    assert special["series"]["CpusInUse"]["v"] == [2]
    req = json.load(open(ts / "request_HighReq.json"))["series"]
    assert req["SpecialCpusInUse"]["v"] == [2]
    assert req["CpusInUse"]["v"] == [2]
    assert "SpecialCpusPending" not in req  # sparse: zeros not stored


# --- Protocol ---

def test_initialize_and_list(env):
    client, _, _ = env
    r = _rpc(client, "initialize", {"protocolVersion": "2025-06-18",
                                    "capabilities": {},
                                    "clientInfo": {"name": "t", "version": "1"}})
    res = r.get_json()["result"]
    assert res["protocolVersion"] == "2025-06-18"
    assert res["capabilities"] == {"tools": {"listChanged": False}}
    assert res["serverInfo"]["name"] == "gwmsmon-mcp"
    r = _rpc(client, "initialize", {"protocolVersion": "1999-01-01"})
    assert r.get_json()["result"]["protocolVersion"] == "2025-11-25"

    r = client.post("/mcp", json={"jsonrpc": "2.0",
                                  "method": "notifications/initialized"})
    assert r.status_code == 202 and r.data == b""

    tools = _rpc(client, "tools/list").get_json()["result"]["tools"]
    assert [t["name"] for t in tools] == [
        "overview", "request", "site", "schedd", "user", "list", "history",
        "gwmsmon"]
    for t in tools:
        assert t["inputSchema"]["type"] == "object"
        assert t["annotations"]["readOnlyHint"] is True
        assert "handler" not in t


def test_protocol_errors(env):
    client, _, _ = env
    assert client.get("/mcp").status_code == 405
    r = client.post("/mcp", data="{not json", content_type="application/json")
    assert r.status_code == 400
    assert r.get_json()["error"]["code"] == -32700
    r = _rpc(client, "ping", headers={"MCP-Protocol-Version": "2000-01-01"})
    assert r.status_code == 400
    assert _rpc(client, "ping").get_json()["result"] == {}
    assert _rpc(client, "resources/list").get_json()["error"]["code"] == -32601
    r = _rpc(client, "tools/call", {"name": "drop_tables", "arguments": {}})
    assert r.get_json()["error"]["code"] == -32602


def test_tool_argument_errors(env):
    client, _, _ = env
    for tool, args in (("list", {"what": "requests",
                                 "min_priority": "high"}),
                       ("list", {"what": "requests",
                                 "max_running_share": 2}),
                       ("list", {"what": "requests", "since": 3}),
                       ("list", {"what": "nothing"}),
                       ("list", {"what": "sites", "sort": "nonsense"}),
                       ("request", {}),
                       ("request", {"name": "../../etc/passwd"}),
                       ("request", {"name": "NoSuchRequest"}),
                       ("request", {"name": "HighReq", "include": "x"}),
                       ("request", {"name": "u/t", "view": "global"}),
                       ("site", {"name": "T9_XX_Nowhere"}),
                       ("overview", {"view": "nowhere"}),
                       ("history", {"entity": "pool", "hours": 0}),
                       ("history", {"entity": "../x"}),
                       ("user", {"name": "nobody"}),
                       ("schedd", {"name": "nowhere.cern.ch"})):
        res = _call(client, tool, **args)
        assert res["isError"] is True, (tool, args)
        assert res["content"][0]["text"]


# --- Tools ---

def test_waiting(env):
    client, _, _ = env
    out = _ok(client, "list", what="requests", state="waiting")
    assert out["data_age_seconds"] < 60 and out["data_as_of"].endswith("Z")
    assert [r["request"] for r in out["requests"]] == ["HighReq", "High2"]
    assert out["waiting_requests"] == 2
    assert out["waiting_idle_cores"] == 88
    high = out["requests"][0]
    assert high["priority"] == 110000
    assert high["idle_cores"] == 80 and high["running_cores"] == 0
    assert high["sites"] == ["T2_A", "T2_B"]
    assert high["special_jobs"] == {"running_cores": 2, "idle_cores": 0}
    assert high["url"].endswith("/prodview/request/HighReq")
    # facts only: no cause suggested
    assert not any("lower_priority" in k for k in high)

    assert [r["request"] for r in _ok(client, "list", what="requests", state="waiting",
                                      min_priority=125000)["requests"]] \
        == ["High2"]
    cut = _ok(client, "list", what="requests", state="waiting", limit=1)
    assert len(cut["requests"]) == 1 and "truncated" in cut
    assert cut["waiting_idle_cores"] == 88


def test_waiting_since_counts_main_jobs_only(env):
    client, prodview, now = env
    now = int(now)
    h = 3600
    # 6h ago main jobs ran; from 5h ago only its merges (10 cores, more
    # than 5% of 80+10) ran
    series = {
        "CpusPending": {"t": [now - 6 * h, now], "v": [80, 80]},
        "CpusInUse": {"t": [now - 6 * h, now - 5 * h, now],
                      "v": [50, 10, 10]},
        "SpecialCpusInUse": {"t": [now - 5 * h - 300, now - 5 * h, now],
                             "v": [0, 10, 10]},
    }
    (prodview / "timeseries" / "request_HighReq.json").write_text(
        json.dumps({"updated": now, "entity": "request:HighReq",
                    "series": series}))
    out = _ok(client, "list", what="requests", state="waiting", min_hours=4)
    high = [r for r in out["requests"] if r["request"] == "HighReq"][0]
    assert high["waiting_hours"] == 5.0
    assert "waiting_since_series_start" not in high
    names = [r["request"] for r in _ok(client, "list", what="requests", state="waiting",
                                       min_hours=6)["requests"]]
    assert "HighReq" not in names


def test_workflow(env):
    client, _, _ = env
    out = _ok(client, "request", include="all", name="HighReq")
    assert out["in_queue"] is True and out["priority"] == 110000
    assert out["main_jobs"]["idle_cores"] == 80
    assert out["special_jobs"]["running_cores"] == 2
    assert [(s["subtask"], s["kind"]) for s in out["subtasks"]] == \
        [("Proc", "main"), ("Proc/Merge", "Merge")]
    sites = {s["site"]: s for s in out["sites"]}
    # all of the request's idle main jobs may run at T2_A: not repeated
    assert "idle_cores_that_may_run_here" not in sites["T2_A"]
    assert any(n.startswith("sites: ") for n in out["notes"])
    assert sites["T2_A"]["special_running_cores"] == 2
    assert out["why_idle"] is None  # not worked out yet
    # the explanation before the long lists, the history last
    keys = list(out)
    assert keys.index("why_idle") < keys.index("job_configurations") \
        < keys.index("sites") < keys.index("history") == len(keys) - 1
    cfg = out["job_configurations"][0]
    assert cfg["kind"] == "main" and cfg["cores"] == 8
    assert cfg["memory_mb"] == 2000
    assert out["site_lists"][cfg["sites"]] == ["T2_A", "T2_B"]
    assert cfg["schedds"] == ["vocms0100.cern.ch"]
    assert cfg["idle_jobs"] == 10
    hist = out["history"]
    assert hist["step_seconds"] == 900 and len(hist["t"]) == 97
    assert hist["idle_cores"][-1] == 80 and hist["running_cores"][-1] == 0
    assert hist["special_running_cores"][-1] == 2
    assert hist["idle_cores"][0] is None  # before the request's first sample


def test_site(env):
    client, _, _ = env
    out = _ok(client, "site", name="T2_A")
    assert out["running_cores_by_priority"] == {"special": 2,
                                                "main": {"85000": 40}}
    assert out["running_cores_by_block"] == {"B0": 2, "B3": 40}
    assert out["production"]["running_cores"] == 42
    assert out["production"]["idle_cores_that_may_run_here"] == 80
    assert out["all_running_cores_by_category"]["production"] == 42
    assert out["top_running"][0] == {"request": "LowReq", "priority": 85000,
                                     "running_jobs": 5, "running_cores": 40}
    assert out["top_waiting"][0]["request"] == "HighReq"


def test_overview_and_history(env):
    client, _, _ = env
    out = _ok(client, "overview")
    assert out["now"]["running_cores"] == 82
    assert out["special_jobs"]["running_cores"] == 2
    assert out["main_jobs"]["running_cores"] == 80
    assert list(out["main_jobs_by_priority"]) == ["130000", "120000",
                                                  "110000", "85000"]
    assert out["main_jobs_by_priority"]["110000"]["idle_cores"] == 80
    assert out["by_block"]["B0"]["running_cores"] == 2  # the merges
    assert out["high_priority_waiting"]["requests"] == 2
    assert out["largest_idle"][0]["request"] == "HighReq"
    h = _ok(client, "history", entity="pool")
    assert h["CpusInUse"][-1] == 82
    h = _ok(client, "history", entity="priority:B3")
    assert h["CpusInUse"][-1] == 64


def test_stale_and_missing_data(env, tmp_path):
    client, prodview, _ = env
    totals = json.load(open(prodview / "totals.json"))
    totals["updated"] = time.time() - 3 * 3600
    (prodview / "totals.json").write_text(json.dumps(totals))
    out = _ok(client, "list", what="requests", state="waiting")
    assert out["data_age_seconds"] > 3600
    assert any("not as all-clear" in n for n in out["notes"])

    (prodview / "totals.json").unlink()
    res = _call(client, "list", what="requests", state="waiting")
    assert res["isError"] is True
    assert "not available" in res["content"][0]["text"]


def test_workflow_why_idle(env):
    client, prodview, now = env
    _idle_for(prodview, "HighReq", now, 5, 80)
    _idle_for(prodview, "High2", now, 5, 8)
    # what gwmsmon.why_idle writes, for HighReq's idle jobs
    (prodview / "why_idle.json").write_text(json.dumps({
        "updated": int(now), "min_priority": 110000, "requests": {
            "HighReq": {"priority": 110000, "configurations": [{
                "subtask": "Proc", "cores": 8, "memory_mb": 2000,
                "disk_kb": 1000, "walltime_min": 600,
                "sites": ["T2_A", "T2_B"], "schedds": ["vocms0100.cern.ch"],
                "idle_jobs": 10, "running_jobs": 0,
                "job": "vocms0100.cern.ch 1.0", "slots_at_sites": 500,
                "ruled_out_at_sites": {"cores": 300, "memory": 120,
                                       "disk": 0, "walltime": 40,
                                       "retiring": 0, "draining": 0},
                "pilots_at_sites": 200, "pilots_could_fit": 150,
                "pilots_ruled_out": {"cores": 10, "memory": 30, "disk": 0,
                                     "walltime": 20, "retiring": 0,
                                     "draining": 0},
                "rejected_by_matching": 3, "slots_fit": 60,
                "slots_fit_free": 0, "fit_by_site": {"T2_A": [50, 0],
                                                     "T2_B": [10, 0]},
                "sites_without_slots": [], "sites_not_visible": []}]}}}))
    out = _ok(client, "request", include="all", name="HighReq")
    why = out["why_idle"]
    assert why["age_seconds"] < 60
    c = why["configurations"][0]
    assert c["slots_fit"] == 60 and c["slots_fit_free"] == 0
    # from the pilots: busy slots of another size are no restriction
    assert c["rules_out_most"] == {"requirement": "memory", "pilots": 30}
    assert c["fit_by_site"] == {"T2_A": {"slots": 50, "free": 0},
                                "T2_B": {"slots": 10, "free": 0}}
    assert out["site_lists"][c["sites"]] == ["T2_A", "T2_B"]
    # at T2_A LowReq (85000) and HighReq's merges run; MidReq (120000)
    # at T2_B
    assert c["cores_running_at_fitting_sites"] == {
        "higher_priority_production": 16, "same_priority_others_production": 0,
        "this_request_production": 0, "lower_priority_production": 40,
        "special_jobs_production": 2, "analysis": 0, "tier0": 0}

    # the reason: fitting slots busy (no free capacity), and who holds them
    assert out["reason"]["code"] == "fitting_slots_busy"
    assert out["reason"]["title"] == "Fitting slots busy"
    assert out["reason"]["summary"] == "60 slots of its shape are busy, none free"
    # one point per detail, the first who holds them
    assert out["reason"]["details"] == [
        "Running at the sites with fitting slots (whole sites): lower "
        "priority 69%, higher priority 28%, special jobs 3%"]
    assert c["reason"] == out["reason"]
    # the comparison that decided it, to check
    assert out["reason"]["rule"] == "free_jobs == 0"

    # a request the job did not cover
    out = _ok(client, "request", include="all", name="High2")
    assert out["why_idle"] is None
    assert any("110000" in n for n in out["notes"])
    assert out["reason"]["code"] == "not_analysed"

    # waiting carries the same reason, and idle cores by reason
    w = _ok(client, "list", what="requests", state="waiting")
    reasons = {r["request"]: r["reason"]["code"] for r in w["requests"]}
    assert reasons == {"HighReq": "fitting_slots_busy",
                       "High2": "not_analysed"}
    assert w["by_reason"] == {
        "fitting_slots_busy": {"requests": 1, "idle_cores": 80},
        "not_analysed": {"requests": 1, "idle_cores": 8}}
    high = [r for r in w["requests"] if r["request"] == "HighReq"][0]
    assert high["why_idle"]["slots_fit_busy"] == 60
    assert high["why_idle"]["free_jobs"] == 0
    # with the facts the reason read: an agent can judge for itself
    for k in ("cores_running_at_fitting_sites", "pilots_ruled_out",
              "schedds_state", "pilots_at_its_sites", "sites_without_slots"):
        assert k in high["why_idle"], k
    assert high["why_idle"]["cores_running_at_fitting_sites"][
        "lower_priority_production"] == 40
    assert any("judge" in n or "reason is" in n for n in w["notes"])


def test_reason_rules():
    from gwmsmon.mcp import _reason
    base = {"pilots_at_sites": 200, "pilots_could_fit": 150,
            "rules_out_most": {"requirement": "memory", "pilots": 50},
            "slots_at_sites": 1000, "slots_fit": 60, "slots_fit_free": 0,
            "slots_fit_busy": 60, "free_jobs": 0, "idle_jobs": 1000,
            "cores": 4, "sites_not_visible": [], "schedds_state": {},
            "idle_by_schedd": {"s1": 900, "s2": 100},
            "pilots_at_its_sites": {"running": 1000, "queued": 0, "held": 0},
            "cores_running_at_fitting_sites": {"analysis": 30,
                                               "this_request_production": 70}}

    def code(idle_hours=5, **kw):
        r = _reason(dict(base, **kw), idle_hours)
        return r["code"], r["details"]

    assert code(idle_hours=0.5)[0] == "just_submitted"
    assert code(starting={"cores_then": 100, "cores_now": 900,
                          "minutes": 45})[0] == "starting"
    assert code(pilots_at_sites=0)[0] == "no_slots_at_sites"
    assert code(pilots_at_sites=0, sites_not_visible=["T3_CH_Volunteer"])[
        0] == "sites_not_visible"
    assert code(pilots_could_fit=0)[0] == "no_pilot_fits"
    assert code() == ("fitting_slots_busy",
                      ["Running at the sites with fitting slots (whole "
                       "sites): this request 70%, analysis 30%"])
    # a schedd at its running-job limit holding most of its idle jobs:
    # checked before free capacity, weighted by where the jobs are
    st = {"s1": {"running_jobs": 99, "max_jobs_running": 100,
                 "duty_cycle": 0.2, "waiting_to_send_input": 0}}
    assert code(schedds_state=st)[0] == "schedd_holds_jobs"
    st2 = {"s2": dict(st["s1"])}
    assert code(schedds_state=st2, free_jobs=500)[0] != "schedd_holds_jobs"
    # free capacity: others at the same or higher priority compete
    assert code(free_jobs=500, competing_idle_jobs=600)[0] == \
        "competing_for_free_capacity"
    # few compete, and it was free in the previous run too: not matched
    assert code(free_jobs=500, competing_idle_jobs=10,
                free_jobs_previous_run=400)[0] == "free_capacity_not_used"
    # freed since the previous run: turnover, not "not matched"
    c, q = code(free_jobs=500, competing_idle_jobs=10)
    assert c == "fitting_slots_busy" and q[1].startswith(
        "Free capacity for 500 of its jobs now")
    # the negotiators stopped its group at the tiers of the free capacity
    fs = {"group": "production.cmsdataops", "stopped_at": ["T1"],
          "share_of_free": 0.8}
    assert code(free_jobs=500, fair_share=fs)[0] == "fair_share_limited"
    # details: restricted, pilots queued at its sites
    _, q = code(pilots_could_fit=90, pilots_at_sites=200,
                pilots_refused_by_matching=20,
                pilots_at_its_sites={"running": 1000, "queued": 300,
                                     "held": 0})
    assert q[1] == ("Restricted: 45% of the pilots at its sites could take "
                    "it (memory rules out 50; HTCondor's matching refuses "
                    "20)")
    assert q[2] == ("Pilots queued at its sites by the factories gwmsmon "
                    "reads: 300 waiting, 1,000 running")
    # holes of its size rare: pilots fit, slots of its size do not
    _, q = code(pilots_ruled_out={"cores": 2}, ruled_out_at_sites={
        "cores": 950})
    assert q[0].startswith("Holes of 4 cores are rare")


def test_reason_free_slots_schedd(env):
    client, prodview, now = env
    _idle_for(prodview, "HighReq", now, 5, 80)
    poolview = prodview.parent / "poolview"
    (poolview / "summary.json").write_text(json.dumps({"schedds": {
        "vocms0100.cern.ch": {"TotalRunningJobs": 49_900,
                              "MaxJobsRunning": 50_000,
                              "RecentDaemonCoreDutyCycle": 0.3,
                              "TransferQueueNumWaitingToUpload": 0}}}))
    (prodview / "why_idle.json").write_text(json.dumps({
        "updated": int(now), "min_priority": 110000, "requests": {
            "HighReq": {"priority": 110000, "configurations": [{
                "subtask": "Proc", "cores": 8, "memory_mb": 2000,
                "disk_kb": 1000, "walltime_min": 600, "sites": ["T2_A"],
                "schedds": ["vocms0100.cern.ch"], "idle_jobs": 10,
                "running_jobs": 0, "job": "vocms0100.cern.ch 1.0",
                "slots_at_sites": 500, "ruled_out_at_sites": {},
                "pilots_at_sites": 200, "pilots_could_fit": 150,
                "pilots_ruled_out": {}, "rejected_by_matching": 0,
                "slots_fit": 60, "slots_fit_free": 40,
                "fit_by_site": {"T2_A": [60, 40]},  # for 40 of 10 idle jobs
                "sites_without_slots": [], "sites_not_visible": []}]}}}))
    out = _ok(client, "request", include="all", name="HighReq")
    assert out["reason"]["code"] == "schedd_holds_jobs"
    assert out["reason"]["details"][0] == \
        "vocms0100.cern.ch: at its running-job limit (49,900 of 50,000)"


# --- Audit fixes (2026-12-05) ---

def _why(prodview, now, requests):
    (prodview / "why_idle.json").write_text(json.dumps({
        "updated": int(now), "min_priority": 110000, "requests": requests}))


def _config(**kw):
    c = {"subtask": "Proc", "cores": 8, "memory_mb": 2000, "disk_kb": 1000,
         "walltime_min": 600, "sites": ["T2_A"],
         "schedds": ["vocms0100.cern.ch"], "idle_jobs": 10, "running_jobs": 0,
         "job": "vocms0100.cern.ch 1.0", "slots_at_sites": 500,
         "ruled_out_at_sites": {}, "pilots_at_sites": 200,
         "pilots_could_fit": 150, "pilots_ruled_out": {},
         "rejected_by_matching": 0, "slots_fit": 60, "slots_fit_free": 0,
         "fit_by_site": {"T2_A": [60, 0]}, "sites_without_slots": [],
         "sites_not_visible": []}
    c.update(kw)
    return c


def test_no_reason_without_idle_main_jobs(env):
    client, prodview, now = env
    # LowReq only runs; why_idle still lists it from an older snapshot
    _why(prodview, now, {"LowReq": {"priority": 85000,
                                    "configurations": [_config()]}})
    out = _ok(client, "request", include="all", name="LowReq")
    assert out["why_idle"] is None and "reason" not in out
    assert any("No idle main jobs" in n for n in out["notes"])


def test_idle_since_unknown_is_not_just_submitted(env):
    client, prodview, now = env
    _why(prodview, now, {"HighReq": {"priority": 110000,
                                     "configurations": [_config()]}})
    (prodview / "timeseries" / "request_HighReq.json").unlink()   # no series
    out = _ok(client, "request", include="all", name="HighReq")
    assert out["idle_since"] is None
    assert out["reason"]["code"] == "fitting_slots_busy"


def test_waiting_warns_of_stale_why_idle(env):
    client, prodview, now = env
    _idle_for(prodview, "HighReq", now, 5, 80)
    _why(prodview, now - 3 * 3600, {"HighReq": {
        "priority": 110000, "configurations": [_config()]}})
    out = _ok(client, "list", what="requests", state="waiting")
    assert out["why_idle_age_seconds"] > 5400
    assert sum("hours old" in n for n in out["notes"]) == 1   # once
    high = [r for r in out["requests"] if r["request"] == "HighReq"][0]
    assert high["why_idle"]["age_seconds"] > 5400


def test_site_ignores_a_stale_site_file(env):
    client, prodview, now = env
    (prodview / "_sites" / "T2_C.json").write_text(json.dumps({
        "updated": int(now) - 200 * 86400,
        "requests": {"OldReq": {"Running": 0, "MatchingIdle": 9,
                                "CpusInUse": 0, "CpusPending": 999}}}))
    out = _ok(client, "site", name="T2_C")
    assert out["production"]["requests"] == 0
    assert out["top_waiting"] == []


def test_reason_when_no_slot_fits_now():
    from gwmsmon.mcp import _reason
    c = _config(slots_fit=0, rejected_by_matching=5)
    assert _reason(c, 5)["code"] == "refused_by_matching"
    assert _reason(_config(slots_fit=0), 5)["code"] == "no_slot_fits_now"


def test_reason_names_schedds_of_unknown_state():
    from gwmsmon.mcp import _reason
    c = _config(slots_fit_free=50, free_jobs=50, free_jobs_previous_run=40,
                schedds=["s1", "s2"], schedds_state={
                    "s1": {"running_jobs": 1, "max_jobs_running": 100,
                           "duty_cycle": 0.1, "waiting_to_send_input": 0}})
    r = _reason(c, 5)
    assert r["code"] == "free_capacity_not_used"
    assert "State unknown for schedds s2" in r["details"]


def test_missing_fields_do_not_fail_the_call(env):
    client, prodview, now = env
    _idle_for(prodview, "HighReq", now, 5, 80)
    _why(prodview, now, {"HighReq": {"priority": 110000, "configurations": [
        _config(idle_jobs=None, slots_fit=None, slots_fit_free=None,
                ruled_out_at_sites=None, pilots_ruled_out=None,
                sites=None)]}})
    out = _ok(client, "request", include="all", name="HighReq")
    assert out["reason"]["code"] in ("no_slot_fits_now", "fitting_slots_busy")
    assert _ok(client, "list", what="requests", state="waiting")["requests"]


def test_own_jobs_at_each_priority():
    from gwmsmon.mcp import _own_main_cores
    detail = {"subtasks": {
        "/R/A": {"_priority": {"_min": 70000}, "Summary": {},
                 "T2_A": {"CpusInUse": 8}},
        "/R/B": {"_priority": {"_min": 999999}, "Summary": {},
                 "T2_A": {"CpusInUse": 4}},
        "/R/M": {"_priority": {"_min": 40_070_000}, "Summary": {},
                 "T2_A": {"CpusInUse": 1}}}}   # special: not counted
    assert _own_main_cores(detail) == {"T2_A": {70000: 8, 999999: 4}}


def test_protocol_hardening(env):
    client, _, _ = env
    ping = {"jsonrpc": "2.0", "id": 1, "method": "ping"}
    r = client.post("/mcp", data=json.dumps([ping] * 11),
                    content_type="application/json")
    assert r.status_code == 400                         # batch too large
    r = client.post("/mcp", data="[]", content_type="application/json")
    assert r.status_code == 400
    r = client.post("/mcp", data=json.dumps(ping), content_type="text/plain")
    assert r.status_code == 415                         # a browser's simple POST
    r = client.post("/mcp", data=json.dumps(ping), headers={
        "Origin": "https://evil.example"}, content_type="application/json")
    assert r.status_code == 403
    r = client.post("/mcp", data=json.dumps(ping), headers={
        "Origin": "http://localhost:6274"}, content_type="application/json")
    assert r.status_code == 200
    r = client.post("/mcp", data='{"jsonrpc": "2.0", "id": 1, "method": '
                    '"tools/call", "params": {"name": "waiting", "arguments":'
                    ' {"max_running_share": NaN}}}',
                    content_type="application/json")
    assert r.status_code == 400                         # NaN is not JSON
    r = _rpc(client, "tools/call", {"name": ["waiting"], "arguments": {}})
    assert r.get_json()["error"]["code"] == -32602
    r = client.post("/mcp", json={"jsonrpc": "2.0", "id": 5})
    assert r.get_json()["error"]["code"] == -32600


def test_competing_for_free_capacity(env):
    """TOP-RunIISummer20UL17wmLHEGEN-00841 at 85000 (2026-12-06) was told
    806 free slots go to 36,000 BTV jobs first, though BTV left them free
    too and HTCondor orders by priority only within one submitter on one
    schedd. Now: idle jobs of others at the same or a higher priority
    whose own matching finds free slots at the same sites compete."""
    from gwmsmon.mcp import _competing
    client, prodview, now = env
    _idle_for(prodview, "HighReq", now, 5, 80)
    mine = _config(slots_fit=100, slots_fit_free=40, slots_fit_busy=60,
                   free_jobs=40, idle_jobs=100,
                   fit_by_site={"T2_A": [100, 40, 40]})
    same = _config(cores=4, idle_jobs=50,
                   fit_by_site={"T2_A": [80, 30, 60]})     # free at T2_A
    full = _config(cores=16, idle_jobs=900,
                   fit_by_site={"T2_A": [5, 0, 0]})        # none free
    elsewhere = _config(idle_jobs=700, fit_by_site={"T2_Z": [9, 9, 9]})
    lower = _config(idle_jobs=300, fit_by_site={"T2_A": [9, 9, 9]})
    _why(prodview, now, {"HighReq": {"priority": 110000,
                                     "configurations": [mine]},
                         "High2": {"priority": 130000,
                                   "configurations": [same, full,
                                                      elsewhere]},
                         "Equal": {"priority": 110000,
                                   "configurations": [_config(
                                       idle_jobs=5,
                                       fit_by_site={"T2_A": [1, 1, 1]})]},
                         "Low": {"priority": 90000,
                                 "configurations": [lower]}})
    data = json.load(open(prodview / "why_idle.json"))
    assert _competing(data, "HighReq", 110000, {"T2_A"}) == (
        55, [{"request": "High2", "priority": 130000, "idle_jobs": 50},
             {"request": "Equal", "priority": 110000, "idle_jobs": 5}])
    out = _ok(client, "request", include="all", name="HighReq")
    r = out["reason"]
    assert r["code"] == "competing_for_free_capacity"
    assert r["rule"] == "competing_idle_jobs 55 >= free_jobs 40"
    assert r["details"][0].startswith("Competing: High2 (130,000")
    c = out["why_idle"]["configurations"][0]
    assert c["competing_idle_jobs"] == 55
    # fewer compete than the free capacity, free in the previous run too
    same["idle_jobs"] = 10
    _why(prodview, now, {"HighReq": {"priority": 110000,
                                     "configurations": [mine]},
                         "High2": {"priority": 130000,
                                   "configurations": [same]}})
    hist = prodview / "why_idle_history" / "HighReq.jsonl"
    hist.parent.mkdir(exist_ok=True)
    hist.write_text("\n".join(json.dumps({"t": now - 1800 * k,
                                          "configurations": [mine]})
                              for k in (1, 0)) + "\n")
    r = _ok(client, "request", include="all", name="HighReq")["reason"]
    assert r["code"] == "free_capacity_not_used"
    assert "free_jobs_previous_run 40 > 0" in r["rule"]


def test_bottleneck_summary_counts_each_configuration(env):
    """A request's idle cores under each configuration's own reason, not
    all under its largest's (review 2026-12-06)."""
    client, prodview, now = env
    _idle_for(prodview, "HighReq", now, 5, 80)
    hidden = _config(idle_jobs=6, pilots_at_sites=0, slots_fit=0,
                     sites=["T3_US_NERSC"], sites_not_visible=["T3_US_NERSC"],
                     fit_by_site={})
    busy = _config(idle_jobs=4)
    _why(prodview, now, {"HighReq": {"priority": 110000,
                                     "configurations": [hidden, busy]}})
    w = _ok(client, "list", what="requests", state="waiting")
    assert w["by_reason"]["sites_not_visible"] == {"requests": 1,
                                                   "idle_cores": 48}
    assert w["by_reason"]["fitting_slots_busy"] == {"requests": 1,
                                                    "idle_cores": 32}
    high = [r for r in w["requests"] if r["request"] == "HighReq"][0]
    assert high["reason"]["code"] == "sites_not_visible"     # the largest
