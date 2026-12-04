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
    assert [t["name"] for t in tools] == ["held_back", "workflow", "site",
                                          "pool"]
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
    for tool, args in (("held_back", {"min_priority": "high"}),
                       ("held_back", {"max_running_share": 2}),
                       ("held_back", {"since": 3}),
                       ("workflow", {}),
                       ("workflow", {"name": "../../etc/passwd"}),
                       ("workflow", {"name": "NoSuchRequest"}),
                       ("site", {"site": "T9_XX_Nowhere"}),
                       ("pool", {"hours": 0})):
        res = _call(client, tool, **args)
        assert res["isError"] is True, (tool, args)
        assert res["content"][0]["text"]


# --- Tools ---

def test_held_back(env):
    client, _, _ = env
    out = _ok(client, "held_back")
    assert out["data_age_seconds"] < 60 and out["data_as_of"].endswith("Z")
    assert [r["request"] for r in out["requests"]] == ["HighReq", "High2"]
    assert out["held_back_requests"] == 2
    assert out["held_back_idle_cores"] == 88
    high = out["requests"][0]
    assert high["priority"] == 110000
    assert high["idle_cores"] == 80 and high["running_cores"] == 0
    assert high["sites"] == ["T2_A", "T2_B"]
    # LowReq at T2_A runs instead; MidReq at T2_B is higher, the merges
    # at T2_A are special jobs: neither counts
    assert high["lower_priority_running_cores"] == 40
    assert high["lower_priority_running_cores_by_site"] == {"T2_A": 40}
    assert high["lower_priority_running_cores_by_priority"] == {"85000": 40}
    assert high["special_jobs"] == {"running_cores": 2, "idle_cores": 0}
    assert high["url"].endswith("/prodview/request/HighReq")
    assert out["requests"][1]["lower_priority_running_cores"] == 24

    assert [r["request"] for r in _ok(client, "held_back",
                                      min_priority=125000)["requests"]] \
        == ["High2"]
    cut = _ok(client, "held_back", limit=1)
    assert len(cut["requests"]) == 1 and "truncated" in cut
    assert cut["held_back_idle_cores"] == 88


def test_held_back_since_counts_main_jobs_only(env):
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
    out = _ok(client, "held_back", min_hours=4)
    high = [r for r in out["requests"] if r["request"] == "HighReq"][0]
    assert high["held_back_hours"] == 5.0
    assert "held_back_since_series_start" not in high
    names = [r["request"] for r in _ok(client, "held_back",
                                       min_hours=6)["requests"]]
    assert "HighReq" not in names


def test_workflow(env):
    client, _, _ = env
    out = _ok(client, "workflow", name="HighReq")
    assert out["in_queue"] is True and out["priority"] == 110000
    assert out["main_jobs"]["idle_cores"] == 80
    assert out["special_jobs"]["running_cores"] == 2
    assert [(s["subtask"], s["kind"]) for s in out["subtasks"]] == \
        [("Proc", "main"), ("Proc/Merge", "Merge")]
    sites = {s["site"]: s for s in out["sites"]}
    assert sites["T2_A"]["idle_cores_that_may_run_here"] == 80
    assert sites["T2_A"]["lower_priority_running_cores"] == 40
    assert sites["T2_A"]["special_running_cores"] == 2
    assert sites["T2_B"]["lower_priority_running_cores"] == 0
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
    out = _ok(client, "site", site="T2_A")
    assert out["running_cores_by_priority"] == {"special": 2,
                                                "main": {"85000": 40}}
    assert out["running_cores_by_block"] == {"B0": 2, "B3": 40}
    assert out["production"]["running_cores"] == 42
    assert out["production"]["idle_cores_that_may_run_here"] == 80
    assert out["all_running_cores_by_category"]["production"] == 42
    assert out["top_running"][0] == {"request": "LowReq", "priority": 85000,
                                     "running_jobs": 5, "running_cores": 40}
    assert out["top_waiting"][0]["request"] == "HighReq"


def test_pool(env):
    client, _, _ = env
    out = _ok(client, "pool")
    assert out["now"]["running_cores"] == 82
    assert out["special_jobs"]["running_cores"] == 2
    assert out["main_jobs"]["running_cores"] == 80
    assert list(out["main_jobs_by_priority"]) == ["130000", "120000",
                                                  "110000", "85000"]
    assert out["main_jobs_by_priority"]["110000"]["idle_cores"] == 80
    assert out["by_block"]["B0"]["running_cores"] == 2  # the merges
    assert out["history"]["running_cores"][-1] == 82
    assert out["history"]["by_block"]["B3"]["running_cores"][-1] == 64


def test_stale_and_missing_data(env, tmp_path):
    client, prodview, _ = env
    totals = json.load(open(prodview / "totals.json"))
    totals["updated"] = time.time() - 3 * 3600
    (prodview / "totals.json").write_text(json.dumps(totals))
    out = _ok(client, "held_back")
    assert out["data_age_seconds"] > 3600
    assert any("not as all-clear" in n for n in out["notes"])

    (prodview / "totals.json").unlink()
    res = _call(client, "held_back")
    assert res["isError"] is True
    assert "not available" in res["content"][0]["text"]
