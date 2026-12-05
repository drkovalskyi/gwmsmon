"""The MCP's answers on the pages (2026-12-05): the overview's
high-priority idle tab, the request page's main jobs and why idle, the
site page's running cores by priority, and special jobs apart in the
site's priority chart."""

import json

import pytest

from gwmsmon import config as gw_config
from gwmsmon.state import State
from gwmsmon.web import create_app


def _job(request, subtask, prio, status, cpus, sites, site=None):
    j = {"JobStatus": status, "JobUniverse": 5, "RequestCpus": cpus,
         "Owner": "cmst1", "AcctGroup": "production", "DESIRED_Sites": sites,
         "JobPrio": prio, "WMAgent_RequestName": request,
         "WMAgent_SubTaskName": f"/{request}/{subtask}",
         "OriginalMemory": 2000, "OriginalMaxWallTimeMins": 600,
         "_schedd": "vocms0100.cern.ch", "_schedd_type": "prodschedd"}
    if site:
        j["MATCH_GLIDEIN_CMSSite"] = site
    return j


@pytest.fixture
def client(tmp_path):
    lines = ["[htcondor]", "pool = test-collector.local:9618"]
    for view in ("prodview", "analysisview", "globalview",
                 "poolview", "factoryview"):
        (tmp_path / view).mkdir()
        lines += [f"[{view}]", f"basedir = {tmp_path / view}"]
    path = tmp_path / "gwmsmon.conf"
    path.write_text("\n".join(lines))
    cfg = gw_config.load(str(path))
    s = State()
    s.update([_job("HighReq", "Proc", 110000, 1, 8, "T2_A,T2_B")] * 10
             + [_job("HighReq", "Proc/Merge", 40_110_000, 2, 1, "T2_A",
                     "T2_A")] * 2
             + [_job("LowReq", "Proc", 85000, 2, 8, "T2_A", "T2_A")] * 5
             + [_job("LowReq", "Proc", 85000, 1, 8, "T2_A")],
             summary_ads={}, factory_data={})
    s._append_timeseries()
    s.flush_snapshot(cfg)
    s.flush_timeseries(cfg)
    now = int(s.updated)
    for req, cores in (("HighReq", 80), ("LowReq", 8)):   # idle for 5 h
        (tmp_path / "prodview" / "timeseries" / f"request_{req}.json") \
            .write_text(json.dumps({"updated": now, "series": {
                "CpusPending": {"t": [now - 5 * 3600, now],
                                "v": [cores, cores]}}}))
    (tmp_path / "prodview" / "why_idle.json").write_text(json.dumps({
        "updated": int(s.updated), "min_priority": 110000, "requests": {
            "HighReq": {"priority": 110000, "configurations": [{
                "subtask": "Proc", "cores": 8, "memory_mb": 2000,
                "disk_kb": 1000, "walltime_min": 600,
                "sites": ["T2_A", "T2_B"], "schedds": ["vocms0100.cern.ch"],
                "idle_jobs": 10, "running_jobs": 0,
                "job": "vocms0100.cern.ch 1.0", "slots_at_sites": 500,
                "ruled_out_at_sites": dict.fromkeys(
                    ("cores", "memory", "disk", "walltime", "retiring",
                     "draining"), 0),
                "pilots_at_sites": 200, "pilots_could_fit": 150,
                "pilots_ruled_out": {"cores": 0, "memory": 50, "disk": 0,
                                     "walltime": 0, "retiring": 0,
                                     "draining": 0},
                "rejected_by_matching": 3, "slots_fit": 60,
                "slots_fit_free": 0, "fit_by_site": {"T2_A": [60, 0]},
                "sites_without_slots": ["T2_B"],
                "sites_not_visible": []}]}}}))
    app = create_app(str(path))
    app.config["TESTING"] = True
    return app.test_client()


def test_overview_high_priority_idle(client):
    html = client.get("/prodview/").get_data(as_text=True)
    assert 'data-tab="tab-hpidle"' in html
    tab = html.split('id="tab-hpidle"')[1].split("end tab-hpidle")[0]
    assert "/prodview/request/HighReq#why-idle" in tab
    assert "Bottleneck Summary" in tab
    assert "<b>Fitting slots full</b>" in tab
    assert "<li>0 of 60 fitting slots free</li>" in tab   # one point a line
    assert 'id="hpidle-details-toggle" checked' in tab
    assert "prototype" not in html.lower()
    assert "LowReq" in tab                           # 85000: the default
    assert "LowReq" not in client.get("/prodview/?wprio=110000") \
        .get_data(as_text=True).split('id="tab-hpidle"')[1] \
        .split("end tab-hpidle")[0]


def test_request_page_why_idle(client):
    html = client.get("/prodview/request/HighReq").get_data(as_text=True)
    assert "Reason: Fitting slots full" in html
    assert 'data-section="prodview_req_whyidle_details"' in html
    assert "Rules out most pilots (50)" in html
    assert "T2_B" in html.split("No slots in the pool")[1][:80]
    # requests the job did not cover still get main and special jobs
    html = client.get("/prodview/request/LowReq").get_data(as_text=True)
    assert "Special (Merge, Cleanup, LogCollect)" in html
    assert "Configuration 1" not in html


def test_site_page_priorities(client):
    html = client.get("/prodview/site/T2_A").get_data(as_text=True)
    assert "Running by Priority, Now" in html
    now = html.split("Running by Priority, Now")[1]
    assert "Special jobs" in now and "85,000" in now
    assert "tsdata/site_priorities/T2_A?special=1" in html


def test_site_priorities_special_apart(client):
    data = client.get("/prodview/tsdata/site_priorities/T2_A?special=1") \
        .get_json()
    assert data["Special"]["CpusInUse"]["v"] == [2]
    assert data["B0"]["CpusInUse"]["v"] == [0]       # merges were all of B0
    plain = client.get("/prodview/tsdata/site_priorities/T2_A").get_json()
    assert "Special" not in plain and plain["B0"]["CpusInUse"]["v"] == [2]


def test_overview_details_toggle_remembered(client):
    client.set_cookie("hpidle_details", "0")
    tab = client.get("/prodview/").get_data(as_text=True) \
        .split('id="tab-hpidle"')[1].split("end tab-hpidle")[0]
    assert 'id="hpidle-details-toggle" >' in tab        # unchecked
    assert "hide-details" in tab.split('id="hpidle-table"')[0][-200:]
