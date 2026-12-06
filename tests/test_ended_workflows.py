"""A workflow that left the queue must not keep showing running jobs.

detail.json is written only while a workflow (globalview: owner) has
jobs in the queue, so it kept the counts of its last active cycle: a
request finished on Sep 29 still showed 1 running job at T2_CH_CERN
on its page a month later (2026-10-31). flush_snapshot now zeroes the
counts of workflows that left the snapshot, also across a restart,
and the request page shows 0 for workflows not in the live totals.
"""

import json
import re
import time

import pytest

from gwmsmon import config as gw_config
from gwmsmon.state import State, zero_live_counts
from gwmsmon.web import create_app


def _job(request):
    return {"JobStatus": 2, "JobUniverse": 5, "RequestCpus": 8,
            "Owner": "cmst1", "AccountingGroup": "production.cmst1",
            "AcctGroup": "production", "DESIRED_Sites": "T2_CH_CERN",
            "MATCH_GLIDEIN_CMSSite": "T2_CH_CERN", "JobPrio": 0,
            "WMAgent_RequestName": request,
            "WMAgent_SubTaskName": "/" + request + "/Task1",
            "_schedd": "vocms0100.cern.ch", "_schedd_type": "prodschedd"}


@pytest.fixture
def cfg_path(tmp_path):
    lines = ["[htcondor]", "pool = test-collector.local:9618"]
    for view in ("prodview", "analysisview", "globalview",
                 "poolview", "factoryview"):
        (tmp_path / view).mkdir()
        lines += [f"[{view}]", f"basedir = {tmp_path / view}"]
    p = tmp_path / "gwmsmon.conf"
    p.write_text("\n".join(lines))
    return str(p)


def _running(path):
    d = json.load(open(path))
    return sum(s.get("Running", 0) for s in d["sites"].values())


def test_zero_live_counts_keeps_names_and_metadata():
    tree = {"_metadata": {"Campaign": "X"},
            "/wf/Task1": {"_prio": 5, "T2_CH_CERN": {"Running": 3,
                                                     "CpusInUse": 24}},
            "Summary": {"Running": 3, "Completed": 7}}
    z = zero_live_counts(tree)
    assert z["_metadata"] == {"Campaign": "X"}
    assert z["/wf/Task1"] == {"_prio": 5, "T2_CH_CERN": {"Running": 0,
                                                         "CpusInUse": 0}}
    assert z["Summary"] == {"Running": 0, "Completed": 0}


def test_ended_workflow_detail_zeroed(tmp_path, cfg_path):
    cfg = gw_config.load(cfg_path)
    s = State()
    s.update([_job("WF-A"), _job("WF-B")], summary_ads={}, factory_data={})
    s.flush_snapshot(cfg)
    a = tmp_path / "prodview" / "WF-A" / "detail.json"
    assert _running(a) == 1

    s.update([_job("WF-B")], summary_ads={}, factory_data={})  # A ended
    s.flush_snapshot(cfg)
    assert _running(a) == 0
    assert "/WF-A/Task1" in json.load(open(a))["subtasks"]  # names kept
    assert _running(tmp_path / "prodview" / "WF-B" / "detail.json") == 1


def test_workflow_ended_during_restart_zeroed(tmp_path, cfg_path):
    cfg = gw_config.load(cfg_path)
    s = State()
    s.update([_job("WF-A"), _job("WF-B")], summary_ads={}, factory_data={})
    s.flush_snapshot(cfg)
    a = tmp_path / "prodview" / "WF-A" / "detail.json"

    r = State()  # after a restart: no previous live set
    r._restored_last_cycle = int(time.time())
    r.update([_job("WF-B")], summary_ads={}, factory_data={})
    r.flush_snapshot(cfg)
    assert _running(a) == 0


def test_request_page_of_inactive_workflow_shows_zero(tmp_path, cfg_path):
    cfg = gw_config.load(cfg_path)
    s = State()
    s.update([_job("WF-B")], summary_ads={}, factory_data={})
    s.flush_snapshot(cfg)
    # stale file of a workflow that left the queue before the fix
    d = tmp_path / "prodview" / "WF-OLD"
    d.mkdir()
    (d / "detail.json").write_text(json.dumps({
        "updated": 1,
        "subtasks": {"/WF-OLD/Task1": {"Running": 1, "MatchingIdle": 2,
                                       "CpusInUse": 8, "CpusPending": 16}},
        "sites": {"T2_CH_CERN": {"Running": 1, "MatchingIdle": 2,
                                 "CpusInUse": 8, "CpusPending": 16}},
    }))
    app = create_app(cfg_path)
    app.config["TESTING"] = True
    html = app.test_client().get("/prodview/request/WF-OLD").get_data(
        as_text=True)
    stats = dict((label, value) for value, label in re.findall(
        r'stat-value">([^<]*)</div><div class="req-tile-label">([^<]*)<',
        html))
    assert stats["cores running"] == "0"
    assert stats["cores idle"] == "0"
    assert "T2_CH_CERN" not in html  # no live sites, no completions


def test_quiet_site_loses_its_site_file(tmp_path, cfg_path):
    cfg = gw_config.load(cfg_path)
    s = State()
    s.update([_job("WF-A")], summary_ads={}, factory_data={})
    s.flush_snapshot(cfg)
    sites = tmp_path / "prodview" / "_sites"
    assert (sites / "T2_CH_CERN.json").exists()
    (sites / "T2_CH_CERN_exit_codes.json").write_text("{}")   # not its own

    job = dict(_job("WF-A"), MATCH_GLIDEIN_CMSSite="T1_US_FNAL",
               DESIRED_Sites="T1_US_FNAL")
    s.update([job], summary_ads={}, factory_data={})
    s.flush_snapshot(cfg)
    assert not (sites / "T2_CH_CERN.json").exists()
    assert (sites / "T1_US_FNAL.json").exists()
    assert (sites / "T2_CH_CERN_exit_codes.json").exists()
