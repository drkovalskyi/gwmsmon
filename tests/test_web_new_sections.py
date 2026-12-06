"""The website's sections for gwmsmon's newer figures (2026-12-05):
the production overview's Attention tab, the request page's finish,
job health, what-ifs and why-idle history, the site page's pilots and
free cores, the pool view's load, the global view's pilot inventory,
and the campaigns, releases and finished-requests pages."""

import json
import time

import pytest

from gwmsmon import load, trends
from tests.test_web_why_idle import client as _base_client  # noqa: F401


@pytest.fixture
def client(_base_client, tmp_path):   # noqa: F811
    pv, pool = tmp_path / "prodview", tmp_path / "poolview"
    now = int(time.time())
    hist = [0] * 31
    hist[5] = 9
    (pv / "health.json").write_text(json.dumps({"updated": now, "requests": {
        "HighReq": {"campaign": "Camp1", "cmssw": "CMSSW_14_0_1",
                    "held": {"jobs": 2, "cores": 16, "by_code": {"34": {
                        "jobs": 2, "example": "memory usage exceeded"}},
                        "by_site": {"T2_A": 2},
                        "by_subtask": {"/HighReq/Proc": 2}},
                    "restarted": {"1": 3, "4+": 1, "idle": 4},
                    "memory": {"/HighReq/Proc": {"2000": {
                        "running": 10, "measured": 10, "used_mb_sum": 11000,
                        "used_mb_max": 1500, "hist": hist}}}}}}))
    trends.write_snapshot_files(str(pv), {"prodview": {"workflows": {}},
                                          "_site_cpus_cat": {}}, {
        "T2_A": {"slots": 1, "cores": 8, "io_slots": 2,
                 "shapes": {"8|16000|600": 1}}}, now)
    (pv / "pilots.json").write_text(json.dumps({
        "updated": now, "totals": {"pilots": 3, "cores": 24, "sites": 1,
                                   "free_cores": 8, "io_slots": 2},
        "sites": {"T2_A": {"pilots": 3, "cores": 24, "memory_gb": 48,
                           "pilots_by_cores": {"8": 3}, "static_pilots": 0,
                           "retiring": 0, "io_slots": 2,
                           "free_cores": 8}}}))
    tr = trends.Trends(str(pv))
    tr.update({"prodview": {"workflows": {"Gone": {
        "_metadata": {"CMS_CampaignName": "Camp1"},
        "/Gone/P": {"Summary": {"CpusInUse": 5}}}}}}, {}, now - 7 * 3600)
    # left: no job in the pool for 6 hours
    tr.update({"prodview": {"workflows": {}}}, {}, now)
    log = load.QueryLog()
    log.add("jobs", "vocms0100.cern.ch", 2.5, 100, 9000)
    load.write(str(pool), log, now, 120.0,
               {"c1": {"RecentDroppedQueries": 0, "PendingQueries": 0}}, {})
    return _base_client


def test_attention_tab(client):
    html = client.get("/prodview/").get_data(as_text=True)
    assert 'data-tab="tab-attention"' in html
    tab = html.split('id="tab-attention"')[1].split("end tab-attention")[0]
    assert "Held jobs (2 in 1 requests)" in tab
    assert "memory usage exceeded" not in tab        # on the request page
    assert "Left the pool in the last day (1)" in tab and "Gone" in tab
    assert "Free cores (8)" in tab and "No idle production job" in tab
    assert "/prodview/campaigns" in tab


def test_request_page_finish_and_health(client):
    html = client.get("/prodview/request/HighReq").get_data(as_text=True)
    assert 'id="finish"' in html and "main jobs in the pool" in html
    assert "at the pace it runs now" in html
    health = html.split('id="job-health"')[1]
    assert "memory usage exceeded" in health
    assert "Memory used and held jobs" in health and "1,500" in health


def test_site_page_pilots_and_free_cores(client):
    html = client.get("/prodview/site/T2_A").get_data(as_text=True)
    sec = html.split('id="capacity"')[1].split("</details>")[0]
    assert "Pilots in the pool (24 cores)" in sec
    assert "No idle production job may run here" in sec


def test_pool_and_global_views(client):
    html = client.get("/poolview/").get_data(as_text=True)
    assert "gwmsmon's Load on the Pool" in html and "vocms0100" in html
    html = client.get("/globalview/").get_data(as_text=True)
    assert "Pilots in the Pool" in html and "3 pilots with 24 cores" in html


def test_list_pages(client):
    html = client.get("/prodview/campaigns").get_data(as_text=True)
    assert "Production Campaigns" in html and "Camp1" in html
    html = client.get("/prodview/releases").get_data(as_text=True)
    assert "CMSSW_14_0_1" in html and "60%" in html
    html = client.get("/prodview/finished?days=1").get_data(as_text=True)
    assert "Gone" in html


def _group_files(gv):
    (gv / "fairshare.json").write_text(json.dumps({"categories": {
        "production": {"Running": 5, "MatchingIdle": 1, "CpusInUse": 900,
                       "CpusPending": 40},
        "analysis": {"Running": 3, "MatchingIdle": 9, "CpusInUse": 60,
                     "CpusPending": 72}}}))
    (gv / "accounting.json").write_text(json.dumps({
        "groups": {"T1": {
            "production": {"ConfigQuota": 0.45, "EffectiveQuota": 450,
                           "Requested": 900},
            "analysis": {"ConfigQuota": 0.05, "EffectiveQuota": 50,
                         "Requested": 500},
            "highprio": {"ConfigQuota": 0.5, "EffectiveQuota": 500,
                         "Requested": 10}},
            "US_T2": {
            "analysis": {"ConfigQuota": 0.5, "EffectiveQuota": 500,
                         "Requested": 900},
            "production": {"ConfigQuota": 0.5, "EffectiveQuota": 500,
                           "Requested": 100}}},
        "users": {"T1": [{"name": "production.cmsdataops@cms",
                          "group": "production", "Priority": 1234.5,
                          "PriorityFactor": 100.0,
                          "WeightedResourcesUsed": 600,
                          "SubmitterLimit": 650.0, "SubmitterShare": 1.0},
                         {"name": "analysis.alice@cms", "group": "analysis",
                          "Priority": 500.0, "PriorityFactor": 1000.0,
                          "WeightedResourcesUsed": 10,
                          "SubmitterLimit": 30.0, "SubmitterShare": 0.6},
                         {"name": "analysis.bob@cms", "group": "analysis",
                          "Priority": 900.0, "PriorityFactor": 1000.0,
                          "WeightedResourcesUsed": 40},
                         {"name": "cmst1@cms", "group": "<none>"}],
                  "US_T2": [{"name": "analysis.alice@cms",
                             "group": "analysis", "Priority": 700.0,
                             "PriorityFactor": 1000.0,
                             "WeightedResourcesUsed": 50,
                             "SubmitterLimit": 20.0,
                             "SubmitterShare": 1.0}]},
        "cycles": {
            "T1": {"negotiator": "NEGOTIATORT1@h", "cycles": [
                {"time": 1796566593, "duration": 70, "matches": 252,
                 "share_limited": ["analysis.alice@cms", "other.x@cms",
                                   "production.cmsdataops@cms"]},
                {"time": 1796566343, "duration": 70, "matches": 10,
                 "share_limited": ["analysis.alice@cms"]},
                {"time": 1796566093, "duration": 70, "matches": 10,
                 "share_limited": []}]},
            "US_T2": {"negotiator": "NEGOTIATORUS@h", "cycles": [
                {"time": 1796566600, "duration": 60, "matches": 5,
                 "share_limited": []}]},
            "CERN": {"negotiator": "vocms0824", "cycles": [
                {"time": 1796566610, "duration": 15, "matches": 1,
                 "share_limited": []}]}}}))
    (gv / "accounting_users.json").write_text(json.dumps({"users": {
        "production.cmsdataops": {"CpusInUse": 900, "CpusPending": 40,
                                  "idle_by_tier": {"T1": 40},
                                  "outside": {"T3_US_NERSC": 300}},
        "analysis.alice": {"CpusInUse": 60, "CpusPending": 64,
                           "idle_by_tier": {"T1": 64, "US_T2": 64}},
        "analysis.carol": {"CpusPending": 8, "idle_by_tier": {"CERN": 8}},
        "analysis.dave": {"CpusPending": 4,
                          "idle_by_tier": {"nonUS_T2_T3": 4}},
    }}))


def _pane(html, tab):
    """One tab of the accounting users section."""
    part = html.split(f'id="acct-{tab}"')[1]
    return part.split('<div class="tab-pane')[0].split("</details>")[0]


def test_group_page_all_tiers(client, tmp_path):
    _group_files(tmp_path / "globalview")
    html = client.get("/globalview/group/production").get_data(as_text=True)
    # numbers, no verdict words
    assert "<td>0.67</td>" in html
    assert "below its share" not in html.lower() and "callout" not in html
    # the negotiator's allocation: limit / share
    t1 = html.split('data-tab-link="acct-T1"')[1].split("</tr>")[0]
    assert "<td>600</td>\n      <td>650</td>" in t1
    # cores outside the tiers: a row, a tab, the KPI's split
    assert 'data-tab-link="acct-outside"' in html and "600 in the tiers" in html
    # the tier selector is the accounting users section's, not the page's
    assert html.index("Fair share by tier") < html.index('class="tab-bar"') \
        > html.index("Accounting users (1)")
    acct = _pane(html, "all")
    assert 'class="tab-pane active" id="acct-all"' in html
    # stopped by fair share at T1: the T1 negotiator named it; the state
    # is on the tier's cell, as a tint, a glyph and words for screen readers
    assert "<td>cmsdataops</td>" in acct
    assert ('<td class="st-fs" title="T1: stopped by fair share">600 <span '
            'class="st-mark" aria-hidden="true">■</span><span '
            'class="visually-hidden">, stopped by fair share</span></td>') in acct
    assert "Stopped by fair share at</th>" not in acct
    assert "limit" not in acct.lower().replace("fair-share limit", "")
    assert "room" not in acct.lower()
    assert "fair share does not order production's own requests" in acct
    assert "T3_US_NERSC</a> 300" in _pane(html, "outside")
    # owners and the explanation folded
    assert '<details class="section" data-section="globalview_group_owners">' \
        in html
    assert html.index("Accounting users (") < html.index("Owners (")


def _rows(pane):
    rows = {}
    for r in pane.split("<tr>")[2:]:
        rows[r.split("</td>")[0].split("<td>")[-1]] = r
    return rows


def test_group_page_statuses(client, tmp_path):
    _group_files(tmp_path / "globalview")
    html = client.get("/globalview/group/analysis").get_data(as_text=True)
    assert "Accounting users (4)" in html
    rows = _rows(_pane(html, "all"))
    # alice: named by T1's negotiator; idle for US_T2, not named there
    assert 'class="st-fs" title="T1: stopped by fair share">10 ' in rows["alice"]
    assert 'class="st-nm" title="US_T2: allowed, no free slot matched">50 ' \
        in rows["alice"]
    assert "st-" not in rows["bob"]                 # no idle jobs: no mark
    assert 'class="st-nm" title="CERN: allowed' in rows["carol"]
    assert 'class="st-unk" title="nonUS_T2_T3: no report' in rows["dave"]
    assert "□ Allowed, no free slot matched" in _pane(html, "all")   # legend
    assert 'class="table-filter"' in _pane(html, "all")
    assert "fair share does not order" not in html
    assert 'id="acct-outside"' not in html          # runs nowhere outside


def test_group_page_tier_tab(client, tmp_path):
    _group_files(tmp_path / "globalview")
    html = client.get("/globalview/group/production?tier=T1").get_data(
        as_text=True)
    assert 'class="tab-pane active" id="acct-T1"' in html
    assert "Fair share by tier" in html            # the page is unchanged
    t1 = _pane(html, "T1")
    assert "<strong>T1</strong>: production uses 600 of its 1,000 " \
        "cores (60.00%); its fair share is 90.00%." in t1
    assert ("highprio asks for no more than its quota, so production and "
            "analysis share the rest by their quotas, 90 to 10.") in t1
    assert "it stopped 3 users at their fair-share limit, 1 of them in " \
        "production. It allowed production 650 cores here." in t1
    assert "Stopped by fair share</td>" in t1 and "1,234" in t1
    html = client.get("/globalview/group/analysis").get_data(as_text=True)
    rows = _rows(_pane(html, "T1"))
    assert "Stopped by fair share</td>\n        <td>2</td>" in rows["alice"]
    assert "No idle jobs for T1" in rows["bob"]
    assert "It allowed analysis 50 cores here." in _pane(html, "T1")
    assert "Allowed, no free slot matched" in _rows(_pane(html, "US_T2"))[
        "alice"]
    # carol and dave: idle jobs elsewhere, no T1 record: still a share
    assert "2 more with idle jobs elsewhere and no record here (carol, " \
        "dave)" in _pane(html, "T1")
    assert "No report from the nonUS_T2_T3 negotiator" in \
        _rows(_pane(html, "nonUS_T2_T3"))["dave"]
    # an unknown tab falls back to all tiers
    html = client.get("/globalview/group/analysis?tier=bogus").get_data(
        as_text=True)
    assert 'class="tab-pane active" id="acct-all"' in html
