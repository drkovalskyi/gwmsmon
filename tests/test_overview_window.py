"""Window filtering on the overview page (?hours=N) and the 24h row.

The overview's Workflows/Sites tables show completion + efficiency for
one window, chosen by ?hours=N, and the stats table carries a fixed row
per window (1h / 24h / 7d).

Three things have to line up for that to be honest:

1. completion_cross_reference must carry all three windows in fixed
   6-wide blocks. The JS indexes a window by offset (1h=0, 24h=6,
   7d=12), so a wrong width or order silently mislabels every
   filter-reactive number.
2. wf_completion must carry per-window totals AND efficiency, so the
   Done/Fail/Eff columns move together instead of mixing windows.
3. summary.json needs a mean per window for the stats rows.

Buckets are seeded across three age bands so a window mix-up shows up
as a wrong number rather than passing by coincidence.
"""

import configparser
import json
import time

import pytest

from gwmsmon.state import EXIT_CODE_BUCKET, State
from gwmsmon.web import create_app

HOUR = 3600


def _make_cfg(tmp_path, mkdir=True):
    cfg = configparser.ConfigParser()
    for view in ("prodview", "analysisview", "globalview",
                 "poolview", "factoryview"):
        cfg.add_section(view)
        d = tmp_path / view
        if mkdir:
            d.mkdir()
        cfg.set(view, "basedir", str(d))
    return cfg


def _bucket(age_seconds):
    now = int(time.time()) // EXIT_CODE_BUCKET * EXIT_CODE_BUCKET
    return now - (age_seconds // EXIT_CODE_BUCKET * EXIT_CODE_BUCKET)


def _aged_state():
    """One prodview workflow at one site, across three age bands.

    recent (30 min) -> in 1h, 24h, 7d
    mid    (6 h)    -> in 24h, 7d
    old    (5 d)    -> in 7d only

    Efficiency weights differ per band so running_eff comes out
    distinct in each window:
      1h  -> 900/1000  = 0.9
      24h -> 1400/2000 = 0.7
      7d  -> 1500/3000 = 0.5
    """
    s = State()
    s.updated = int(time.time())
    wf = "ReReco-Test"
    site = "T2_US_MIT"
    recent, mid, old = _bucket(30 * 60), _bucket(6 * HOUR), _bucket(5 * 86400)

    s.exit_codes["prodview"] = {wf: {
        recent: {"0": 9, "8028": 1},
        mid: {"0": 18, "8028": 2},
        old: {"0": 60, "8028": 40},
    }}
    s.exit_codes_by_site["prodview"] = {wf: {site: {
        recent: {"0": 9, "8028": 1},
        mid: {"0": 18, "8028": 2},
        old: {"0": 60, "8028": 40},
    }}}
    eff = {
        recent: {"cpu": 900, "wall_cpus": 1000,
                 "slot_ok": 950, "slot_all": 1000},
        mid: {"cpu": 500, "wall_cpus": 1000,
              "slot_ok": 600, "slot_all": 1000},
        old: {"cpu": 100, "wall_cpus": 1000,
              "slot_ok": 200, "slot_all": 1000},
    }
    s.efficiency_by_site["prodview"] = {wf: {site: dict(eff)}}
    s.efficiency["prodview"] = {wf: dict(eff)}
    return s


# --- cross-reference layout ---

def test_xref_blocks_are_per_window(tmp_path):
    """1h/24h/7d blocks must differ when the data is aged."""
    cfg = _make_cfg(tmp_path)
    _aged_state()._flush_one_view(cfg, "prodview")
    xref = json.loads(
        (tmp_path / "prodview" / "completion_cross_reference.json").read_text())
    vals = xref["ReReco-Test"]["T2_US_MIT"]
    assert len(vals) == 18

    # done, fail per window: 1h = 10/1, 24h = 30/3, 7d = 130/43
    assert vals[0:2] == [10, 1]
    assert vals[6:8] == [30, 3]
    assert vals[12:14] == [130, 43]
    # cpu, wall per window: 900/1000, 1400/2000, 1500/3000
    assert vals[2:4] == [900, 1000]
    assert vals[8:10] == [1400, 2000]
    assert vals[14:16] == [1500, 3000]


def test_xref_block_order_is_ascending_by_window(tmp_path):
    """Guards the offset contract the JS depends on: a wider window can
    never contain fewer completions than a narrower one."""
    cfg = _make_cfg(tmp_path)
    _aged_state()._flush_one_view(cfg, "prodview")
    xref = json.loads(
        (tmp_path / "prodview" / "completion_cross_reference.json").read_text())
    vals = xref["ReReco-Test"]["T2_US_MIT"]
    for i in range(6):
        assert vals[i] <= vals[i + 6] <= vals[i + 12], (
            f"block index {i} not monotonic across 1h/24h/7d")


# --- wf_completion per-window ---

def test_wf_completion_carries_all_windows(tmp_path):
    cfg = _make_cfg(tmp_path)
    _aged_state()._flush_one_view(cfg, "prodview")
    wfc = json.loads(
        (tmp_path / "prodview" / "wf_completion.json").read_text())
    w = wfc["workflows"]["ReReco-Test"]["windows"]
    assert set(w) == {"1h", "24h", "7d"}

    assert w["1h"]["total"] == 10
    assert w["24h"]["total"] == 30
    assert w["7d"]["total"] == 130
    assert w["1h"]["failures"] == 1
    assert w["24h"]["failures"] == 3
    assert w["7d"]["failures"] == 43


def test_wf_completion_efficiency_is_windowed(tmp_path):
    """Eff must move with the window, not stay pinned to 7d/lifetime."""
    cfg = _make_cfg(tmp_path)
    _aged_state()._flush_one_view(cfg, "prodview")
    wfc = json.loads(
        (tmp_path / "prodview" / "wf_completion.json").read_text())
    w = wfc["workflows"]["ReReco-Test"]["windows"]
    assert w["1h"]["running_eff"] == pytest.approx(0.9)
    assert w["24h"]["running_eff"] == pytest.approx(0.7)
    assert w["7d"]["running_eff"] == pytest.approx(0.5)
    assert w["1h"]["processing_eff"] == pytest.approx(0.95)
    assert w["24h"]["processing_eff"] == pytest.approx(0.775)


def test_site_exit_codes_has_24h(tmp_path):
    cfg = _make_cfg(tmp_path)
    _aged_state()._flush_one_view(cfg, "prodview")
    sec = json.loads(
        (tmp_path / "prodview" / "site_exit_codes.json").read_text())
    mit = sec["sites"]["T2_US_MIT"]
    assert mit["24h"]["total"] == 30
    assert mit["24h"]["failures"] == 3
    eff24 = mit["efficiency"]["24h"]
    assert eff24["cpu"] == 1400
    assert eff24["wall_cpus"] == 2000
    assert eff24["running_eff"] == pytest.approx(0.7)


# --- summary averages per window ---

def test_summary_has_per_window_averages(tmp_path):
    """The stats table has a row per window, so each needs its own mean.
    A 24h mean over points spanning 7d must not equal the 7d mean."""
    cfg = _make_cfg(tmp_path)
    s = State()
    s.updated = int(time.time())
    s.update([], summary_ads={}, factory_data={})
    now = time.time()
    # Running was 1000 for the last 24h and 0 before that. The 24h mean
    # is 1000; the 7d mean is much lower.
    ts = {"t": [], "v": []}
    for hours_ago in range(0, 7 * 24, 2):
        ts["t"].append(now - hours_ago * HOUR)
        ts["v"].append(1000 if hours_ago < 24 else 0)
    s.timeseries["prodview"] = {"_summary": {"Running": ts}}
    s.flush_snapshot(cfg)

    summary = json.loads(
        (tmp_path / "prodview" / "summary.json").read_text())
    avgs = summary["averages"]
    assert set(avgs) >= {"1h", "24h", "7d"}
    assert avgs["24h"]["Running"] == 1000
    assert avgs["7d"]["Running"] < 300
    # Legacy key preserved for compatibility.
    assert summary["averages_7d"] == avgs["7d"]


# --- web: overview ?hours=N ---

@pytest.fixture
def client(tmp_path):
    cfg_path = tmp_path / "gwmsmon.conf"
    lines = ["[htcondor]", "pool = test-collector.local:9618"]
    cfg = _make_cfg(tmp_path)
    for view in ("prodview", "analysisview", "globalview",
                 "poolview", "factoryview"):
        lines += [f"[{view}]", f"basedir = {tmp_path / view}"]
    cfg_path.write_text("\n".join(lines))

    s = _aged_state()
    # The Workflows/Sites tables are built from the live snapshot, so
    # the seeded workflow needs a running job to get a row at all.
    s.update([{
        "JobStatus": 2, "JobUniverse": 5, "RequestCpus": 4,
        "Owner": "cmst1", "AccountingGroup": "production.cmst1",
        "AcctGroup": "production", "JobPrio": 0,
        "DESIRED_Sites": "T2_US_MIT",
        "MATCH_GLIDEIN_CMSSite": "T2_US_MIT",
        "WMAgent_RequestName": "ReReco-Test",
        "WMAgent_SubTaskName": "/ReReco-Test/Step1",
        "_schedd": "vocms0100.cern.ch",
        "_schedd_type": "prodschedd",
    }], summary_ads={}, factory_data={})
    s.flush_snapshot(cfg)
    s._flush_one_view(cfg, "prodview")

    app = create_app(str(cfg_path))
    app.config["TESTING"] = True
    return app.test_client()


def _body(client, url):
    resp = client.get(url)
    assert resp.status_code == 200, f"{url} -> {resp.status_code}"
    return resp.get_data(as_text=True)


@pytest.mark.parametrize("qs,expected", [
    ("", "7d"),
    ("?hours=1", "1h"),
    ("?hours=24", "24h"),
    ("?hours=168", "7d"),
    ("?hours=5", "24h"),
    ("?hours=abc", "7d"),
])
def test_overview_window_label(client, qs, expected):
    body = _body(client, "/prodview/" + qs)
    assert f'data-window="{expected}"' in body
    assert f"Done ({expected})" in body


def test_overview_stats_table_has_24h_row(client):
    body = _body(client, "/prodview/")
    assert "24h avg" in body
    assert 'id="stat-cpu-eff-24h"' in body
    assert 'id="stat-proc-eff-24h"' in body
    assert 'id="stat-done-24h"' in body


def test_overview_window_changes_workflow_numbers(client):
    """Done for the seeded workflow: 10 (1h), 30 (24h), 130 (7d)."""
    b1 = _body(client, "/prodview/?hours=1")
    b24 = _body(client, "/prodview/?hours=24")
    b7 = _body(client, "/prodview/?hours=168")
    assert 'data-done="10"' in b1
    assert 'data-done="30"' in b24
    assert 'data-done="130"' in b7


def test_overview_window_links_present(client):
    body = _body(client, "/prodview/")
    for h in (1, 24, 168):
        assert f"?hours={h}" in body
    assert "window-opt-active" in body


def test_overview_sites_carry_all_window_weights(client):
    """updateHeadlineFromSites needs fixed-window weights for every
    stats row, plus the selected window for the table's own columns."""
    body = _body(client, "/prodview/?hours=1")
    for attr in ("data-cpu1h", "data-wall1h", "data-cpu24h", "data-wall24h",
                 "data-cpu", "data-wall", "data-cpusel", "data-wallsel"):
        assert attr + '="' in body, attr


def test_overview_renders_for_all_views(client):
    """The window bar is emitted for every view, not just prodview."""
    for view in ("prodview", "analysisview", "globalview"):
        body = _body(client, f"/{view}/?hours=24")
        assert 'data-window="24h"' in body
