"""Completion histograms carry per-bucket efficiency weights so the
frontend can plot CPU Eff and Proc Eff over time as a ratio of sums.
View level excludes the no-site bucket (same scope as the headline);
per-site files carry that site's weights only.
"""

import configparser
import json
import time

from gwmsmon.state import EXIT_CODE_BUCKET, State


def _make_cfg(tmp_path):
    cfg = configparser.ConfigParser()
    for view in ("prodview", "analysisview", "globalview",
                 "poolview", "factoryview"):
        cfg.add_section(view)
        d = tmp_path / view
        d.mkdir()
        cfg.set(view, "basedir", str(d))
    return cfg


def _w(cpu, wall, ok, all_):
    return {"cpu": cpu, "wall_cpus": wall, "slot_ok": ok, "slot_all": all_}


def _seed(state, t1, t2):
    wf_a = "alice/task_a"
    wf_b = "bob/task_b"
    state.exit_codes["analysisview"] = {
        wf_a: {t1: {"0": 3, "8028": 1}, t2: {"0": 2}},
        wf_b: {t1: {"0": 4}},
    }
    state.exit_codes_by_site["analysisview"] = {
        wf_a: {"T2_US_MIT": {t1: {"0": 3, "8028": 1}, t2: {"0": 2}}},
        wf_b: {"T1_US_FNAL": {t1: {"0": 4}},
               "Unknown": {t1: {"0": 1}}},
    }
    state.efficiency_by_site["analysisview"] = {
        wf_a: {"T2_US_MIT": {t1: _w(300, 400, 300, 400),
                             t2: _w(100, 200, 200, 200)}},
        wf_b: {"T1_US_FNAL": {t1: _w(500, 600, 600, 600)},
               "Unknown": {t1: _w(1, 9000, 0, 9000)}},
    }


def test_view_histogram_eff_arrays(tmp_path):
    s = State()
    s.updated = int(time.time())
    t2 = int(time.time()) // EXIT_CODE_BUCKET * EXIT_CODE_BUCKET - EXIT_CODE_BUCKET
    t1 = t2 - EXIT_CODE_BUCKET
    _seed(s, t1, t2)
    s._flush_one_view(_make_cfg(tmp_path), "analysisview")

    h = json.loads(
        (tmp_path / "analysisview" / "completion_histogram.json").read_text())
    assert h["timestamps"] == [t1, t2]
    assert h["success"] == [7, 2]
    assert h["failure"] == [1, 0]
    # Real sites only: MIT + FNAL at t1, MIT at t2. Unknown excluded.
    assert h["cpu"] == [800, 100]
    assert h["wall_cpus"] == [1000, 200]
    assert h["slot_ok"] == [900, 200]
    assert h["slot_all"] == [1000, 200]


def test_site_histogram_eff_arrays(tmp_path):
    s = State()
    s.updated = int(time.time())
    t2 = int(time.time()) // EXIT_CODE_BUCKET * EXIT_CODE_BUCKET - EXIT_CODE_BUCKET
    t1 = t2 - EXIT_CODE_BUCKET
    _seed(s, t1, t2)
    s._flush_one_view(_make_cfg(tmp_path), "analysisview")

    sites = tmp_path / "analysisview" / "_sites"
    mit = json.loads((sites / "T2_US_MIT_histogram.json").read_text())
    assert mit["timestamps"] == [t1, t2]
    assert mit["success"] == [3, 2]
    assert mit["failure"] == [1, 0]
    assert mit["cpu"] == [300, 100]
    assert mit["slot_ok"] == [300, 200]
    assert mit["slot_all"] == [400, 200]
    assert mit["bucket_size"] == EXIT_CODE_BUCKET
    assert mit["updated"] == s.updated

    fnal = json.loads((sites / "T1_US_FNAL_histogram.json").read_text())
    assert fnal["timestamps"] == [t1]
    assert fnal["wall_cpus"] == [600]


def test_workflow_histogram_eff_arrays(tmp_path):
    """Per-request completion_histogram.json (what the request page's
    efficiency chart reads) carries that workflow's weights only."""
    s = State()
    s.updated = int(time.time())
    t2 = int(time.time()) // EXIT_CODE_BUCKET * EXIT_CODE_BUCKET - EXIT_CODE_BUCKET
    t1 = t2 - EXIT_CODE_BUCKET
    wf = "ReReco-Run3-2024"
    other = "Other-Request"
    s.exit_codes["prodview"] = {
        wf: {t1: {"0": 3, "8028": 1}, t2: {"0": 2}},
        other: {t1: {"0": 9}},
    }
    s.exit_codes_by_site["prodview"] = {
        wf: {"T2_US_MIT": {t1: {"0": 3, "8028": 1}, t2: {"0": 2}}},
        other: {"T1_US_FNAL": {t1: {"0": 9}}},
    }
    s.efficiency["prodview"] = {
        wf: {t1: _w(300, 400, 300, 400), t2: _w(100, 200, 200, 200)},
        other: {t1: _w(900, 1000, 1000, 1000)},
    }
    s.efficiency_by_site["prodview"] = {
        wf: {"T2_US_MIT": {t1: _w(300, 400, 300, 400),
                           t2: _w(100, 200, 200, 200)}},
        other: {"T1_US_FNAL": {t1: _w(900, 1000, 1000, 1000)}},
    }
    s._flush_one_view(_make_cfg(tmp_path), "prodview")

    h = json.loads(
        (tmp_path / "prodview" / wf / "completion_histogram.json").read_text())
    assert h["timestamps"] == [t1, t2]
    assert h["success"] == [3, 2]
    assert h["failure"] == [1, 0]
    assert h["cpu"] == [300, 100]
    assert h["wall_cpus"] == [400, 200]
    assert h["slot_ok"] == [300, 200]
    assert h["slot_all"] == [400, 200]
    assert h["updated"] == s.updated
    o = json.loads((tmp_path / "prodview" / other
                    / "completion_histogram.json").read_text())
    assert o["wall_cpus"] == [1000]


def test_owner_histogram_eff_arrays(tmp_path):
    """globalview: /request/<owner> sums the owner's tasks."""
    s = State()
    s.updated = int(time.time())
    minute = int(time.time()) // EXIT_CODE_BUCKET * EXIT_CODE_BUCKET - EXIT_CODE_BUCKET
    s.exit_codes["globalview"] = {
        "alice/taskA": {minute: {"0": 5, "1": 1}},
        "alice/taskB": {minute: {"0": 3}},
        "bob/taskC": {minute: {"0": 7}},
    }
    s.efficiency["globalview"] = {
        "alice/taskA": {minute: _w(100, 200, 150, 200)},
        "alice/taskB": {minute: _w(50, 100, 100, 100)},
        "bob/taskC": {minute: _w(700, 700, 700, 700)},
    }
    s.flush_exit_codes(_make_cfg(tmp_path))
    a = json.loads((tmp_path / "globalview" / "alice"
                    / "completion_histogram.json").read_text())
    assert a["timestamps"] == [minute]
    assert a["success"] == [8]
    assert a["failure"] == [1]
    assert a["cpu"] == [150]
    assert a["wall_cpus"] == [300]
    assert a["slot_ok"] == [250]
    assert a["slot_all"] == [300]
