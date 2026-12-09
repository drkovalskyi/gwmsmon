"""A production request's completions by hour for 30 days: the request
page's charts over 30 days. The 10-minute buckets keep 7 days; a bucket
that leaves them is added to its hour, once."""

import json
import time

from gwmsmon.state import (
    COMPLETIONS_HOURLY_KEEP,
    EXIT_CODE_WINDOW,
    HOURLY_KEYS,
    State,
)
from tests.test_queue_completed import _job, _make_cfg


def _eff(cpu, wall, ok, slot):
    return {"cpu": cpu, "wall_cpus": wall, "slot_ok": ok, "slot_all": slot}


def _aged(s, hour):
    """Two buckets of one hour past the 7-day window, and one inside."""
    s.exit_codes["prodview"] = {"Req": {
        hour: {"0": 2, "8001": 1}, hour + 600: {"0": 1},
        int(time.time()) // 600 * 600: {"0": 5}}}
    s.efficiency["prodview"] = {"Req": {
        hour: _eff(100, 200, 150, 180), hour + 600: _eff(10, 20, 20, 20)}}


def test_aged_buckets_added_to_their_hour_once():
    s = State()
    hour = (int(time.time()) - EXIT_CODE_WINDOW - 7200) // 3600 * 3600
    _aged(s, hour)
    s._prune_exit_code_window()
    s._prune_exit_code_window()      # pruned buckets are gone: not again
    row = dict(zip(HOURLY_KEYS, s.completions_hourly["Req"][hour]))
    assert row == {"success": 3, "failure": 1, "cpu": 110, "wall_cpus": 220,
                   "slot_ok": 170, "slot_all": 200}
    assert len(s.exit_codes["prodview"]["Req"]) == 1   # the recent one


def test_hours_past_30_days_dropped():
    s = State()
    s.completions_hourly = {"Old": {0: [1] * len(HOURLY_KEYS)},
                            "Req": {int(time.time()) - COMPLETIONS_HOURLY_KEEP
                                    + 3600: [1] * len(HOURLY_KEYS)}}
    s._prune_exit_code_window()
    assert "Old" not in s.completions_hourly
    assert s.completions_hourly["Req"]


def test_saved_with_state_and_aged_buckets_rolled_at_restore(tmp_path):
    cfg = _make_cfg(tmp_path)
    s = State()
    s.update_exit_codes([_job(0, WMAgent_RequestName="Req",
                              WMAgent_SubTaskName="/Req/Proc")], [])
    hour = (int(time.time()) - EXIT_CODE_WINDOW - 7200) // 3600 * 3600
    # aged while the collector was down: still in the saved buckets
    s.exit_codes["prodview"]["Req"][hour] = {"0": 4}
    s.completions_hourly["Req"] = {hour - 3600: [1, 0, 0, 0, 0, 0]}
    s.flush_exit_code_state(cfg)
    r = State()
    r.restore_exit_code_state(cfg)
    assert r.completions_hourly["Req"][hour - 3600][0] == 1
    assert r.completions_hourly["Req"][hour][0] == 4
    assert hour not in r.exit_codes["prodview"]["Req"]


def test_request_histogram_carries_its_hours(tmp_path):
    cfg = _make_cfg(tmp_path)
    s = State()
    s.update_exit_codes([_job(0, WMAgent_RequestName="Req",
                              WMAgent_SubTaskName="/Req/Proc")], [])
    hour = (int(time.time()) - EXIT_CODE_WINDOW - 7200) // 3600 * 3600
    s.exit_codes["prodview"]["Req"][hour] = {"0": 2, "50664": 1}
    s._prune_exit_code_window()
    s._flush_one_view(cfg, "prodview")
    d = json.loads((tmp_path / "prodview" / "Req" /
                    "completion_histogram.json").read_text())
    assert d["bucket_size"] == 600 and sum(d["success"]) == 1
    h = d["hourly"]
    assert h["bucket_size"] == 3600 and h["timestamps"] == [hour]
    assert (h["success"], h["failure"]) == ([2], [1])
