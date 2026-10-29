"""Flush paths that must stay cheap as the exit-code state grows.

- flush_exit_code_state pickles the native structures; restore reads
  the pickle, or the pre-pickle JSON once if no pickle exists yet.
- _flush_one_view rewrites a workflow's files only when it is dirty or
  a 3h/24h/7d window edge moved past one of its buckets. Rewriting all
  of them whenever now_site moved meant a full rewrite every cycle
  once cycles exceeded the 10-min bucket.
- flush_timeseries deletes the files of entities maintenance() dropped;
  left on disk they were restored and rewritten on every restart.
"""

import configparser
import json
import time

from gwmsmon.state import (
    EXIT_CODE_STATE_FILE,
    HOURLY_RES_SECONDS,
    RETENTION_MARGIN_SECONDS,
    State,
)

BUCKET = 600
HOUR = 3600


def _make_cfg(tmp_path):
    cfg = configparser.ConfigParser()
    for view in ("prodview", "analysisview", "globalview",
                 "poolview", "factoryview"):
        cfg.add_section(view)
        d = tmp_path / view
        d.mkdir()
        cfg.set(view, "basedir", str(d))
    return cfg


def _now_site():
    return int(time.time()) // BUCKET * BUCKET


def _state():
    now = _now_site()
    s = State()
    s.updated = int(time.time())
    s.history_watermarks = {"schedd1": "123.0"}
    s.exit_codes["prodview"] = {
        "WfA": {now - 2 * HOUR: {"0": 5, "8028": 1}},
        "WfB": {now - 3 * HOUR: {"0": 4}},
    }
    s.exit_codes_by_site["prodview"] = {
        "WfA": {"T2_US_MIT": {now - 2 * HOUR: {"0": 5, "8028": 1}}},
        "WfB": {"T1_DE_KIT": {now - 3 * HOUR: {"0": 4}}},
    }
    s.efficiency["prodview"] = {
        "WfA": {now - 2 * HOUR: {"cpu": 50, "wall_cpus": 100,
                                 "slot_ok": 80, "slot_all": 100}},
    }
    s.efficiency_by_site["prodview"] = {
        "WfA": {"T2_US_MIT": {now - 2 * HOUR: {
            "cpu": 50, "wall_cpus": 100, "slot_ok": 80, "slot_all": 100}}},
    }
    return s


# --- exit-code state persistence ---

def test_exit_code_state_pickle_roundtrip(tmp_path):
    cfg = _make_cfg(tmp_path)
    s = _state()
    s.flush_exit_code_state(cfg)

    r = State()
    r.restore_exit_code_state(cfg)
    assert r.history_watermarks == s.history_watermarks
    assert r.exit_codes == s.exit_codes
    assert r.exit_codes_by_site == s.exit_codes_by_site
    assert r.efficiency == s.efficiency
    assert r.efficiency_by_site == s.efficiency_by_site


def test_legacy_json_state_restored_then_replaced(tmp_path):
    cfg = _make_cfg(tmp_path)
    gv = tmp_path / "globalview"
    ts = _now_site() - 2 * HOUR
    legacy = gv / "exit_code_state.json"
    legacy.write_text(json.dumps({
        "watermarks": {"schedd1": "9.0"},
        "exit_codes": {"prodview": {"WfA": {str(ts): {"0": 3}}}},
    }))

    s = State()
    s.restore_exit_code_state(cfg)
    assert s.history_watermarks == {"schedd1": "9.0"}
    assert s.exit_codes == {"prodview": {"WfA": {ts: {"0": 3}}}}

    s.flush_exit_code_state(cfg)
    assert (gv / EXIT_CODE_STATE_FILE).exists()
    assert not legacy.exists()


def test_corrupt_state_file_does_not_raise(tmp_path):
    cfg = _make_cfg(tmp_path)
    (tmp_path / "globalview" / EXIT_CODE_STATE_FILE).write_bytes(b"junk")
    s = State()
    s.restore_exit_code_state(cfg)
    assert s.exit_codes == {}


# --- per-workflow rewrite selection ---

def _wf_file(tmp_path, wf):
    return tmp_path / "prodview" / wf / "exit_codes.json"


def _flush(s, tmp_path, prev_site):
    """One prodview flush with the previous flush at prev_site; returns
    the workflows whose exit_codes.json was written."""
    s._last_flush_now_site = prev_site
    s._flush_one_view(_make_cfg(tmp_path), "prodview")
    return {wf for wf in ("WfA", "WfB") if _wf_file(tmp_path, wf).exists()}


def test_first_flush_writes_every_workflow(tmp_path):
    assert _flush(_state(), tmp_path, 0) == {"WfA", "WfB"}


def test_unchanged_workflows_not_rewritten(tmp_path):
    assert _flush(_state(), tmp_path, _now_site() - BUCKET) == set()


def test_dirty_workflow_rewritten(tmp_path):
    s = _state()
    s._dirty_wfs["prodview"].add("WfB")
    assert _flush(s, tmp_path, _now_site() - BUCKET) == {"WfB"}


def test_window_edge_rewrites_only_affected_workflow(tmp_path):
    # Previous flush one bucket ago: WfA's bucket sat exactly at the 3h
    # edge then and has now left the 3h window.
    now = _now_site()
    s = _state()
    s.exit_codes["prodview"]["WfA"] = {now - 3 * HOUR - BUCKET: {"0": 5}}
    assert _flush(s, tmp_path, now - BUCKET) == {"WfA"}


def test_long_gap_forces_full_rewrite(tmp_path):
    assert _flush(_state(), tmp_path, _now_site() - 2 * HOUR) == {"WfA", "WfB"}


def test_prune_marks_workflow_dirty():
    now = _now_site()
    s = State()
    s.exit_codes["prodview"] = {
        "Old": {now - 8 * 86400: {"0": 1}, now - HOUR: {"0": 1}},
        "New": {now - HOUR: {"0": 1}},
    }
    s._prune_exit_code_window()
    assert s._dirty_wfs["prodview"] == {"Old"}


# --- dead time-series files ---

def test_maintenance_dead_entity_file_removed(tmp_path):
    cfg = _make_cfg(tmp_path)
    now = time.time()
    stale = int(now - HOURLY_RES_SECONDS - RETENTION_MARGIN_SECONDS - 86400)
    s = State()
    s.timeseries["prodview"] = {
        "request:dead": {"Running": {"t": [stale], "v": [1]}},
        "request:live": {"Running": {"t": [int(now)], "v": [1]}},
    }
    s.flush_timeseries(cfg)
    ts_dir = tmp_path / "prodview" / "timeseries"
    assert (ts_dir / "request_dead.json").exists()

    s.maintenance()
    s.flush_timeseries(cfg)
    assert not (ts_dir / "request_dead.json").exists()
    assert (ts_dir / "request_live.json").exists()


def test_dead_entity_sharing_live_file_name_kept(tmp_path):
    # "a/b" and "a_b" map to the same file; deleting the dead one's
    # file must not remove the live one's.
    cfg = _make_cfg(tmp_path)
    now = int(time.time())
    s = State()
    s.timeseries["prodview"] = {"a_b": {"Running": {"t": [now], "v": [1]}}}
    s._ts_dead["prodview"] = {"a/b"}
    s.flush_timeseries(cfg)
    assert (tmp_path / "prodview" / "timeseries" / "a_b.json").exists()
