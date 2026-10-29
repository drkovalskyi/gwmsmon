"""Window filtering on the exit-code pages (?hours=N).

Two halves:

State side — flush_exit_codes must emit a `window_detail` block with
per-window workflow/site/user breakdowns for 3h and 24h. "7d" is
deliberately absent: bucket retention is EXIT_CODE_WINDOW (7d), so the
flat top-level aggregate already *is* the 7d breakdown, and emitting it
twice would double every file.

Web side — ?hours=N must select that block, snap unsupported values up
to the next supported window, and keep the Failure % numerator and
denominator in the same window. Mixing a windowed numerator with a 7d
denominator understates failure rates, which is the dangerous
direction.
"""

import configparser
import json
import time

import pytest

from gwmsmon.state import State
from gwmsmon.web import _resolve_window, create_app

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


def _bucket(age_seconds):
    """A bucket timestamp `age_seconds` in the past, bucket-aligned."""
    now = int(time.time()) // BUCKET * BUCKET
    return now - (age_seconds // BUCKET * BUCKET)


def _state_with_aged_failures():
    """One workflow, code 8028, spread across three age bands.

    recent (30 min ago) -> inside 3h, 24h and 7d
    mid    (6 h ago)    -> inside 24h and 7d only
    old    (5 d ago)    -> inside 7d only

    Counts are distinct primes-ish so any window mix-up is visible in
    the totals rather than coincidentally matching.
    """
    s = State()
    s.updated = int(time.time())
    recent, mid, old = _bucket(30 * 60), _bucket(6 * HOUR), _bucket(5 * 86400)

    # Exit-code totals per workflow drive wf_totals / Failure %.
    # At each age: some successes (code 0) and some 8028 failures.
    s.exit_codes["prodview"] = {
        "WfA": {
            recent: {"0": 7, "8028": 3},
            mid: {"0": 20, "8028": 5},
            old: {"0": 100, "8028": 11},
        },
    }
    # Per-code detail drives the workflow/site/user breakdown tables.
    s.exit_code_detail["prodview"] = {
        "8028": {
            recent: {"workflows": {"WfA": 3},
                     "sites": {"T2_US_MIT": 2, "T1_DE_KIT": 1},
                     "users": {"cmst1": 3}},
            mid: {"workflows": {"WfA": 5},
                  "sites": {"T2_US_MIT": 5},
                  "users": {"cmst1": 5}},
            old: {"workflows": {"WfA": 11},
                  "sites": {"T2_CH_CERN": 11},
                  "users": {"cmst1": 11}},
        },
        "0": {
            recent: {"workflows": {"WfA": 7},
                     "sites": {"T2_US_MIT": 7},
                     "users": {"cmst1": 7}},
            mid: {"workflows": {"WfA": 20},
                  "sites": {"T2_US_MIT": 20},
                  "users": {"cmst1": 20}},
            old: {"workflows": {"WfA": 100},
                  "sites": {"T2_CH_CERN": 100},
                  "users": {"cmst1": 100}},
        },
    }
    return s


# --- state: window_detail emission ---

def test_window_detail_written_for_1h_and_24h(tmp_path):
    cfg = _make_cfg(tmp_path)
    _state_with_aged_failures().flush_exit_codes(cfg)
    detail = json.loads(
        (tmp_path / "prodview" / "_exitcodes" / "8028.json").read_text())

    wd = detail["window_detail"]
    assert set(wd) == {"3h", "24h"}, \
        "7d must not be duplicated — the flat aggregate already is 7d"

    # 3h sees only the recent bucket; 24h sees recent + mid.
    assert wd["3h"]["workflows"] == {"WfA": 3}
    assert wd["24h"]["workflows"] == {"WfA": 8}
    # Flat top-level stays the full retained set (7d): 3 + 5 + 11.
    assert detail["workflows"] == {"WfA": 19}


def test_window_detail_sites_and_users_are_windowed(tmp_path):
    cfg = _make_cfg(tmp_path)
    _state_with_aged_failures().flush_exit_codes(cfg)
    detail = json.loads(
        (tmp_path / "prodview" / "_exitcodes" / "8028.json").read_text())
    wd = detail["window_detail"]

    assert wd["3h"]["sites"] == {"T2_US_MIT": 2, "T1_DE_KIT": 1}
    assert wd["24h"]["sites"] == {"T2_US_MIT": 7, "T1_DE_KIT": 1}
    # The 5-day-old CERN failures are outside both windows.
    assert "T2_CH_CERN" not in wd["3h"]["sites"]
    assert "T2_CH_CERN" not in wd["24h"]["sites"]
    assert detail["sites"]["T2_CH_CERN"] == 11

    assert wd["3h"]["users"] == {"cmst1": 3}
    assert wd["24h"]["users"] == {"cmst1": 8}


def test_window_detail_wf_totals_are_windowed(tmp_path):
    """Failure % denominator must be windowed alongside the numerator."""
    cfg = _make_cfg(tmp_path)
    _state_with_aged_failures().flush_exit_codes(cfg)
    detail = json.loads(
        (tmp_path / "prodview" / "_exitcodes" / "8028.json").read_text())

    # Completed-in-window totals for WfA: 3h = 7+3, 24h = +20+5.
    assert detail["window_detail"]["3h"]["wf_totals"] == {"WfA": 10}
    assert detail["window_detail"]["24h"]["wf_totals"] == {"WfA": 35}
    # Flat is the whole retained set: 10 + 25 + 111.
    assert detail["wf_totals"] == {"WfA": 146}


def test_all_json_window_detail_has_failures(tmp_path):
    """_all.json needs wf_failures too — its Failed column is
    all-non-zero-codes, not a single code's count."""
    cfg = _make_cfg(tmp_path)
    _state_with_aged_failures().flush_exit_codes(cfg)
    allj = json.loads(
        (tmp_path / "prodview" / "_exitcodes" / "_all.json").read_text())

    wd = allj["window_detail"]
    assert set(wd) == {"3h", "24h"}
    # Across both codes: 3h = 7+3, 24h = +20+5.
    assert wd["3h"]["workflows"] == {"WfA": 10}
    assert wd["24h"]["workflows"] == {"WfA": 35}
    assert wd["3h"]["wf_totals"] == {"WfA": 10}
    assert wd["3h"]["wf_failures"] == {"WfA": 3}
    assert wd["24h"]["wf_failures"] == {"WfA": 8}


def test_window_detail_omits_empty_windows(tmp_path):
    """A code seen only outside every short window gets no 3h/24h
    block, so the page falls back to the full aggregate instead of
    rendering an empty table."""
    cfg = _make_cfg(tmp_path)
    s = State()
    s.updated = int(time.time())
    old = _bucket(5 * 86400)
    s.exit_codes["prodview"] = {"WfOld": {old: {"0": 4, "137": 6}}}
    s.exit_code_detail["prodview"] = {
        "137": {old: {"workflows": {"WfOld": 6},
                      "sites": {"T2_US_MIT": 6},
                      "users": {"cmst1": 6}}},
    }
    s.flush_exit_codes(cfg)
    detail = json.loads(
        (tmp_path / "prodview" / "_exitcodes" / "137.json").read_text())
    assert detail["window_detail"] == {}
    assert detail["workflows"] == {"WfOld": 6}


# --- web: ?hours=N resolution ---

@pytest.mark.parametrize("hours,expected", [
    (None, "7d"),
    (1, "3h"),
    (24, "24h"),
    (168, "7d"),
    (5, "24h"),      # snaps up to the next supported window
    (100, "7d"),
    (10000, "7d"),   # beyond retention -> clamped
    (0, "7d"),
    (-3, "7d"),
])
def test_resolve_window(hours, expected):
    assert _resolve_window(hours) == expected


@pytest.fixture
def client(tmp_path):
    cfg_path = tmp_path / "gwmsmon.conf"
    lines = ["[htcondor]", "pool = test-collector.local:9618"]
    cfg = configparser.ConfigParser()
    for view in ("prodview", "analysisview", "globalview",
                 "poolview", "factoryview"):
        d = tmp_path / view
        d.mkdir()
        cfg.add_section(view)
        cfg.set(view, "basedir", str(d))
        lines += [f"[{view}]", f"basedir = {d}"]
    cfg_path.write_text("\n".join(lines))

    _state_with_aged_failures().flush_exit_codes(cfg)
    # summary.json is read for the freshness footer.
    (tmp_path / "prodview" / "summary.json").write_text(
        json.dumps({"updated": int(time.time())}))

    app = create_app(str(cfg_path))
    app.config["TESTING"] = True
    return app.test_client()


def _body(client, url):
    resp = client.get(url)
    assert resp.status_code == 200, url
    return resp.get_data(as_text=True)


def test_exitcode_page_defaults_to_full_window(client):
    body = _body(client, "/prodview/exitcode/8028")
    assert "last 7d" in body
    assert "T2_CH_CERN" in body     # the 5-day-old site is in scope


def test_exitcode_page_1h_excludes_older_sites(client):
    body = _body(client, "/prodview/exitcode/8028?hours=1")
    assert "last 3h" in body
    assert "T1_DE_KIT" in body      # recent-only site present
    assert "T2_CH_CERN" not in body, "5-day-old site leaked into 3h view"


def test_exitcode_page_24h_window(client):
    body = _body(client, "/prodview/exitcode/8028?hours=24")
    assert "last 24h" in body
    assert "T2_US_MIT" in body
    assert "T2_CH_CERN" not in body


def test_exitcode_page_failure_rate_uses_windowed_denominator(client):
    """3h: 3 failures of 10 completed = 30.0%. If the denominator were
    the 7d total (146) this would render 2.1%."""
    body = _body(client, "/prodview/exitcode/8028?hours=1")
    assert "30.0%" in body
    assert "2.1%" not in body


def test_exitcode_page_snaps_unsupported_hours(client):
    body = _body(client, "/prodview/exitcode/8028?hours=5")
    assert "last 24h" in body


def test_exitcode_page_ignores_junk_hours(client):
    """Flask type=int yields None for junk, so it must not 500."""
    body = _body(client, "/prodview/exitcode/8028?hours=abc")
    assert "last 7d" in body


def test_window_table_links_carry_hours(client):
    body = _body(client, "/prodview/exitcode/8028")
    for h in (1, 24, 168):
        assert f"?hours={h}" in body


def test_active_window_row_marked(client):
    body = _body(client, "/prodview/exitcode/8028?hours=1")
    assert "window-active" in body


def test_completed_page_honours_window(client):
    body = _body(client, "/prodview/completed?hours=1")
    assert "last 3h" in body
    assert "T2_CH_CERN" not in body
