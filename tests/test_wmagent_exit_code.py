"""WMAgent job exit code: HTCondor ExitCode decides success, the cmsRun
Chirp code gives the CMSSW failure, and a WMAgent-level failure is mapped
back from ExitCode's low byte.

Chirp_WMCore_cmsRun_ExitCode is CMSSW's exit code. A WMAgent watchdog
kill (50660, RSS/PSS over the limit) happens outside cmsRun: the Chirp
code stays 0 and the failure shows only in ExitCode, as 50660 % 256 =
228. Preferring the Chirp code recorded those jobs as successes: 42 of
443 production jobs in an hour at T1_ES_PIC (2026-10-09).
"""

import time

from gwmsmon.exitcodes import WM_JOB_ERROR_CODES, describe, wmagent_exit_code
from gwmsmon.state import State


def test_success_needs_exit_code_zero():
    assert wmagent_exit_code(0, 0) == "0"
    assert wmagent_exit_code(0, None) == "0"


def test_cmssw_failure_reports_full_chirp_code():
    assert wmagent_exit_code(92, 8028) == "8028"
    assert wmagent_exit_code(134, 134) == "134"


def test_watchdog_kill_maps_low_byte_back():
    # cmsRun finished (Chirp 0) but the wrapper exited 50660 -> 228
    assert wmagent_exit_code(228, 0) == "50660"
    assert wmagent_exit_code(228, None) == "50660"
    assert wmagent_exit_code(37, 0) == "99109"


def test_ambiguous_low_byte_keeps_raw_exit_code():
    # 232: 50664 (wallclock) or 99304; 134: SIGABRT exit or 71302
    assert wmagent_exit_code(232, 0) == "232"
    assert wmagent_exit_code(134, None) == "134"
    assert wmagent_exit_code(1, None) == "1"


def test_describe_unknown_low_byte():
    assert describe("228").startswith("Low 8 bits of WMCore 50660: ")
    assert describe("232") == "Low 8 bits of WMCore 50664 or 99304"
    # codes in the table keep their own description
    assert describe("134") == WM_JOB_ERROR_CODES[134]


def _prod_job(**overrides):
    base = {
        "JobUniverse": 5,
        "ExitCode": 0,
        "Chirp_WMCore_cmsRun_ExitCode": 0,
        "CompletionDate": int(time.time()) - 60,
        "_schedd_type": "prodschedd",
        "_schedd": "vocms0252.cern.ch",
        "MATCH_GLIDEIN_CMSSite": "T1_ES_PIC",
        "WMAgent_RequestName": "pdmvserv_task_X",
        "WMAgent_SubTaskName": "/pdmvserv_task_X/Step1",
        "Owner": "cmst1",
        "RemoteUserCpu": 3000,
        "RemoteSysCpu": 0,
        "RemoteWallClockTime": 3600,
        "RequestCpus": 1,
    }
    base.update(overrides)
    return base


def test_watchdog_kill_recorded_as_failure_in_prod_and_global():
    s = State()
    s.update_exit_codes([
        _prod_job(),
        _prod_job(ExitCode=228),  # watchdog kill, cmsRun Chirp 0
    ])
    prod = s.exit_codes["prodview"]["pdmvserv_task_X"]
    (codes,) = prod.values()
    assert codes == {"0": 1, "50660": 1}
    gv = s.exit_codes["globalview"]["cmst1/pdmvserv_task_X"]
    (gcodes,) = gv.values()
    assert gcodes == {"0": 1, "50660": 1}
    # Proc Eff: the killed job's slot time is not successful
    (eff,) = s.efficiency["prodview"]["pdmvserv_task_X"].values()
    assert eff["slot_ok"] == 3600
    assert eff["slot_all"] == 7200
