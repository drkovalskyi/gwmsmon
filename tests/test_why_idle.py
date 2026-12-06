"""Why high-priority idle jobs do not start (gwmsmon.why_idle).

The attribute checks reproduce what WMAgent jobs' Requirements and the
CMS pilots' START test on the slot (spec-gwmsmon-mcp.md, 5.4, 2026-12-05:
no slot missed against HTCondor's own matching over 203,574 slots).
HTCondor's verdict on the slots that pass is given here as a callable;
the tests run without the HTCondor bindings.
"""

import json

from gwmsmon import config as gw_config
from gwmsmon.state import State
from gwmsmon.why_idle import (
    Pool,
    analyse,
    failed_checks,
    idle_configs,
    parent_name,
    pilot_failed_checks,
)

NOW = 1_800_000_000
P = {"cores": 4, "memory_mb": 8000, "disk_kb": 7_000_000,
     "walltime_min": 750, "sites": ["T2_A", "T2_B", "T3_HPC", "T2_DOWN"]}


def _slot(site="T2_A", type_="Partitionable", cpus=8, memory=16000,
          disk=10_000_000, left=20 * 3600, retire=NOW + 3600, draining=False,
          state="Unclaimed", name="slot1@glidein_1@host", total_cpus=8,
          total_memory=16000, total_disk=10_000_000.0):
    return {"name": name, "site": site, "type": type_, "state": state,
            "cpus": cpus, "memory": memory, "disk": disk, "todie_left": left,
            "retire": retire, "draining": draining, "total_cpus": total_cpus,
            "total_memory": total_memory, "total_disk": total_disk,
            "ad": object()}


def test_failed_checks():
    assert failed_checks(_slot(), P, NOW) == []
    # a dynamic slot takes only jobs of its own size
    assert failed_checks(_slot(type_="Dynamic", cpus=8), P, NOW) == ["cores"]
    assert failed_checks(_slot(type_="Dynamic", cpus=4), P, NOW) == []
    assert failed_checks(_slot(cpus=2), P, NOW) == ["cores"]
    assert failed_checks(_slot(memory=4000, disk=1), P, NOW) == ["memory", "disk"]
    # the job must end before the pilot does; 750 min = 12.5 h
    assert failed_checks(_slot(left=12 * 3600), P, NOW) == ["walltime"]
    assert failed_checks(_slot(left=None), P, NOW) == ["walltime"]
    assert failed_checks(_slot(retire=NOW - 1), P, NOW) == ["retiring"]
    assert failed_checks(_slot(retire=None), P, NOW) == []
    # START wants SiteWMS_WN_Draining is false: undefined fails too
    assert failed_checks(_slot(draining=None), P, NOW) == ["draining"]


def test_pilot_failed_checks():
    assert pilot_failed_checks(_slot(cpus=0, memory=0), P, NOW) == []
    assert pilot_failed_checks(_slot(type_="Static", total_cpus=1,
                                     total_memory=3000), P, NOW) \
        == ["cores", "memory"]
    assert pilot_failed_checks(_slot(left=3600), P, NOW) == ["walltime"]


def test_analyse():
    by_site = {
        # a3: all of its cores in use; a6: a busy dynamic slot of 8 cores
        "T2_A": [_slot(name="a1"), _slot(name="a2", state="Claimed"),
                 _slot(name="a3", cpus=2), _slot(name="a4"),
                 _slot(name="a5"),
                 _slot(name="a6", type_="Dynamic", state="Claimed"),
                 _slot(name="a7", type_="Static", total_cpus=1, cpus=1)],
        "T2_B": [_slot(site="T2_B", name="b1", memory=1000)],
        "T2_C": [_slot(site="T2_C", name="c1")],   # not in the job's list
    }
    verdict = {"a4": False, "a5": None}   # HTCondor: refused, unknown
    out = analyse(P, by_site, NOW, running_sites={"T3_HPC"},
                  match=lambda s: verdict.get(s["name"], True))
    assert out["slots_at_sites"] == 8
    assert out["ruled_out_at_sites"]["cores"] == 3   # a3, a6, a7
    # whatever runs on them, only the 1-core static pilot cannot take it
    assert out["pilots_at_sites"] == 7
    assert out["pilots_ruled_out"]["cores"] == 1
    # b1's memory is in use now, but its pilot has 16 GB in all
    assert out["pilots_ruled_out"]["memory"] == 0
    assert out["pilots_could_fit"] == 6
    assert out["ruled_out_at_sites"]["memory"] == 1
    assert out["rejected_by_matching"] == 1
    assert out["slots_fit"] == 3 and out["unchecked"] == 1
    assert out["slots_fit_free"] == 2   # a1 and a5; a2 is claimed
    # [fitting, free, jobs the free ones hold]; a2 is busy: apart
    assert out["fit_by_site"] == {"T2_A": [3, 2, 2]}
    assert out["slots_fit_busy"] == 1 and out["free_jobs"] == 2
    # production runs at T3_HPC but its slots are in a pool not read
    assert out["sites_not_visible"] == ["T3_HPC"]
    assert out["sites_without_slots"] == ["T2_DOWN"]


def test_a_pilot_is_counted_once_by_its_largest_slot():
    # a CMS pilot: its partitionable slot, a busy dynamic slot carved out
    # of it, and the 1-core static I/O slots beside it (live, 2026-12-05:
    # counted as pilots, they halved the share of pilots that could fit)
    io = dict(type_="Static", cpus=1, memory=3000, total_cpus=1,
              total_memory=3000)
    by_site = {"T2_A": [
        _slot(name="slot1@glidein_1@host1"),
        _slot(name="slot1_1@glidein_1@host1", type_="Dynamic", cpus=4,
              state="Claimed"),
        _slot(name="slot2@glidein_1@host1", **io),
        _slot(name="slot3@glidein_1@host1", **io),
        # a pilot of 1-core static slots only: it cannot take 4 cores
        _slot(name="slot1@host2", **io),
        _slot(name="slot2@host2", **io),
    ]}
    out = analyse(P, by_site, NOW)
    assert out["slots_at_sites"] == 6
    assert out["pilots_at_sites"] == 2
    assert out["pilots_could_fit"] == 1
    assert out["pilots_ruled_out"]["cores"] == 1
    assert out["pilots_ruled_out"]["memory"] == 1


def test_parent_name():
    assert parent_name("slot1_12@glidein_7_123@wn.example") == \
        "slot1@glidein_7_123@wn.example"
    assert parent_name("slot2@glidein_7_123@wn.example") == \
        "slot2@glidein_7_123@wn.example"


def test_cache_drops_unused_expressions(tmp_path):
    path = tmp_path / "cache.json"
    path.write_text(json.dumps({
        "exprs": ["old START", "START b", "MICRO c"],
        "refs": {"0": ["X"], "1": ["Cpus"], "2": ["Microarch"]},
        "jobrefs": {"1": ["DESIRED_Sites"]},
        "slots": {"slot1@g@h": [1, 2], "slot1@g2@h": [1, -1]},
        "sites": {"T2_A": {"full": NOW, "since": NOW}}}))
    pool = Pool(None, None, [], str(path))
    pool.save()
    c = json.loads(path.read_text())
    assert c["exprs"] == ["START b", "MICRO c"]
    assert c["slots"] == {"slot1@g@h": [0, 1], "slot1@g2@h": [0, -1]}
    assert c["refs"] == {"0": ["Cpus"], "1": ["Microarch"]}
    # an expression without them keeps none: looked up at the next run
    assert c["jobrefs"] == {"0": ["DESIRED_Sites"]}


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


def test_idle_configs(tmp_path):
    lines = ["[htcondor]", "pool = test-collector.local:9618"]
    for view in ("prodview", "analysisview", "globalview",
                 "poolview", "factoryview"):
        (tmp_path / view).mkdir()
        lines += [f"[{view}]", f"basedir = {tmp_path / view}"]
    (tmp_path / "gwmsmon.conf").write_text("\n".join(lines))
    cfg = gw_config.load(str(tmp_path / "gwmsmon.conf"))
    s = State()
    s.update([_job("HighReq", "Proc", 110000, 1, 8, "T2_A,T2_B")] * 3
             + [_job("HighReq", "Proc", 110000, 2, 8, "T2_A,T2_B", "T2_A")]
             # merges idle: special jobs are not asked about
             + [_job("HighReq", "Proc/Merge", 40_110_000, 1, 1, "T2_A")]
             + [_job("LowReq", "Proc", 80000, 1, 4, "T2_A")]   # below 85000
             + [_job("Busy", "Proc", 130000, 2, 4, "T2_A", "T2_A")],  # no idle
             summary_ads={}, factory_data={})
    s.flush_snapshot(cfg)
    out = idle_configs(str(tmp_path / "prodview"))
    assert len(out) == 1
    g = out[0]
    assert g["request"] == "HighReq" and g["priority"] == 110000
    assert g["subtask"] == "/HighReq/Proc"
    assert (g["cores"], g["memory_mb"], g["walltime_min"]) == (8, 2000, 600)
    assert g["sites"] == ["T2_A", "T2_B"]
    assert g["schedds"] == {"vocms0100.cern.ch": 3}
    assert (g["idle_jobs"], g["running_jobs"]) == (3, 1)


# --- job lookups (audit 2026-12-05) ---

def _fake_schedd_jobs(name, collectors, tasks):
    """Stands in for why_idle._schedd_jobs in the forked workers."""
    import time as _t
    if name == "bad":
        return {"error": "connection refused"}
    if name == "hung":
        _t.sleep(60)
    return {"found": {i: f"[ ClusterId = 1; ProcId = {i} ]"
                      for i, _c, _s in tasks}, "missing": []}


def _cfg(request, schedds):
    return {"request": request, "subtask": f"/{request}/T", "cores": 4,
            "memory_mb": 0, "walltime_min": 0, "sites": ["T2_A"],
            "schedds": schedds}


def test_find_jobs_falls_back_and_keeps_its_deadline(monkeypatch):
    import time as _t

    from gwmsmon import why_idle
    monkeypatch.setattr(why_idle, "_schedd_jobs", _fake_schedd_jobs)
    t0 = _t.monotonic()
    found, skipped, errors = why_idle.find_jobs(
        [_cfg("R1", {"bad": 10, "ok": 5}), _cfg("R2", {"hung": 3}),
         _cfg("R3", {"ok": 1})], ["coll"], deadline=3)
    assert _t.monotonic() - t0 < 30
    assert sorted(found) == [0, 2]
    assert found[0][0] == "ok"                  # the next schedd after "bad"
    assert "did not answer" in skipped[1]
    assert any(e.startswith("bad:") for e in errors)


def test_job_sites_as_the_collector_groups_them():
    from gwmsmon.why_idle import job_sites
    assert job_sites("['T2_CH_CERN', 'T1_US_FNAL']") == ["T1_US_FNAL",
                                                        "T2_CH_CERN"]
    assert job_sites("T2_B,T2_A") == ["T2_A", "T2_B"]
    assert job_sites(None) == []


def test_repair_reads_the_pilots_the_cache_misses(tmp_path):
    pool = Pool(None, None, [], str(tmp_path / "c.json"))
    pool.cache["slots"] = {"slot1@known@h": [0, -1]}
    read = []
    pool._read_exprs = read.append
    pool._complete_refs = lambda: None
    n = pool.repair([
        {"name": "slot1@known@h", "type": "Partitionable"},
        {"name": "slot1@new@h", "type": "Partitionable"},
        {"name": "slot1_3@new@h", "type": "Dynamic"},     # its parent's
        {"name": 'slot1@bad"name', "type": "Static"}])    # not in a query
    assert n == 1
    assert read == ['stringListMember(Name, "slot1@new@h")']


def test_what_ifs_by_attribute_checks():
    from gwmsmon.why_idle import what_ifs
    p = {"cores": 8, "memory_mb": 20000, "disk_kb": 1, "walltime_min": 750,
         "sites": ["T2_A"]}
    by_site = {"T2_A": [
        _slot(name="p1@a", cpus=8, memory=16000, total_cpus=8,
              total_memory=16000),
        _slot(name="p2@b", cpus=4, memory=8000, total_cpus=4,
              total_memory=8000),
        _slot(name="p3@c", cpus=8, memory=32000, total_cpus=8,
              total_memory=32000, left=8 * 3600),
    ]}
    out = what_ifs(p, by_site, NOW, peak_mb=10000)
    assert out["attribute_checks_now"]["slots_fit"] == 0
    v = {x["change"].split(":")[0]: x for x in out["variants"]}
    # the measured peak and 20%: 12,000 MB fits p1 (p3 ends too soon)
    assert v["memory 12000 MB"]["params"] == {"memory_mb": 12000}
    assert v["memory 12000 MB"]["more_slots_fit"] == 1
    assert v["memory 2000 MB per core"]["params"] == {"memory_mb": 16000}
    half = v["4 cores, the same memory per core"]
    assert half["params"] == {"cores": 4, "memory_mb": 10000}
    assert half["slots_fit"] == 1        # p1; p2 lacks memory
    # half the wall time: p3 (8 h left) still fails memory? no, 32 GB fits
    assert v["half the wall time"]["slots_fit"] == 1
    # no peak known, no memory-to-peak variant
    assert not any(x["change"].startswith("memory 1")
                   for x in what_ifs(p, by_site, NOW)["variants"])


def test_history_appends_and_forgets(tmp_path):
    import time

    from gwmsmon.why_idle import HISTORY_DIR, append_history
    now = int(time.time())     # files are forgotten by their mtime
    reqs = {"Req_A": {"priority": 110000, "configurations": [{"cores": 4}]}}
    append_history(str(tmp_path), now, reqs)
    append_history(str(tmp_path), now + 1800, reqs)
    path = tmp_path / HISTORY_DIR / "Req_A.jsonl"
    lines = [json.loads(x) for x in path.read_text().splitlines()]
    assert [x["t"] for x in lines] == [now, now + 1800]
    append_history(str(tmp_path), now + 30 * 86400, {})
    assert not path.exists()


def test_pilot_inventory_and_more_sites():
    from gwmsmon.why_idle import largest_pilots, more_sites, pilot_inventory
    io = dict(type_="Static", cpus=1, memory=3000, total_cpus=1,
              total_memory=3000)
    slots = [
        _slot(name="slot1@g1@h1", site="T2_A", total_cpus=8,
              total_memory=16000, cpus=4),
        dict(_slot(name="slot2@g1@h1", site="T2_A", **io), type_id=3),
        _slot(name="slot1_1@g1@h1", site="T2_A", type_="Dynamic", cpus=4,
              state="Claimed"),
        _slot(name="slot1@g2@h2", site="T2_FAR", total_cpus=8,
              total_memory=16000, cpus=8),
        _slot(name="slot1@g3@h3", site="T2_FAR", total_cpus=8,
              total_memory=16000, cpus=0, state="Claimed"),
        _slot(name="slot1@g4@h4", site="T2_SMALL", total_cpus=2,
              total_memory=4000, cpus=2),
    ]
    pilots = largest_pilots(slots)
    assert {s: len(v) for s, v in pilots.items()} == {
        "T2_A": 1, "T2_FAR": 2, "T2_SMALL": 1}
    inv = pilot_inventory(slots, pilots, NOW)
    a = inv["sites"]["T2_A"]
    assert a["pilots"] == 1 and a["cores"] == 8 and a["io_slots"] == 1
    assert a["free_cores"] == 4          # the partitionable slot's rest
    assert inv["totals"]["pilots"] == 4 and inv["totals"]["sites"] == 3
    # a 4-core job that may run at T2_A only: two pilots at T2_FAR could
    # take it, one has the room now; T2_SMALL's are too small
    p = dict(P, sites=["T2_A"])
    m = more_sites(p, pilots, NOW)
    assert m["pilots_could_fit"] == 2 and m["with_room_free_now"] == 1
    assert m["by_site"] == {"T2_FAR": {"pilots": 2, "free_now": 1}}


def test_free_capacity_in_jobs_io_slots_and_pilot_matching():
    """A free 100-core pilot holds many 4-core jobs; an I/O slot takes
    only jobs that ask for one; a pilot HTCondor refuses even when empty
    cannot take the job (review 2026-12-06)."""
    p = dict(P, disk_kb=1_000_000, io_slots=0)
    big = _slot(name="slot1@g@big", cpus=100, memory=200_000,
                disk=100_000_000, total_cpus=100, total_memory=200_000,
                total_disk=100_000_000)
    io = dict(_slot(name="slot2@g@big", type_="Static", cpus=1,
                    memory=3000, total_cpus=1, total_memory=3000),
              type_id=3)
    other = _slot(name="slot1@g@other")
    out = analyse(dict(p, cores=1, memory_mb=2000), {"T2_A": [big, io]}, NOW)
    # the I/O slot is not a slot for a job that asks for none
    assert out["slots_at_sites"] == 1 and out["slots_fit"] == 1
    out = analyse(p, {"T2_A": [big, other]}, NOW,
                  pilot_match=lambda s: s["name"] != "slot1@g@other")
    assert out["free_jobs"] == 25 + 2    # 100 cores / 4; 8 / 4
    assert out["pilots_could_fit"] == 1
    assert out["pilots_refused_by_matching"] == 1
