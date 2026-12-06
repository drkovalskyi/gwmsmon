"""What the collector works out from its snapshot over time (spec
gwmsmon-mcp.md, section 6), with no query of its own:

- M12, history: each cycle's production cores per site, schedd,
  campaign and priority block, kept on disk (5-minute rows for 30
  days, hourly ones for years: the in-memory series keep 3.5 days and
  30), each one's normal by hour of the week, and each request's life
  (how long it ran, the cores it used) once it leaves the pool.
- M5, drops: running cores far below their normal, by site, schedd and
  request.
- M6, requests whose jobs all left the pool, kept in view for a day.
- M3, idle work whose sites all run nothing.
- M1, free cores by site and why they stay free, from the unclaimed
  slots the collector reads each cycle.

Files, in prodview's basedir: history/{5min,hourly}/<entity>.tsv,
history/normals.json, history/request_life.json,
history/finished_requests.jsonl, drops.json, stuck.json,
free_cores.json.
"""

import json
import logging
import os
import re
import statistics
import time

from gwmsmon.state import SPECIAL_JOB_PRIO, _atomic_json

log = logging.getLogger(__name__)

HISTORY_DIR = "history"
FIVE_MIN_KEEP = 30 * 86400
HOURLY_KEEP = 5 * 365 * 86400
NORMAL_WEEKS = 4             # values kept per hour of the week
WEEK_HOURS = 7 * 24
# Drops (M5): running cores under DROP_SHARE of their normal, by at
# least the cores below; the normal is the median of the same hour of
# the week when two weeks are known, else of the last 24 hours (sites,
# schedds) or 6 hours (requests)
DROP_SHARE = 0.5
DROP_MIN_CORES = {"site": 1000, "schedd": 1000, "request": 500}
RECENT_POINTS = {"site": 288, "schedd": 288, "request": 72}
LEFT_KEEP = 86400            # M6: requests that left, kept in view
# a request counts as left after no job of it has been in the pool this
# long: tail requests have gaps between batches of merge, cleanup and
# log-collect jobs, and a failed schedd query hides jobs for a cycle
LEFT_AFTER = 6 * 3600
CYCLE_GAP_MAX = 900          # core-hours: a longer gap counts this long
# Free cores (M1): unclaimed slots by shape. I/O slots (SlotTypeID 3,
# 1 core, only for jobs that ask for I/O slots) are counted apart
IO_SLOT_TYPE = 3
LEFT_HOURS_CAP = 72
FREE_REASONS = {"cores": "too_few_cores", "memory": "too_little_memory",
                "walltime": "pilot_ends_too_soon"}

KEYS = {
    "_summary": ("CpusInUse", "CpusPending", "Running", "MatchingIdle",
                 "FreeCpus"),
    "site": ("ProdCpus", "ProdIdleCpus", "AllCpus", "AnaCpus", "T0Cpus",
             "FreeCpus"),
    "schedd": ("CpusInUse", "CpusPending"),
    "campaign": ("CpusInUse", "CpusPending"),
    "priority": ("CpusInUse", "CpusPending"),
}
DROP_KEY = {"_summary": "CpusInUse", "site": "ProdCpus",
            "schedd": "CpusInUse"}
_SAFE = re.compile(r"^[A-Za-z0-9._@-]+$")


def campaign_of(meta):
    """A request's campaign: its first step's. The collector takes the
    request's metadata from its first step's main jobs (a TaskChain job
    names only its own step's campaign); the comma split is for older
    jobs that listed every step's."""
    name = str(meta.get("CMS_CampaignName") or "")
    return name.split(",", 1)[0].strip() or None


def kind_of(entity):
    return entity.split(":", 1)[0]


def entity_file(entity):
    return entity.replace(":", "_").replace("/", "_") + ".tsv"


# --- Free cores (M1) ---

def free_shape(ad_values, now):
    """(cores, memory MB, minutes left, io) of an unclaimed slot, from the
    plain values query_unclaimed_by_tier reads. MB and minutes, not whole
    GB and hours: the checks against jobs are exact (review 2026-12-06)."""
    cpus = ad_values.get("Cpus") or 0
    mem = ad_values.get("Memory") or 0
    todie, mct = ad_values.get("GLIDEIN_ToDie"), ad_values.get("MyCurrentTime")
    left = (todie - mct) if isinstance(todie, (int, float)) \
        and isinstance(mct, (int, float)) else 0
    # a retiring pilot (past GLIDEIN_ToRetire) takes no new job
    retire = ad_values.get("GLIDEIN_ToRetire")
    if isinstance(retire, (int, float)) and isinstance(mct, (int, float)) \
            and mct >= retire:
        left = 0
    minutes = max(0, min(LEFT_HOURS_CAP * 60, int(left // 60)))
    io = ad_values.get("SlotTypeID") == IO_SLOT_TYPE
    return (int(cpus) if isinstance(cpus, (int, float)) else 0,
            int(mem) if isinstance(mem, (int, float)) else 0,
            minutes, io)


def add_free_slot(by_site, site, shape):
    s = by_site.setdefault(site or "unknown", {"slots": 0, "cores": 0,
                                               "io_slots": 0, "shapes": {}})
    cpus, mem_mb, minutes, io = shape
    if io:
        s["io_slots"] += 1
        return
    if cpus <= 0:      # a partitionable slot with all of its cores in use
        return
    s["slots"] += 1
    s["cores"] += cpus
    k = f"{cpus}|{mem_mb}|{minutes}"
    s["shapes"][k] = s["shapes"].get(k, 0) + 1


def idle_configs_by_site(workflows):
    """{site: [(cores, memory MB, wall time min, idle jobs)]} of the idle
    production jobs that may run there, from the snapshot's per-subtask
    configurations."""
    out = {}
    for _req, subtasks in workflows.items():
        for st_name, st in subtasks.items():
            if st_name.startswith("_") or not isinstance(st, dict):
                continue
            for c in st.get("_debug", {}).values():
                idle = c.get("MatchingIdle", 0)
                if not idle:
                    continue
                cfg = (c.get("Cpus") or 1, c.get("Memory") or 0,
                       c.get("WallTime") or 0, idle)
                for site in (c.get("DesiredSites") or "").split(","):
                    if site:
                        out.setdefault(site, []).append(cfg)
    return out


def _failed(shape_key, config):
    """The checks a job configuration fails on a free slot's shape."""
    cpus, mem_mb, minutes = (int(x) for x in shape_key.split("|"))
    cores, memory, walltime = config[:3]
    return [k for k, bad in (
        ("cores", cores > cpus),
        ("memory", memory > mem_mb),
        ("walltime", walltime > minutes
         and minutes < LEFT_HOURS_CAP * 60)) if bad]


def why_free(shape_key, configs):
    """Why free cores of this shape stay free: fits_idle_jobs,
    no_idle_job, or the check that rules out the most idle jobs."""
    if not configs:
        return "no_idle_job"
    against = {"cores": 0, "memory": 0, "walltime": 0}
    for config in configs:
        failed = _failed(shape_key, config)
        if not failed:
            return "fits_idle_jobs"
        for k in failed:
            against[k] += config[3]
    return FREE_REASONS[max(against, key=against.get)]


def free_cores(free_by_site, workflows, now, missing=()):
    """Free cores by site and why they stay free. Cores of shapes an idle
    job fits count as fits_idle_jobs only up to the cores of the idle
    jobs that fit them; the rest is not_enough_idle_work (3,212 free cores
    were counted as fitting 7 idle cores at a site, 2026-12-06)."""
    configs = idle_configs_by_site(workflows)
    sites = {}
    totals = {"free_cores": 0, "free_slots": 0, "io_slots": 0,
              "by_reason": {}}
    for site, s in free_by_site.items():
        idle = configs.get(site, [])
        by_reason = {}
        fit_cores, fitting = 0, set()
        for k, n in s["shapes"].items():
            cores = int(k.split("|")[0]) * n
            fit = {i for i, c in enumerate(idle) if not _failed(k, c)}
            if fit:
                fit_cores += cores
                fitting |= fit
                continue
            why = why_free(k, idle)
            by_reason[why] = by_reason.get(why, 0) + cores
        if fit_cores:
            work = sum(idle[i][3] * idle[i][0] for i in fitting)
            by_reason["fits_idle_jobs"] = min(fit_cores, work)
            if fit_cores > work:
                by_reason["not_enough_idle_work"] = fit_cores - work
        sites[site] = {
            "free_cores": s["cores"], "free_slots": s["slots"],
            "io_slots": s["io_slots"],
            "idle_production_jobs_may_run": sum(c[3] for c in idle),
            "idle_production_cores_may_run": sum(c[3] * c[0] for c in idle),
            "free_cores_by_reason": dict(sorted(by_reason.items(),
                                                key=lambda kv: -kv[1])),
        }
        totals["free_cores"] += s["cores"]
        totals["free_slots"] += s["slots"]
        totals["io_slots"] += s["io_slots"]
        for k, v in by_reason.items():
            totals["by_reason"][k] = totals["by_reason"].get(k, 0) + v
    out = {"updated": int(now), "totals": totals,
           "sites": dict(sorted(sites.items(),
                                key=lambda kv: -kv[1]["free_cores"]))}
    if missing:
        # their slots are not counted: the figures are partial
        out["collectors_not_read"] = list(missing)
    return out


# --- Stuck work (M3) ---

def stuck(workflows, site_cpus_cat, now):
    """Idle production work whose sites all run nothing, grouped by its
    site list."""
    running = {s for s, cats in site_cpus_cat.items()
               if any(v for v in cats.values())}
    groups = {}
    for req, subtasks in workflows.items():
        # the request's priority is its main jobs': special jobs keep the
        # JobPrio they had when they were created, before any change
        prios = [st.get("_priority", {}).get("_min", 0)
                 for k, st in subtasks.items()
                 if not k.startswith("_") and isinstance(st, dict)]
        main = [p for p in prios if p < SPECIAL_JOB_PRIO]
        req_prio = int(min(main) if main else
                       min(prios, default=0) % SPECIAL_JOB_PRIO)
        for st_name, st in subtasks.items():
            if st_name.startswith("_") or not isinstance(st, dict):
                continue
            prio = st.get("_priority", {}).get("_min", 0)
            for c in st.get("_debug", {}).values():
                idle = c.get("MatchingIdle", 0)
                sites = [x for x in (c.get("DesiredSites") or "").split(",")
                         if x]
                if not idle or not sites or any(s in running for s in sites):
                    continue
                g = groups.setdefault(",".join(sites), {
                    "sites": sites, "idle_jobs": 0, "idle_cores": 0,
                    "requests": {}})
                g["idle_jobs"] += idle
                g["idle_cores"] += c.get("CpusPending", 0)
                r = g["requests"].setdefault(req, {
                    "priority": req_prio,
                    "idle_jobs": 0, "idle_cores": 0, "special": False})
                r["idle_jobs"] += idle
                r["idle_cores"] += c.get("CpusPending", 0)
                r["special"] = r["special"] or prio >= SPECIAL_JOB_PRIO
    out = sorted(groups.values(), key=lambda g: -g["idle_cores"])
    for g in out:
        g["requests"] = dict(sorted(g["requests"].items(),
                                    key=lambda kv: -kv[1]["idle_cores"]))
    return {"updated": int(now), "groups": out}


# --- History, normals, drops, request lives ---

def _median(xs):
    return statistics.median(xs) if xs else None


class Trends:
    """Kept by the collector across cycles; its state is on disk."""

    def __init__(self, basedir):
        self.basedir = basedir
        self.dir = os.path.join(basedir, HISTORY_DIR)
        for sub in ("5min", "hourly"):
            os.makedirs(os.path.join(self.dir, sub), exist_ok=True)
        self.normals = self._load("normals.json", {})
        self.life = self._load("request_life.json", {})
        # kept on disk each cycle, so a restart neither empties the
        # current hour nor resets the drops' "normal" and "since"
        st = self._load("trends_state.json", {})
        self.hour = st.get("hour")
        self.hour_sums = st.get("hour_sums", {})
        self.hour_cycles = st.get("hour_cycles", 0)
        # entity -> [[t, value of its drop key], ...]
        self.recent = {e: [p for p in v if isinstance(p, list)]
                       for e, v in st.get("recent", {}).items()}
        self.drop_since = st.get("drop_since", {})
        self.last_trim = 0
        self.prev_t = st.get("prev_t")
        # when gwmsmon began following requests: a request first seen
        # then was already running, so its time in the pool is unknown
        self.tracking_start = st.get("tracking_start") or min(
            (r.get("first_seen", time.time()) for r in self.life.values()),
            default=None)

    def _load(self, name, default):
        try:
            with open(os.path.join(self.dir, name)) as f:
                return json.load(f)
        except (OSError, ValueError):
            return default

    # rows of this cycle
    @staticmethod
    def rows(snap, free_by_site):
        pv = snap.get("prodview", {})
        out = {}
        t = pv.get("totals", {})
        out["_summary"] = {k: t.get(k, 0) for k in KEYS["_summary"]
                           if k != "FreeCpus"}
        out["_summary"]["FreeCpus"] = sum(
            s.get("cores", 0) for s in free_by_site.values())
        cats = snap.get("_site_cpus_cat", {})
        prod_sites = pv.get("sites", {})
        for site in set(cats) | set(prod_sites) | set(free_by_site):
            if not _SAFE.match(site or ""):
                continue
            c = cats.get(site, {})
            p = prod_sites.get(site, {})
            out["site:" + site] = {
                "ProdCpus": p.get("CpusInUse", 0),
                "ProdIdleCpus": p.get("CpusPending", 0),
                "AllCpus": sum(c.values()),
                "AnaCpus": c.get("analysis", 0),
                "T0Cpus": c.get("tier0", 0),
                "FreeCpus": free_by_site.get(site, {}).get("cores", 0)}
        for sd, c in pv.get("schedds", {}).items():
            if _SAFE.match(sd):
                out["schedd:" + sd] = {k: c.get(k, 0)
                                       for k in KEYS["schedd"]}
        for block, c in pv.get("priorities", {}).items():
            out["priority:" + block] = {k: c.get(k, 0)
                                        for k in KEYS["priority"]}
        camp = {}
        for _req, subtasks in pv.get("workflows", {}).items():
            name = campaign_of(subtasks.get("_metadata", {}))
            if not name or not _SAFE.match(name):
                continue
            c = camp.setdefault("campaign:" + name, {"CpusInUse": 0,
                                                     "CpusPending": 0})
            for st_name, st in subtasks.items():
                if st_name.startswith("_") or not isinstance(st, dict):
                    continue
                s = st.get("Summary", {})
                c["CpusInUse"] += s.get("CpusInUse", 0)
                c["CpusPending"] += s.get("CpusPending", 0)
        out.update(camp)
        return out

    def _append(self, sub, entity, t, values):
        path = os.path.join(self.dir, sub, entity_file(entity))
        keys = KEYS[kind_of(entity)]
        new = not os.path.exists(path)
        with open(path, "a") as f:
            if new:
                f.write("t\t" + "\t".join(keys) + "\n")
            f.write(str(int(t)) + "\t" + "\t".join(
                str(round(values.get(k, 0), 1)) for k in keys) + "\n")

    def update(self, snap, free_by_site, now):
        now = int(now)
        if self.tracking_start is None:
            self.tracking_start = now
        rows = self.rows(snap, free_by_site)
        for entity, values in rows.items():
            self._append("5min", entity, now, values)
        self._hourly(rows, now)
        drops = self._drops(rows, snap, now)
        left = self._life(snap, now)
        _atomic_json(os.path.join(self.basedir, "left_pool.json"),
                     {"updated": now, "keep_seconds": LEFT_KEEP,
                      "left_after_seconds": LEFT_AFTER,
                      "tracking_start": int(self.tracking_start),
                      "requests": left})
        if now - self.last_trim > 86400:
            self._trim(now)
            self.last_trim = now
        self.prev_t = now
        _atomic_json(os.path.join(self.dir, "trends_state.json"), {
            "hour": self.hour, "hour_sums": self.hour_sums,
            "hour_cycles": self.hour_cycles, "recent": self.recent,
            "drop_since": self.drop_since, "prev_t": self.prev_t,
            "tracking_start": int(self.tracking_start)})
        return drops, left

    def _hourly(self, rows, now):
        hour = now // 3600 * 3600
        if self.hour is not None and hour != self.hour:
            self._close_hour()
        self.hour = hour
        self.hour_cycles += 1
        for entity, values in rows.items():
            sums = self.hour_sums.setdefault(entity, {})
            for k, v in values.items():
                s = sums.setdefault(k, [0, 0])
                s[0] += v
                s[1] += 1

    def _close_hour(self):
        """Write the hour that ended: each entity's means and normals."""
        if self.hour_sums:
            how = str(int(self.hour // 3600 + 72) % WEEK_HOURS)  # Monday 0
            # over every cycle of the hour: an entity absent from a cycle
            # (a campaign, schedd or quiet site) counts 0 there, not as
            # missing (its 2 active hours are not its daily mean)
            cycles = max(self.hour_cycles, 1)
            for entity, sums in self.hour_sums.items():
                means = {k: v[0] / cycles for k, v in sums.items() if v[1]}
                self._append("hourly", entity, self.hour, means)
                dk = DROP_KEY.get(kind_of(entity))
                if dk in means:
                    vals = self.normals.setdefault(entity, {}).setdefault(
                        how, [])
                    vals.append(round(means[dk]))
                    del vals[:-NORMAL_WEEKS]
            _atomic_json(os.path.join(self.dir, "normals.json"),
                         self.normals)
        self.hour_sums = {}
        self.hour_cycles = 0

    def _drops(self, rows, snap, now):
        """Running cores far below normal (M5). Sites and schedds known
        before and absent now count 0 (a schedd whose query fails, a site
        whose pilots are all gone); requests only while they have idle
        main jobs (one that is finishing or has left is not held back)."""
        how = str(int(now // 3600 + 72) % WEEK_HOURS)
        values = {}
        for entity, v in rows.items():
            kind = kind_of(entity)
            if kind in ("site", "schedd"):
                values[entity] = (kind, v[DROP_KEY[kind]])
        for entity in self.recent:
            kind = kind_of(entity)
            if kind in ("site", "schedd") and entity not in values:
                values[entity] = (kind, 0)
        for req, subtasks in snap.get("prodview", {}).get(
                "workflows", {}).items():
            cores = idle_main = 0
            for k, st in subtasks.items():
                if k.startswith("_") or not isinstance(st, dict):
                    continue
                summ = st.get("Summary", {})
                cores += summ.get("CpusInUse", 0)
                if st.get("_priority", {}).get("_min", 0) < SPECIAL_JOB_PRIO:
                    idle_main += summ.get("CpusPending", 0)
            values["request:" + req] = ("request", cores, idle_main)
        out = []
        for entity, val in values.items():
            kind, v = val[0], val[1]
            recent = self.recent.setdefault(entity, [])
            weekly = self.normals.get(entity, {}).get(how, [])
            if len(weekly) >= 2:
                normal, basis = _median(weekly), (
                    f"same hour of the week, {len(weekly)} weeks")
            else:
                normal = _median([x[1] for x in recent])
                hours = (now - recent[0][0]) / 3600 if recent else 0
                basis = f"last {round(hours, 1):g} hours"
            recent.append([now, v])
            del recent[:-RECENT_POINTS[kind]]
            if not any(x[1] for x in recent):
                del self.recent[entity]
            dropped = (normal is not None and v < DROP_SHARE * normal
                       and normal - v >= DROP_MIN_CORES[kind]
                       and (kind != "request" or val[2] > 0))
            if not dropped:
                self.drop_since.pop(entity, None)
                continue
            since = self.drop_since.setdefault(entity, now)
            out.append({"entity": entity, "running_cores": v,
                        "normal": round(normal), "basis": basis,
                        "since": since})
        # requests that left: no longer followed
        for entity in [e for e in self.recent
                       if e.startswith("request:") and e not in values]:
            del self.recent[entity]
        out.sort(key=lambda d: d["running_cores"] - d["normal"])
        doc = {"updated": now, "share": DROP_SHARE,
               "min_cores": DROP_MIN_CORES, "drops": out}
        _atomic_json(os.path.join(self.basedir, "drops.json"), doc)
        return doc

    def _life(self, snap, now):
        """Each request's life in the pool. One that has had no job in the
        pool for LEFT_AFTER has left: written once to
        finished_requests.jsonl (a later record of the same request
        replaces it on reading) and kept in view for a day (M6)."""
        dt = min(now - self.prev_t, CYCLE_GAP_MAX) if self.prev_t else 0
        live = set()
        for req, subtasks in snap.get("prodview", {}).get(
                "workflows", {}).items():
            live.add(req)
            run = idle = 0
            prios = []
            for k, st in subtasks.items():
                if k.startswith("_") or not isinstance(st, dict):
                    continue
                s = st.get("Summary", {})
                run += s.get("CpusInUse", 0)
                idle += s.get("CpusPending", 0)
                p = st.get("_priority", {}).get("_min")
                if p is not None and p < SPECIAL_JOB_PRIO:
                    prios.append(p)
            meta = subtasks.get("_metadata", {})
            r = self.life.get(req)
            if r is None:
                r = self.life[req] = {
                    "first_seen": now, "core_hours": 0.0,
                    "max_running_cores": 0}
            r.pop("left", None)
            r["last_seen"] = now
            r["core_hours"] = round(r["core_hours"] + run * dt / 3600, 1)
            r["max_running_cores"] = max(r["max_running_cores"], run)
            r["running_cores"], r["idle_cores"] = run, idle
            if prios:
                r["priority"] = int(min(prios))
            # its first step's campaign: a first-step job's value replaces
            # one taken while only later steps' jobs were left
            first_step = meta.get("_rank", [1, 99])[:2] == [0, 2]
            if campaign_of(meta) and (first_step or "campaign" not in r):
                r["campaign"] = campaign_of(meta)
            r.pop("campaigns", None)
            if meta.get("CMS_RequestType"):
                r["request_type"] = meta["CMS_RequestType"]
        left = []
        path = os.path.join(self.dir, "finished_requests.jsonl")
        for req, r in list(self.life.items()):
            if req in live:
                continue
            if not r.get("left"):
                if now - r["last_seen"] < LEFT_AFTER:
                    continue
                r["left"] = r["last_seen"]
                rec = dict(r, request=req,
                           hours_in_pool=round(
                               (r["last_seen"] - r["first_seen"]) / 3600, 1))
                # already running when gwmsmon began following requests:
                # its time in the pool is not known
                if r["first_seen"] - self.tracking_start < 600:
                    rec["first_seen_at_tracking_start"] = True
                rec.pop("running_cores", None)
                rec.pop("idle_cores", None)
                with open(path, "a") as f:
                    f.write(json.dumps(rec) + "\n")
            if now - r["left"] > LEFT_KEEP:
                del self.life[req]
                continue
            left.append(dict(r, request=req))
        _atomic_json(os.path.join(self.dir, "request_life.json"), self.life)
        return sorted(left, key=lambda r: -r["left"])

    def _trim(self, now):
        for sub, keep in (("5min", FIVE_MIN_KEEP), ("hourly", HOURLY_KEEP)):
            d = os.path.join(self.dir, sub)
            for fn in os.listdir(d):
                path = os.path.join(d, fn)
                try:
                    # not written for `keep`: gone (by the clock: the
                    # file times are the clock's)
                    if os.path.getmtime(path) < time.time() - keep:
                        os.remove(path)
                        continue
                    with open(path) as f:
                        lines = f.readlines()
                    cut = now - keep
                    kept = [lines[0]] + [x for x in lines[1:]
                                         if int(x.split("\t", 1)[0]) >= cut]
                    if len(kept) < len(lines):
                        tmp = path + ".tmp"
                        with open(tmp, "w") as f:
                            f.writelines(kept)
                        os.replace(tmp, path)
                except (OSError, ValueError, IndexError):
                    log.warning("history trim failed for %s", path,
                                exc_info=True)


def write_snapshot_files(basedir, snap, free_by_site, now, missing=()):
    """stuck.json (M3) and free_cores.json (M1), from this cycle."""
    pv = snap.get("prodview", {})
    _atomic_json(os.path.join(basedir, "stuck.json"),
                 stuck(pv.get("workflows", {}),
                       snap.get("_site_cpus_cat", {}), now))
    _atomic_json(os.path.join(basedir, "free_cores.json"),
                 free_cores(free_by_site, pv.get("workflows", {}), now,
                            missing))


def read_tsv(path, since=0):
    """{"t": [...], key: [...]} of a history file, rows from `since`."""
    out = None
    try:
        with open(path) as f:
            header = f.readline().rstrip("\n").split("\t")
            out = {k: [] for k in header}
            for line in f:
                parts = line.rstrip("\n").split("\t")
                if len(parts) != len(header) or int(parts[0]) < since:
                    continue
                out["t"].append(int(parts[0]))
                for k, v in zip(header[1:], parts[1:]):
                    out[k].append(float(v))
    except (OSError, ValueError):
        return None
    return out


def weekly_pressure(path, weeks=8):
    """Idle production cores against free cores, week by week (M1), from
    the hourly history of _summary."""
    data = read_tsv(path, since=int(time.time()) - weeks * 7 * 86400)
    if not data or not data["t"]:
        return []
    out = {}
    for i, t in enumerate(data["t"]):
        week = time.strftime("%G-W%V", time.gmtime(t))
        w = out.setdefault(week, {"hours": 0, "idle": 0.0, "free": 0.0,
                                  "running": 0.0})
        w["hours"] += 1
        w["idle"] += data.get("CpusPending", [0] * len(data["t"]))[i]
        w["free"] += data.get("FreeCpus", [0] * len(data["t"]))[i]
        w["running"] += data.get("CpusInUse", [0] * len(data["t"]))[i]
    return [{"week": k, "hours": v["hours"],
             "avg_running_cores": round(v["running"] / v["hours"]),
             "avg_idle_cores": round(v["idle"] / v["hours"]),
             "avg_free_cores": round(v["free"] / v["hours"])}
            for k, v in sorted(out.items())]
