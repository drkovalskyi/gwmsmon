"""MCP server over gwmsmon: all five views (production, analysis,
global, pool, factory), by gwmsmon's own entities: overview, request,
site, schedd, user, list, history and gwmsmon (spec-gwmsmon-mcp.md).
Read-only. It reads the files the collector writes under the views'
basedirs, the same the web application serves, and keeps nothing of
its own.

Transport: MCP's Streamable HTTP, stateless. Each POST carries one
JSON-RPC message and gets one JSON answer; no sessions, no server-sent
events. The official SDK needs Python 3.10 and RHEL9 runs 3.9; a
server that only offers tools needs little of the protocol.
"""

import argparse
import json
import logging
import math
import os
import re
import statistics
import threading
import time
from datetime import datetime, timezone
from urllib.parse import quote, urlsplit

from flask import Flask, Response, request

from gwmsmon import config, load, trends
from gwmsmon.exitcodes import describe as describe_exit_code
from gwmsmon.state import (EXIT_CODE_BUCKET, MEMORY_BUCKETS,
                           SPECIAL_JOB_PRIO, _prio_block, site_tier)

log = logging.getLogger(__name__)

SERVER_VERSION = "1.0"
# Newest first; a client asking for another version gets the newest.
PROTOCOL_VERSIONS = ("2025-11-25", "2025-06-18", "2025-03-26", "2024-11-05")
BASE_URL = "https://cms-gwmsmon.cern.ch"
STALE_SECONDS = 3600
HISTORY_POINTS = 96      # histories are resampled to about this many points
MAX_HOURS = 30 * 24      # series keep hourly points for 30 days
SITES_LISTED = 20        # waiting lists a request's sites up to this many
TOP = 20                 # site: requests listed by running and by idle
CONFIGS_LISTED = 30      # workflow: job configurations listed
FIT_SITES_LISTED = 15    # why_idle: sites with fitting slots listed
WHY_IDLE_STALE = 5400    # why_idle is worked out every 30 minutes
SITE_FILE_STALE = 600    # a site's _sites file older than totals.json by
                         # more: the collector stopped writing it (no jobs)
MAX_BATCH = 10           # JSON-RPC messages in one POST (2025-03-26 batches)
CONCURRENT_CALLS = 4     # tool calls at a time; more wait, then are refused
BUSY_WAIT = 10
# Browsers send Origin; MCP clients like the gateway do not. Pages from
# elsewhere may not use the server (DNS rebinding, drive-by requests).
ALLOWED_ORIGIN_HOSTS = ("cms-gwmsmon.cern.ch", "vocms860.cern.ch",
                        "localhost", "127.0.0.1")

# The reason for idle jobs: gwmsmon's reading of the facts, by these
# rules (_reason), first that applies
JUST_SUBMITTED_HOURS = 1     # idle for less: just submitted
RESTRICTED_SHARE = 0.5       # fewer pilots at its sites could take it: restricted
SCHEDD_LIMIT_SHARE = 0.95    # of MaxJobsRunning: at its limit
SCHEDD_BUSY = 0.95           # RecentDaemonCoreDutyCycle: busy
SCHEDD_TRANSFER = 100        # jobs waiting to send input: transfers hold starts
SCHEDD_HELD_SHARE = 0.5      # of its idle jobs on such schedds: they hold it
PILOTS_QUEUED_SHARE, PILOTS_QUEUED_MIN = 0.2, 100  # queued of running pilots
# Starting: its main running cores rose this much over STARTING_MINUTES,
# by at least half of what ran then
STARTING_MINUTES, STARTING_MIN_CORES = 45, 400
FAIR_SHARE_SHARE = 0.5       # of the free capacity at tiers that stopped it
SHAPE_PILOTS, SHAPE_SLOTS = 0.05, 0.9   # holes rare: see _reason
HOLDERS = (("this_request_production", "this request"),
           ("same_priority_others_production", "same priority"),
           ("higher_priority_production", "higher priority"),
           ("lower_priority_production", "lower priority"),
           ("special_jobs_production", "special jobs"),
           ("analysis", "analysis"), ("tier0", "Tier-0"))
REASON_RULES = (
    "reason is gwmsmon's reading of the facts beside it, by fixed rules on "
    "the slots (not on the request's own idle count, so requests that "
    "share slots read alike), the first that applies, for each "
    "configuration of the idle main jobs (the request's reason is its "
    "largest configuration's): just_submitted (idle under 1 hour); "
    f"starting (its main running cores rose by {STARTING_MIN_CORES} and "
    f"half of what ran {STARTING_MINUTES} minutes ago: it is getting "
    "slots); sites_not_visible (its sites' slots are in pools gwmsmon "
    "does not read: HEPCloud's, the volunteer pool); no_slots_at_sites "
    "(no slots at any of its sites); no_pilot_fits (no pilot there could "
    "take it even empty, by the attribute checks and HTCondor's own "
    f"matching); schedd_holds_jobs (schedds holding "
    f"{SCHEDD_HELD_SHARE:.0%} or more of its idle jobs are at 95% of their "
    "running-job limit, busy at a 95% duty cycle, or have 100 jobs waiting "
    "to send input); then, when free capacity fits it (free_jobs: the "
    "jobs of its shape the free slots it fits hold): fair_share_limited "
    "(its accounting group was stopped by fair share in the last cycle of "
    f"the negotiators of the tiers holding {FAIR_SHARE_SHARE:.0%} or more "
    "of that capacity: their own report); competing_for_free_capacity "
    "(idle jobs of other requests at the same or a higher priority whose "
    "own matching finds free slots at the same sites are at least as many "
    "as free_jobs: they compete for them; HTCondor orders jobs by priority "
    "only within one submitter on one schedd); free_capacity_not_used (it "
    "fitted free capacity in the previous run too, and few compete: not "
    "matched, for reasons gwmsmon does not see); otherwise the capacity "
    "freed since the previous run counts as turnover. Without free "
    "capacity: refused_by_matching (slots pass the attribute checks, and "
    "the pilot's START or the job's Requirements refuse them); "
    "no_slot_fits_now (pilots could take it once free); "
    "fitting_slots_busy (otherwise). details add: what runs at the sites "
    "with fitting slots (whole sites); holes of its size rare (pilots fit "
    "it, slots of its size do not: freed cores go to smaller jobs); "
    "restricted (under half the pilots at its sites could take it); pilots "
    "queued at its sites by the factories gwmsmon reads (at 20% of running "
    "and 100); fair share where a tier's negotiator stopped its group; "
    "sites not visible. not_analysed when why_idle does not cover it. A "
    "reason is given only for requests with idle main jobs.")
SPECIAL_KINDS = {1: "Cleanup", 2: "LogCollect", 4: "Merge"}
_NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*$")

INSTRUCTIONS = (
    "gwmsmon monitors CMS's HTCondor global pool, refreshed every 5 "
    "minutes, in five views: production (WMAgent requests), analysis "
    "(CRAB tasks by user), global (every job by user and accounting "
    "group), pool (the schedds) and factory (the pilots). Read-only, no "
    "verdicts. Start with overview(view); request, site, schedd and user "
    "give one entity (more with include=), list finds and ranks them, "
    "history gives any series, gwmsmon() describes the service. A "
    "request's priority is its main (processing) jobs' JobPrio; special "
    "jobs (Merge, Cleanup, LogCollect) go ahead of every main job by "
    "design and are kept apart. Cores are CPU cores. Every answer "
    "carries data_as_of: data more than an hour old means gwmsmon "
    "stopped collecting; treat it as unknown, not as all-clear. A reason "
    "for idle jobs is gwmsmon's reading by fixed rules, given with the "
    "rule that decided it and every fact it read: judge from the facts, "
    "not from the label alone. Work the agents have not injected into "
    "the pool yet is not here (WMStats has it).")


class ToolError(Exception):
    """A call that cannot be answered; the message says why."""


class Files:
    """prodview's files, and a few of other views' (schedds in poolview,
    pilots in factoryview). The shared ones are parsed once per change."""

    def __init__(self, basedir, views=None):
        self.basedir = basedir
        self.views = views or {}
        self._cache = {}
        self._loading = {}
        self._index = None
        self._lock = threading.Lock()

    def load(self, *parts, required=True, cache=False):
        return self._read(os.path.join(self.basedir, *parts), parts,
                          required, cache)

    def view(self, view, *parts, cache=True):
        """Another view's file, or None."""
        if view not in self.views:
            return None
        return self._read(os.path.join(self.views[view], *parts), parts,
                          False, cache)

    def _read(self, path, parts, required, cache):
        try:
            st = os.stat(path)
        except OSError:   # missing, or not a file name at all
            return self._unavailable(parts, required)
        key = (st.st_mtime_ns, st.st_size)
        if not cache:
            return self._parse(path, parts, required)
        with self._lock:
            hit = self._cache.get(path)
            loading = self._loading.setdefault(path, threading.Lock())
        if hit and hit[0] == key:
            return hit[1]
        # One parse per change, not one per waiting thread: poolview's
        # summary is 31 MB, 110 MB parsed
        with loading:
            with self._lock:
                hit = self._cache.get(path)
            if hit and hit[0] == key:
                return hit[1]
            data = self._parse(path, parts, required)
            if data is not None:
                with self._lock:
                    self._cache[path] = (key, data)
            return data

    def _parse(self, path, parts, required):
        try:
            with open(path) as f:
                return json.load(f)
        except (OSError, ValueError):
            return self._unavailable(parts, required)

    @staticmethod
    def _unavailable(parts, required):
        if required:
            raise ToolError(
                f"gwmsmon's data is not available ({'/'.join(parts)} is "
                "missing or unreadable): treat this as unknown") from None
        return None

    def mtime(self, *parts, view=None):
        """When a file was last written, 0 if missing: the age of data in
        files that carry no "updated" of their own."""
        base = (self.basedir if view in (None, "prodview")
                else self.views.get(view))
        try:
            return int(os.stat(os.path.join(base, *parts)).st_mtime)
        except (OSError, TypeError):
            return 0

    def series(self, entity, cache=False):
        safe = entity.replace("/", "_").replace(":", "_")
        data = self.load("timeseries", safe + ".json", required=False,
                         cache=cache)
        return (data or {}).get("series", {})

    def requests(self):
        """totals.json and {request: _request_summary}, cached with it."""
        totals = self.load("totals.json", cache=True)
        with self._lock:
            hit = self._index
        if hit and hit[0] is totals:
            return totals, hit[1]
        index = {name: _request_summary(subtasks)
                 for name, subtasks in totals.get("workflows", {}).items()}
        with self._lock:
            self._index = (totals, index)
        return totals, index


# --- Helpers ---

def _zero():
    return {"Running": 0, "MatchingIdle": 0, "CpusInUse": 0,
            "CpusPending": 0}


def _counts(d):
    return {"running_jobs": d.get("Running", 0),
            "idle_jobs": d.get("MatchingIdle", 0),
            "running_cores": d.get("CpusInUse", 0),
            "idle_cores": d.get("CpusPending", 0)}


def _kind(job_prio):
    if job_prio < SPECIAL_JOB_PRIO:
        return "main"
    return SPECIAL_KINDS.get(int(job_prio // SPECIAL_JOB_PRIO), "special")


def _subtasks(tree):
    """(name, data) of a request's subtasks, without its _ entries."""
    return [(k, v) for k, v in tree.items()
            if not k.startswith("_") and isinstance(v, dict)]


def _request_summary(subtasks):
    """A request in totals.json: its priority, main and special jobs."""
    main, special = _zero(), _zero()
    main_prios, special_prios = [], []
    for _name, st in _subtasks(subtasks):
        job_prio = st.get("_prio", 0)
        if job_prio >= SPECIAL_JOB_PRIO:
            target = special
            special_prios.append(job_prio % SPECIAL_JOB_PRIO)
        else:
            target = main
            main_prios.append(job_prio)
        for k in target:
            target[k] += st.get(k, 0)
    prios = main_prios or special_prios
    return {"priority": int(min(prios)) if prios else 0,
            "main": main, "special": special}


def _iso(ts):
    return datetime.fromtimestamp(ts, timezone.utc).strftime(
        "%Y-%m-%dT%H:%M:%SZ")


def _freshness(updated, notes):
    age = max(0, int(time.time() - updated)) if updated else None
    if age is None or age > STALE_SECONDS:
        notes.append(
            "gwmsmon's data is "
            + (f"{age / 3600:.1f} hours old" if age is not None
               else "of unknown age")
            + ": the collector may have stopped. Treat this answer as "
            "unknown, not as all-clear.")
    return {"data_as_of": _iso(updated) if updated else None,
            "data_age_seconds": age}


def _url(base, *parts):
    return base + "/prodview/" + "/".join(quote(p, safe="") for p in parts)


def _samples(series, keys):
    """The series as [(t, {key: value})] at every sample time.

    Storage is sparse: a key is stored while non-zero, with a 0 where it
    goes silent and one before it resumes. So a key holds its value
    until its next sample, and is 0 before its first one."""
    times = sorted({t for k in keys for t in series.get(k, {}).get("t", ())})
    cur = dict.fromkeys(keys, 0)
    pos = dict.fromkeys(keys, 0)
    out = []
    for t in times:
        for k in keys:
            pts = series.get(k)
            if not pts:
                continue
            i, tt, vv = pos[k], pts["t"], pts["v"]
            while i < len(tt) and tt[i] <= t:
                cur[k] = vv[i]
                i += 1
            pos[k] = i
        out.append((t, dict(cur)))
    return out


def _resample(samples, now, hours):
    """Values on a grid of about HISTORY_POINTS steps ending at now: the
    last sample at or before each step, None before the first sample."""
    step = max(300, -(-hours * 3600 // HISTORY_POINTS // 300) * 300)
    n = hours * 3600 // step + 1
    grid = [now - (n - 1 - i) * step for i in range(n)]
    out, j, last = [], 0, None
    for g in grid:
        while j < len(samples) and samples[j][0] <= g:
            last = samples[j][1]
            j += 1
        out.append(last)
    return step, grid, out


def _last(series, key):
    """A series' latest value: a key that went silent ends on 0."""
    pts = series.get(key)
    return pts["v"][-1] if pts and pts["v"] else 0


def _main_cores(v):
    """Main jobs' running and idle cores in a request series sample."""
    return (max(0, v.get("CpusInUse", 0) - v.get("SpecialCpusInUse", 0)),
            max(0, v.get("CpusPending", 0) - v.get("SpecialCpusPending", 0)))


_REQUEST_KEYS = ("CpusInUse", "CpusPending", "SpecialCpusInUse",
                 "SpecialCpusPending")


SERIES_KEEP = 30 * 86400    # the collector's series (state.py)


def _waiting_since(samples, share, now):
    """Start of the stretch up to now in which main jobs waited (idle,
    with running cores at most share of running plus idle), and whether
    it reaches back to the series' first sample."""
    since = None
    for t, v in reversed(samples):
        if t > now:
            continue
        run, idle = _main_cores(v)
        if not (idle > 0 and run <= share * (run + idle)):
            break
        since = t
    if since is None:   # no series, or not waiting at its last sample
        return None, False
    # waiting since the series' first sample: longer than shown only if
    # the series reaches back to its retention, not when it begins with
    # the request's first jobs
    kept = now - samples[0][0] >= SERIES_KEEP - 3600
    return since, since == samples[0][0] and kept


def _site_main_prio(site_prios, site):
    return {int(p): c for p, c in site_prios.get(site, {}).get(
        "main", {}).items()}


def _by_prio(d):
    return {str(p): c for p, c in sorted(d.items(), reverse=True)}


def _idle_sites(detail):
    """Sites the main jobs that are idle may run at."""
    sites = set()
    for _name, st in _subtasks((detail or {}).get("subtasks", {})):
        if st.get("_priority", {}).get("_min", 0) >= SPECIAL_JOB_PRIO:
            continue
        for site, c in _subtasks(st):
            if site != "Summary" and c.get("MatchingIdle"):
                sites.add(site)
    return sites


def _site_prios(files, notes):
    data = files.load("site_priorities.json", required=False, cache=True)
    if data is None:
        notes.append("gwmsmon does not record running cores by priority "
                     "at each site yet: cores by priority not given.")
        return None
    return data.get("sites", {})


def _own_main_cores(detail):
    """A request's main jobs' running cores at each site, by JobPrio: a
    request can have main jobs at two priorities."""
    out = {}
    for _name, st in _subtasks((detail or {}).get("subtasks", {})):
        prio = st.get("_priority", {}).get("_min", 0)
        if prio >= SPECIAL_JOB_PRIO:
            continue
        for site, c in _subtasks(st):
            if site != "Summary" and c.get("CpusInUse"):
                by = out.setdefault(site, {})
                by[int(prio)] = by.get(int(prio), 0) + c["CpusInUse"]
    return out


def _schedds_state(files, names):
    """What could keep its schedds from starting jobs (poolview)."""
    ads = (files.view("poolview", "summary.json") or {}).get("schedds", {})
    out = {}
    for name in names:
        a = ads.get(name)
        if a:
            out[name] = {
                "running_jobs": a.get("TotalRunningJobs") or 0,
                "max_jobs_running": a.get("MaxJobsRunning") or 0,
                "duty_cycle": round(a.get("RecentDaemonCoreDutyCycle") or 0,
                                    3),
                "waiting_to_send_input": a.get(
                    "TransferQueueNumWaitingToUpload") or 0}
    return out


def factories(files):
    """The factories gwmsmon reads, in words: "the FNAL and CERN
    factories". Not every factory serving CMS."""
    names = ((files.view("factoryview", "totals.json") or {}).get(
        "totals", {}).get("Factories") or [])
    if not names:
        return "the factories gwmsmon reads"
    return "the " + " and ".join(
        [", ".join(names[:-1]), names[-1]] if len(names) > 1 else names) \
        + " factories"


def _pilots(files, sites):
    """The pilots at the sites by the factories gwmsmon reads
    (factoryview): queued is idle."""
    fsites = (files.view("factoryview", "totals.json") or {}).get("sites", {})
    if not fsites:
        return None
    out = {"running": 0, "queued": 0, "held": 0, "from": factories(files)}
    for s in sites:
        f = fsites.get(s, {})
        out["running"] += f.get("Running") or 0
        out["queued"] += f.get("Idle") or 0
        out["held"] += f.get("Held") or 0
    return out


REASON_TITLES = {
    "just_submitted": "Just submitted",
    "starting": "Starting",
    "sites_not_visible": "Its sites are not visible to gwmsmon",
    "no_slots_at_sites": "No slots at its sites",
    "no_pilot_fits": "No pilot fits",
    "schedd_holds_jobs": "Schedd holds jobs back",
    "fair_share_limited": "Free capacity fits, fair share stops it",
    "competing_for_free_capacity": "Free capacity fits, others compete",
    "free_capacity_not_used": "Free capacity fits, not matched",
    "refused_by_matching": "Refused by HTCondor's matching",
    "no_slot_fits_now": "No slot fits now",
    "fitting_slots_busy": "Fitting slots busy",
    "not_analysed": "Not analysed",
}


def _done(code, summary, rule, details=()):
    """A reason: its title, a summary that does not repeat it, the rule
    that decided it with the numbers, and one point per detail."""
    return {"code": code, "title": REASON_TITLES[code], "summary": summary,
            "rule": rule, "details": list(details)}


COMPETING_LISTED = 5


def _config_key(c):
    return (c.get("subtask"), c.get("cores"), c.get("memory_mb"),
            c.get("walltime_min"), tuple(c.get("sites") or ()))


def _previous_run_free(files, name):
    """{configuration: free jobs (free slots in older runs) in the run
    before the last}, from the last two lines of its why_idle history."""
    path = os.path.join(files.basedir, "why_idle_history", name + ".jsonl")
    try:
        with open(path, "rb") as f:
            f.seek(0, os.SEEK_END)
            size = f.tell()
            f.seek(max(0, size - 2_000_000))
            lines = f.read().splitlines()[-2:]
    except OSError:
        return {}
    if len(lines) < 2:
        return {}
    try:
        run = json.loads(lines[0])
    except ValueError:
        return {}
    return {_config_key(c): c.get("free_jobs", c.get("slots_fit_free", 0))
            for c in run.get("configurations", [])}


def _starting(files, name):
    """Its main running cores now and STARTING_MINUTES ago, when they
    rose by STARTING_MIN_CORES and half of then: it is getting slots."""
    samples = _samples(files.series("request:" + name), _REQUEST_KEYS)
    if not samples:
        return None
    t_now, v_now = samples[-1]
    then = [(t, v) for t, v in samples
            if t <= t_now - STARTING_MINUTES * 60]
    if not then:
        return None
    t_then, v_then = then[-1]
    now_c, then_c = _main_cores(v_now)[0], _main_cores(v_then)[0]
    if now_c - then_c >= max(STARTING_MIN_CORES, 0.5 * then_c):
        return {"cores_then": int(then_c), "cores_now": int(now_c),
                "minutes": int((t_now - t_then) / 60)}
    return None


def _share_limited_tiers(files):
    """{accounting label: [tiers whose negotiator stopped it at its fair
    share in its last cycle]}, from the global view's accounting.json
    (each negotiator's own report)."""
    acc = files.view("globalview", "accounting.json") or {}
    out = {}
    for tier, v in (acc.get("cycles") or {}).items():
        cycles = v.get("cycles") or []
        if not cycles:
            continue
        for sub in cycles[0].get("share_limited", ()):
            out.setdefault(sub.split("@", 1)[0], []).append(tier)
    return out


def _fair_share(limited, group, free_by_site):
    """The tiers whose negotiator stopped this configuration's
    accounting group in its last cycle, and the share of its free
    capacity at them."""
    if not group:
        return {}
    tiers = sorted(limited.get(group, ()))
    if not tiers:
        return {"group": group, "stopped_at": []}
    total = sum(free_by_site.values())
    at = sum(n for s, n in free_by_site.items() if site_tier(s) in tiers)
    return {"group": group, "stopped_at": tiers,
            "share_of_free": round(at / total, 2) if total else 0}


def _competing(data, name, prio, free_sites):
    """The idle jobs of other requests at the same or a higher priority
    whose own why_idle finds free slots at the sites where this
    configuration has free capacity: they compete for it. Their own
    matching counts their disk and HTCondor's refusals."""
    total, rows = 0, []
    for req, r in (data or {}).get("requests", {}).items():
        if req == name or (r.get("priority") or 0) < prio:
            continue
        n = 0
        for oc in r.get("configurations", []):
            free = {s for s, f in (oc.get("fit_by_site") or {}).items()
                    if len(f) > 1 and f[1]}
            if free & free_sites:
                n += oc.get("idle_jobs") or 0
        if n:
            total += n
            rows.append({"request": req, "priority": r.get("priority"),
                         "idle_jobs": n})
    rows.sort(key=lambda x: -x["idle_jobs"])
    return total, rows[:COMPETING_LISTED]


def _schedd_problems(c):
    """Its schedds at a limit, and the share of its idle jobs on them."""
    problems, held = [], 0
    by_schedd = c.get("idle_by_schedd") or {}
    for name, st in (c.get("schedds_state") or {}).items():
        why = []
        if st["max_jobs_running"] and st["running_jobs"] >= \
                SCHEDD_LIMIT_SHARE * st["max_jobs_running"]:
            why.append(f"at its running-job limit ({st['running_jobs']:,} "
                       f"of {st['max_jobs_running']:,})")
        if st["duty_cycle"] >= SCHEDD_BUSY:
            why.append(f"busy (duty cycle {st['duty_cycle']:.0%})")
        if st["waiting_to_send_input"] >= SCHEDD_TRANSFER:
            why.append(f"{st['waiting_to_send_input']:,} jobs waiting to "
                       "send input")
        if why:
            idle = by_schedd.get(name)
            problems.append(f"{name}: " + ", ".join(why)
                            + (f" ({idle:,} of its idle jobs)"
                               if idle is not None else ""))
            held += idle or 0
    if not by_schedd:   # why_idle written before 2026-12-07: by schedds
        names = c.get("schedds") or list(c.get("schedds_state") or {})
        return problems, (len(problems) / len(names) if names else 0)
    return problems, held / (sum(by_schedd.values()) or 1)


def _reason(c, idle_hours):
    """gwmsmon's reading of one configuration's facts (REASON_RULES)."""
    if idle_hours is not None and idle_hours < JUST_SUBMITTED_HOURS:
        return _done("just_submitted",
                     f"Idle for {idle_hours * 60:.0f} minutes",
                     f"idle for {idle_hours:.2f} h < {JUST_SUBMITTED_HOURS} h")
    st = c.get("starting")
    if st:
        return _done(
            "starting",
            f"Its main jobs went from {st['cores_then']:,} to "
            f"{st['cores_now']:,} running cores in {st['minutes']} minutes",
            f"running cores +{st['cores_now'] - st['cores_then']:,} >= "
            f"max({STARTING_MIN_CORES}, half of {st['cores_then']:,}) over "
            f"{st['minutes']} min")
    nv = c.get("sites_not_visible") or []
    not_visible = ([f"Slots not visible to gwmsmon: {', '.join(nv)} "
                    "(production runs there, in a pool gwmsmon does not "
                    "read)"] if nv else [])
    if not c.get("pilots_at_sites"):
        if nv:
            return _done(
                "sites_not_visible",
                f"Its sites' slots are in pools gwmsmon does not read: "
                f"{', '.join(nv)}; production runs there",
                "pilots_at_sites == 0, sites_not_visible: "
                + ", ".join(nv))
        sites = c.get("sites") or []
        p = c.get("pilots_at_its_sites")
        return _done(
            "no_slots_at_sites",
            "None of its sites has slots gwmsmon can see"
            + (f" ({', '.join(sites)})" if len(sites) <= 3 else ""),
            "pilots_at_sites == 0",
            [f"Pilots there by {p.get('from', 'the factories gwmsmon reads')}: "
             f"{p['running']:,} running, "
             f"{p['queued']:,} queued"] if p else [])
    most = c.get("rules_out_most")
    refused_pilots = c.get("pilots_refused_by_matching") or 0
    if not c.get("pilots_could_fit"):
        why = []
        if most:
            why.append(f"{most['requirement']} rules out {most['pilots']:,} "
                       f"of {c['pilots_at_sites']:,}")
        if refused_pilots:
            why.append(f"HTCondor's matching refuses {refused_pilots:,} "
                       "more")
        return _done("no_pilot_fits",
                     "No pilot at its sites could take it, even empty"
                     + (": " + "; ".join(why) if why else ""),
                     f"pilots_could_fit == 0 of pilots_at_sites "
                     f"{c['pilots_at_sites']}", not_visible)
    q = []
    share = c["pilots_could_fit"] / c["pilots_at_sites"]
    if share < RESTRICTED_SHARE:
        q.append(f"Restricted: {share:.0%} of the pilots at its sites could "
                 "take it"
                 + (f" ({most['requirement']} rules out {most['pilots']:,}"
                    if most else " (")
                 + (f"; HTCondor's matching refuses {refused_pilots:,}"
                    if refused_pilots else "") + ")")
    p = c.get("pilots_at_its_sites")
    if p and p["queued"] >= max(PILOTS_QUEUED_MIN,
                                PILOTS_QUEUED_SHARE * p["running"]):
        q.append("Pilots queued at its sites by "
                 f"{p.get('from', 'the factories gwmsmon reads')}: "
                 f"{p['queued']:,} waiting, {p['running']:,} running")
    fs = c.get("fair_share") or {}
    if fs.get("stopped_at"):
        q.append(f"Fair share: the negotiators of {', '.join(fs['stopped_at'])} "
                 f"stopped {fs['group']} at its share in their last cycle")
    q += not_visible
    problems, held = _schedd_problems(c)
    if problems and held >= SCHEDD_HELD_SHARE:
        return _done("schedd_holds_jobs",
                     f"{held:.0%} of its idle jobs are on schedds at their "
                     "limits",
                     f"idle jobs on schedds at a limit {held:.0%} >= "
                     f"{SCHEDD_HELD_SHARE:.0%} (running >= "
                     f"{SCHEDD_LIMIT_SHARE:.0%} of max_jobs_running, "
                     f"duty_cycle >= {SCHEDD_BUSY:.0%}, or "
                     f"waiting_to_send_input >= {SCHEDD_TRANSFER})",
                     problems + q)
    if problems:
        q.append("Schedds at a limit, with a small share of its idle jobs: "
                 + "; ".join(problems))
    unknown = [n for n in (c.get("schedds") or [])
               if n not in (c.get("schedds_state") or {})]
    if unknown:
        q.append(f"State unknown for schedds {', '.join(unknown)}")
    free_jobs = c.get("free_jobs") or 0
    fit = c.get("slots_fit") or 0
    busy = c.get("slots_fit_busy") or 0
    if free_jobs:
        free_txt = (f"free slots it fits hold {free_jobs:,} of its jobs "
                    f"({c.get('slots_fit_free') or 0:,} slots)")
        if fs.get("share_of_free", 0) >= FAIR_SHARE_SHARE:
            return _done(
                "fair_share_limited",
                f"The {free_txt}, but the negotiators of "
                f"{', '.join(fs['stopped_at'])} stopped {fs['group']} at its "
                "fair share in their last cycle",
                f"free_jobs {free_jobs} > 0; free capacity at tiers whose "
                f"negotiator stopped {fs['group']} {fs['share_of_free']:.0%} "
                f">= {FAIR_SHARE_SHARE:.0%}",
                [d for d in q if not d.startswith("Fair share:")])
        comp = c.get("competing_idle_jobs") or 0
        comp_cmp = (f"competing_idle_jobs {comp} "
                    f"{'>=' if comp >= free_jobs else '<'} free_jobs "
                    f"{free_jobs}")
        if comp >= free_jobs:
            top = c.get("competing") or []
            return _done(
                "competing_for_free_capacity",
                f"The {free_txt}; {comp:,} idle jobs of other requests at "
                "the same or a higher priority fit free slots at the same "
                "sites and compete for them",
                comp_cmp,
                (["Competing: " + ", ".join(
                    f"{a['request']} ({a['priority']:,}, "
                    f"{a['idle_jobs']:,} idle)" for a in top)] if top else [])
                + q)
        prev = c.get("free_jobs_previous_run")
        if prev:
            return _done(
                "free_capacity_not_used",
                f"The {free_txt}, as in the previous run ({prev:,}); "
                f"{comp:,} idle jobs of others compete for them",
                f"{comp_cmp}; free_jobs_previous_run {prev} > 0", q)
        q.insert(0, f"Free capacity for {free_jobs:,} of its jobs now, none "
                 "in the previous run: freed since, taken at the next "
                 "matches")
    run = c.get("cores_running_at_fitting_sites") or {}
    total = sum(run.get(k, 0) for k, _ in HOLDERS)
    held_by = sorted(((run[k], label) for k, label in HOLDERS if run.get(k)),
                     reverse=True)
    if total:
        q.insert(0, "Running at the sites with fitting slots (whole "
                 "sites): " + ", ".join(f"{label} {v / total:.0%}"
                                        for v, label in held_by[:4]))
    shape = _holes_rare(c)
    if shape:
        q.insert(0, shape)
    refused = c.get("rejected_by_matching") or 0
    if not fit:
        if refused:
            return _done(
                "refused_by_matching",
                f"No slot fits now: {refused:,} slots pass the attribute "
                "checks, and the pilot's START or the job's Requirements "
                "refuse it on every one",
                f"slots_fit == 0, rejected_by_matching {refused} > 0", q)
        return _done("no_slot_fits_now",
                     f"{c['pilots_could_fit']:,} pilots could take it once "
                     "free, but no slot fits it now",
                     "slots_fit == 0, pilots_could_fit > 0", q)
    return _done("fitting_slots_busy",
                 f"{busy:,} slots of its shape are busy"
                 + (", the free ones taken since" if free_jobs else
                    ", none free"),
                 f"free_jobs {free_jobs}, no previous-run free capacity"
                 if free_jobs else "free_jobs == 0", q)


def _holes_rare(c):
    """Pilots that fit it but slots of its size that do not: freed cores
    go to smaller jobs before a hole of its size opens."""
    pilots, slots = c.get("pilots_at_sites") or 0, c.get("slots_at_sites") or 0
    ruled_p = (c.get("pilots_ruled_out") or {}).get("cores", 0)
    ruled_s = (c.get("ruled_out_at_sites") or {}).get("cores", 0)
    if (c.get("cores") or 1) < 2 or not pilots or not slots:
        return None
    if ruled_p > SHAPE_PILOTS * pilots or ruled_s < SHAPE_SLOTS * slots:
        return None
    half = next((v for v in (c.get("what_if") or {}).get("variants", [])
                 if v.get("params", {}).get("cores")), None)
    return (f"Holes of {c['cores']} cores are rare: the pilots fit it, but "
            f"{ruled_s / slots:.0%} of the slots at its sites are too small "
            "now (freed cores go to smaller jobs)"
            + (f"; with {half['params']['cores']} cores, "
               f"{half.get('free_jobs', half.get('slots_fit_free', 0)):,} "
               "jobs would fit free slots now" if half else ""))


def _not_analysed(data, priority, name=None):
    floor = (data or {}).get("min_priority")
    skipped = ((data or {}).get("skipped") or {}).get(name)
    if data is None:
        why = "why_idle is not available"
    elif floor is not None and priority < floor:
        why = f"why_idle covers requests at or above {floor:,}"
    elif skipped:
        why = f"the last why_idle run could not read it: {skipped}"
    else:
        why = ("its idle jobs were not among those of the last why_idle "
               "run: they went idle since, or started before it read them")
    return _done("not_analysed", why[0].upper() + why[1:],
                 "no why_idle for the request")


def _check_name(value, what):
    if not _NAME_RE.match(value):
        raise ToolError(f"{value!r} is not a {what} name")


# --- Tools ---

MEMORY_LISTED = 12      # workflow: memory rows, main subtasks first
FINISH_NOTE = (
    "finish: the request's main jobs now in the pool (idle and running) "
    "against its main jobs completed over the last 3 and 24 hours, failed "
    "ones included; hours_to_finish_at_*_pace is how long the jobs in the "
    "pool would take at that pace; hours_to_finish_at_running_now uses the "
    "24-hour pace scaled by the main cores running now against their mean "
    "over those hours (last_24h). last_24h: main running and idle cores "
    "now, the most and the least over 24 hours, with when. It knows nothing of work the agents "
    "have not submitted yet (WMStats), and a request that just started "
    "or was held back shows a slow pace.")
HEALTH_NOTE = (
    "jobs_health: held jobs by HTCondor hold code (with one job's hold "
    "reason), site and subtask; restarted: idle and running jobs that "
    "started before (evicted, failed or preempted), by how many earlier "
    "starts; memory: by subtask and memory asked (MB), running jobs' "
    "memory used (ResidentSetSize_RAW, the most each used so far; before "
    "2026-12-07 the schedd's rounded-up ResidentSetSize), the most "
    "any running job used since gwmsmon first saw the request "
    "(peak_mb_running_ever), and its finished jobs' (failed ones "
    "included; used_over_asked: jobs that used more than they asked). "
    "used_pct_*_at_most: the median and 95th percentile of used/asked, "
    "in steps of 10% (null: above 300%). A job that asks for less than "
    "its peak is killed for its memory: compare the peaks, not the "
    "averages.")


def _pct_at_most(hist, q):
    """The used/asked bucket that holds quantile q, as its upper edge in
    percent (None above the last edge)."""
    n = sum(hist)
    if not n:
        return None
    acc = 0
    for i, c in enumerate(hist):
        acc += c
        if acc >= q * n:
            return 10 * (i + 1) if i < len(hist) - 1 else None
    return None


def _memory_rows(name, h):
    """Memory used against asked, by subtask and memory asked (M4)."""
    prefix = "/" + name + "/"
    rows = {}

    def row(subtask, asked):
        short = subtask[len(prefix):] if subtask.startswith(prefix) \
            else subtask
        return rows.setdefault((short, asked), {"subtask": short,
                                                "asked_mb": int(asked)})
    for subtask, by_asked in h.get("memory", {}).items():
        for asked, m in by_asked.items():
            r = row(subtask, asked)
            r["running"] = m.get("running", 0)
            if m.get("measured"):
                r["running_measured"] = m["measured"]
                r["used_mb_avg"] = round(m["used_mb_sum"] / m["measured"])
                r["used_mb_max"] = m.get("used_mb_max", 0)
                r["used_pct_median_at_most"] = _pct_at_most(m["hist"], 0.5)
                r["used_pct_p95_at_most"] = _pct_at_most(m["hist"], 0.95)
    for subtask, by_asked in h.get("memory_peak", {}).items():
        for asked, m in by_asked.items():
            row(subtask, asked)["peak_mb_running_ever"] = m.get(
                "used_mb_max", 0)
    for subtask, by_asked in h.get("memory_finished", {}).items():
        for asked, m in by_asked.items():
            row(subtask, asked)["finished"] = {
                "jobs": m.get("jobs", 0), "failed": m.get("failed", 0),
                "used_mb_max": m.get("used_mb_max", 0),
                "used_over_asked": m.get("used_over_asked", 0),
                "used_pct_median_at_most": _pct_at_most(m.get("hist", []),
                                                        0.5),
                "used_pct_p95_at_most": _pct_at_most(m.get("hist", []),
                                                     0.95)}
    return sorted(rows.values(), key=lambda r: (
        "/" in r["subtask"], -r.get("running", 0),
        -r.get("finished", {}).get("jobs", 0)))


def _health(files, name):
    """A request's held jobs, restarted jobs and memory (M7, M4), or
    None when gwmsmon has none of them."""
    data = files.load("health.json", required=False, cache=True) or {}
    h = data.get("requests", {}).get(name)
    if not h:
        return None
    prefix = "/" + name + "/"
    out = {}
    held = h.get("held")
    if held:
        out["held"] = {
            "jobs": held.get("jobs", 0), "cores": held.get("cores", 0),
            "by_hold_code": [
                {"code": int(code), "jobs": c.get("jobs", 0),
                 "example_reason": c.get("example", "")}
                for code, c in sorted(held.get("by_code", {}).items(),
                                      key=lambda kv: -kv[1].get("jobs", 0))],
            "by_site": dict(sorted(held.get("by_site", {}).items(),
                                   key=lambda kv: -kv[1])[:10]),
            "by_subtask": {
                (k[len(prefix):] if k.startswith(prefix) else k): v
                for k, v in sorted(held.get("by_subtask", {}).items(),
                                   key=lambda kv: -kv[1])[:10]},
        }
    if h.get("restarted"):
        out["restarted"] = h["restarted"]
    rows = _memory_rows(name, h)
    if rows:
        out["memory"] = rows[:MEMORY_LISTED]
        if len(rows) > MEMORY_LISTED:
            out["memory_rows_not_listed"] = len(rows) - MEMORY_LISTED
    for k in ("campaign", "cmssw"):
        if h.get(k):
            out[k] = h[k]
    out["as_of"] = _iso(data["updated"]) if data.get("updated") else None
    return out


def _covered(totals, hours):
    """The hours a per-subtask window really covers: its whole buckets
    and the current partial one (a 3-hour window is 3 h and up to 10
    minutes), from counting_since at the earliest (a lost state restarts
    it)."""
    since = (totals.get("counting_since") or {}).get("subtask_completions")
    now = totals.get("updated") or time.time()
    full = hours + (now % EXIT_CODE_BUCKET) / 3600
    if not since:
        return full
    return max(min(full, (now - since) / 3600), 1 / 6)


def _last_day(samples, now):
    """Its main jobs' running and idle cores over the last 24 hours: now,
    the most and the least (with when), the mean of the samples."""
    day = [(t, _main_cores(v)) for t, v in samples
           if now - 86400 <= t <= now]
    if not day:
        return None
    out = {"since": _iso(day[0][0])}
    for i, k in ((0, "running_cores"), (1, "idle_cores")):
        hi = max(day, key=lambda x: x[1][i])
        lo = min(day, key=lambda x: x[1][i])
        out[k] = {"now": day[-1][1][i], "most": hi[1][i], "most_at": _iso(hi[0]),
                  "least": lo[1][i], "least_at": _iso(lo[0])}
    out["running_cores_mean"] = round(sum(x[1][0] for x in day) / len(day))
    return out


def _finish(completions, main_subtasks, jobs_in_pool, totals=None,
            running=None):
    """When the request's jobs in the pool would be done at its recent
    pace (M9): main jobs completed over 3 and 24 hours, or over the time
    counted when a window is not filled yet; and at the pace it runs now:
    the 24-hour pace scaled by its running cores now against their mean
    over those 24 hours (running = (now, mean))."""
    out = {"main_jobs_in_pool": jobs_in_pool}
    for w, hours in (("3h", 3), ("24h", 24)):
        done = sum(completions.get(st, {}).get("_completion", {})
                   .get(w, {}).get("total", 0) for st in main_subtasks)
        out[f"completed_{w}"] = done
        covered = _covered(totals or {}, hours)
        if covered < hours - 0.05:
            out[f"covers_hours_{w}"] = round(covered, 1)
        rate = done / covered
        out[f"per_hour_{w}"] = round(rate, 1)
        out[f"hours_to_finish_at_{w}_pace"] = (
            round(jobs_in_pool / rate, 1) if rate and jobs_in_pool else None)
    if running and running[1]:
        rate = out["per_hour_24h"] * running[0] / running[1]
        out["per_hour_running_now"] = round(rate, 1)
        out["hours_to_finish_at_running_now"] = (
            round(jobs_in_pool / rate, 1) if rate and jobs_in_pool else None)
    return out


def waiting(files, base, min_priority=110000, max_running_share=0.05,
            min_hours=0.0, limit=30):
    totals, index = files.requests()
    now = totals.get("updated", 0)
    notes = []
    out = _freshness(now, notes)
    found = []
    for name, r in index.items():
        main = r["main"]
        run, idle = main["CpusInUse"], main["CpusPending"]
        if (r["priority"] < min_priority or not main["MatchingIdle"]
                or run > max_running_share * (run + idle)):
            continue
        samples = _samples(files.series("request:" + name), _REQUEST_KEYS)
        since, at_start = _waiting_since(samples, max_running_share, now)
        if ((now - since) / 3600 if since else 0) < min_hours:
            continue
        found.append((name, r, since, at_start))
    found.sort(key=lambda f: -f[1]["main"]["CpusPending"])

    why_data = files.load("why_idle.json", required=False, cache=True)
    listed = []
    by_reason = {}
    for i, (name, r, since, at_start) in enumerate(found):
        detail = files.load(name, "detail.json", required=False)
        samples = _samples(files.series("request:" + name), _REQUEST_KEYS)
        idle_since, _ = _waiting_since(samples, 1.0, now)
        why = _why_idle(files, name, r["priority"], _own_main_cores(detail),
                        notes, idle_hours=((now - idle_since) / 3600
                                           if idle_since else None),
                        legend=False)
        reason = (why or {}).get("reason") or _not_analysed(
            why_data, r["priority"], name)
        # each configuration's idle cores under its own reason; what
        # why_idle did not analyse under not_analysed
        parts = {}
        for c in (why or {}).get("configurations") or []:
            code = (c.get("reason") or {}).get("code")
            if code:
                parts[code] = parts.get(code, 0) + (c.get("idle_jobs") or 0) \
                    * (c.get("cores") or 1)
        # the configurations' idle cores are from the why_idle snapshot:
        # scaled to the request's idle cores now, so the shares add up
        pending = r["main"]["CpusPending"]
        total = sum(parts.values())
        if total > pending:
            parts = {k: v * pending / total for k, v in parts.items()}
        elif pending > total:
            code = "not_analysed" if parts else reason["code"]
            parts[code] = parts.get(code, 0) + pending - total
        for code, cores in parts.items():
            b = by_reason.setdefault(code, {"requests": 0, "idle_cores": 0})
            b["requests"] += 1
            b["idle_cores"] += cores
        if i >= limit:
            continue
        item = {"request": name, "priority": r["priority"]}
        item.update(_counts(r["main"]))
        item["waiting_since"] = _iso(since) if since else None
        item["waiting_hours"] = (round((now - since) / 3600, 1)
                                 if since else None)
        if at_start:
            item["waiting_since_series_start"] = True
        item["idle_since"] = _iso(idle_since) if idle_since else None
        subs = totals.get("workflows", {}).get(name, {})
        item["finish"] = _finish(
            subs, [k for k, v in _subtasks(subs)
                   if v.get("_prio", 0) < SPECIAL_JOB_PRIO],
            r["main"]["MatchingIdle"] + r["main"]["Running"], totals)
        item["reason"] = reason
        if why and why["configurations"]:
            c = max(why["configurations"], key=lambda c: c["idle_jobs"] or 0)
            # the facts the reason reads, for the largest configuration;
            # request(name) has every configuration
            item["why_idle"] = {k: c.get(k) for k in (
                "cores", "memory_mb", "disk_kb", "walltime_min", "idle_jobs",
                "free_jobs", "slots_fit_free", "slots_fit_busy",
                "competing_idle_jobs", "fair_share", "pilots_could_fit",
                "pilots_refused_by_matching",
                "pilots_at_sites", "pilots_ruled_out", "rules_out_most",
                "rejected_by_matching", "unchecked",
                "cores_running_at_fitting_sites", "schedds_state",
                "pilots_at_its_sites", "sites_without_slots",
                "sites_not_visible")}
            item["why_idle"]["configurations"] = len(why["configurations"])
            item["why_idle"]["as_of"] = why["as_of"]
            item["why_idle"]["age_seconds"] = why["age_seconds"]
        sites = sorted(_idle_sites(detail))
        item["n_sites"] = len(sites)
        if len(sites) <= SITES_LISTED:
            item["sites"] = sites
        sp = r["special"]
        if sp["CpusInUse"] or sp["CpusPending"]:
            item["special_jobs"] = {"running_cores": sp["CpusInUse"],
                                    "idle_cores": sp["CpusPending"]}
        item["url"] = _url(base, "request", name)
        listed.append(item)

    out["criteria"] = {"min_priority": min_priority,
                       "max_running_share": max_running_share,
                       "min_hours": min_hours}
    out["waiting_requests"] = len(found)
    out["waiting_idle_cores"] = sum(f[1]["main"]["CpusPending"]
                                    for f in found)
    out["waiting_idle_jobs"] = sum(f[1]["main"]["MatchingIdle"]
                                   for f in found)
    out["production"] = _counts(totals.get("totals", {}))
    if why_data:
        out["why_idle_as_of"] = _iso(why_data.get("updated", 0))
        out["why_idle_age_seconds"] = max(
            0, int(time.time() - why_data.get("updated", 0)))
    for b in by_reason.values():
        b["idle_cores"] = round(b["idle_cores"])
    out["by_reason"] = dict(sorted(by_reason.items(),
                                   key=lambda kv: -kv[1]["idle_cores"]))
    out["requests"] = listed
    if len(found) > limit:
        out["truncated"] = (
            f"{len(found) - limit} more requests not listed (the totals "
            "above count them). Raise limit to see them; min_priority, "
            "min_hours and max_running_share narrow the list.")
    if any("sites" not in i for i in listed):
        notes.append(f"Requests with more than {SITES_LISTED} sites list "
                     "only n_sites: request(name) gives them all.")
    notes.append("Why a request's idle jobs do not start: request(name, "
                 "include='why_idle').")
    notes.append(FINISH_NOTE)
    notes.append(REASON_RULES)
    out["notes"] = list(dict.fromkeys(notes))   # once each
    return out


def _why_idle(files, name, prio, own_cores, notes, idle_hours=None,
              legend=True):
    """The why_idle job's answer for a request (gwmsmon.why_idle), with
    the production cores running at the sites that have fitting slots,
    by priority against the request's, its schedds' state, the pilots
    queued at its sites, and the reason (_reason)."""
    data = files.load("why_idle.json", required=False, cache=True)
    if data is None:
        notes.append("why_idle is not available yet.")
        return None
    asof = data.get("updated", 0)
    r = data.get("requests", {}).get(name)
    if r is None:
        if legend:
            notes.append(
                "why_idle is worked out every 30 minutes for the requests at "
                f"or above {data.get('min_priority', 110000)} with idle main "
                f"jobs; this one was not among them at {_iso(asof)}.")
        return None
    age = max(0, int(time.time() - asof))
    if age > WHY_IDLE_STALE:
        notes.append(f"why_idle is {age / 3600:.1f} hours old: its job may "
                     "have stopped. Treat it as unknown.")
    site_prios = _site_prios(files, notes)
    starting = _starting(files, name)
    previous = _previous_run_free(files, name)
    limited = _share_limited_tiers(files)
    configs = []
    for c in r.get("configurations", []):
        # numbers 0, lists and maps empty when missing: one bad field
        # must not fail the call (and the overview with it)
        item = {k: c.get(k) for k in ("subtask", "job")}
        item.update({k: c.get(k) or 0 for k in (
            "cores", "memory_mb", "disk_kb", "walltime_min", "idle_jobs",
            "running_jobs", "slots_at_sites", "rejected_by_matching",
            "slots_fit", "slots_fit_free", "slots_fit_busy", "free_jobs",
            "pilots_at_sites", "pilots_could_fit",
            "pilots_refused_by_matching")})
        item.update({k: c.get(k) or [] for k in (
            "sites", "schedds", "sites_without_slots", "sites_not_visible")})
        item.update({k: c.get(k) or {} for k in (
            "ruled_out_at_sites", "pilots_ruled_out", "idle_by_schedd")})
        item["accounting_group"] = c.get("accounting_group")
        if "slots_fit_busy" not in c:   # written before 2026-12-07
            item["slots_fit_busy"] = max(0, item["slots_fit"]
                                         - item["slots_fit_free"])
            item["free_jobs"] = item["slots_fit_free"]
        if c.get("unchecked"):
            item["unchecked"] = c["unchecked"]
        # what rules pilots out for good, not slots busy with other jobs
        ruled = c.get("pilots_ruled_out") or {}
        most = max(ruled, key=ruled.get) if ruled else None
        item["rules_out_most"] = ({"requirement": most, "pilots": ruled[most]}
                                  if most and ruled[most] else None)
        fit = list((c.get("fit_by_site") or {}).items())
        item["fit_by_site"] = {
            s: {"slots": f[0], "free": f[1],
                **({"free_jobs": f[2]} if len(f) > 2 else {})}
            for s, f in fit[:FIT_SITES_LISTED]}
        if len(fit) > FIT_SITES_LISTED:
            item["fit_sites_not_listed"] = len(fit) - FIT_SITES_LISTED
        if site_prios is not None:
            run = dict.fromkeys(("higher_priority", "same_priority_others",
                                 "this_request", "lower_priority",
                                 "special_jobs"), 0)
            for s, _f in fit:
                own = own_cores.get(s, {})
                for p, cores in _site_main_prio(site_prios, s).items():
                    mine = min(own.get(p, 0), cores)   # its own, at any prio
                    run["this_request"] += mine
                    cores -= mine
                    if p > prio:
                        run["higher_priority"] += cores
                    elif p < prio:
                        run["lower_priority"] += cores
                    else:
                        run["same_priority_others"] += cores
                run["special_jobs"] += site_prios.get(s, {}).get("special", 0)
            ana = t0 = 0
            for s, _f in fit:
                series = files.series("site:" + s, cache=True)
                ana += _last(series, "CpusAna")
                t0 += _last(series, "CpusTier0")
            item["cores_running_at_fitting_sites"] = {
                **{k + "_production": v for k, v in run.items()},
                "analysis": ana, "tier0": t0}
        item["schedds_state"] = _schedds_state(files, item["schedds"])
        item["pilots_at_its_sites"] = _pilots(files, item["sites"])
        free_by_site = {s: (f[2] if len(f) > 2 else f[1])
                        for s, f in fit if len(f) > 1 and f[1]}
        n, competing = _competing(data, name, prio, set(free_by_site))
        item["competing_idle_jobs"] = n
        item["competing"] = competing
        item["fair_share"] = _fair_share(limited, item["accounting_group"],
                                         free_by_site)
        if starting:
            item["starting"] = starting
        prev = previous.get(_config_key(c))
        if prev is not None:
            item["free_jobs_previous_run"] = prev
        if c.get("what_if"):
            item["what_if"] = c["what_if"]
        item["reason"] = _reason(item, idle_hours)
        if not legend:
            item.pop("what_if", None)
        configs.append(item)
    if not legend:
        configs_reason = max(configs, key=lambda c: c["idle_jobs"] or 0) \
            if configs else None
        return {"as_of": _iso(asof), "age_seconds": age,
                "configurations": configs,
                "reason": configs_reason["reason"] if configs_reason else None}
    notes.append(
        "why_idle, for each configuration of the idle main jobs, from one "
        "of its idle jobs matched against the slots gwmsmon can read: "
        "free_jobs, the jobs of its shape the free slots HTCondor would "
        "match now hold (the job's Requirements and the pilot's START; a "
        "free 100-core pilot holds many), in slots_fit_free slots; "
        "slots_fit_busy, slots of its shape running other jobs (not room; "
        "slots_fit is both); idle_by_schedd, where its idle jobs are; "
        "ruled_out_at_sites, among the slots at its sites as they are "
        "now, how many each requirement rules out (a slot can fail "
        "several; dynamic slots busy with jobs of another size fail cores); "
        "pilots_ruled_out, among the pilots at its sites, how many each "
        "requirement rules out whatever runs on them (total cores, memory "
        "and disk, wall time before the pilot ends), and rules_out_most the "
        "largest of these; pilots_could_fit, the pilots that could take it "
        "once empty, by those checks and HTCondor's own matching on the "
        "empty pilot (pilots_refused_by_matching: refused by the matching "
        "alone); rejected_by_matching, slots that pass the checks but "
        "that HTCondor's matching refuses (the pilot's START, for pilots "
        "reserved to a group, or the job's own Requirements); "
        "sites_not_visible, sites where production runs but whose slots "
        "gwmsmon does not read (HEPCloud's, the volunteer pool); "
        "cores_running_at_fitting_sites, what runs at the sites with "
        "fitting slots (all of each site, not only the fitting slots), "
        "production by priority against this request's; "
        "competing_idle_jobs, idle jobs of other requests at the same or a "
        "higher priority whose own matching finds free slots at the same "
        "sites (competing: the largest); fair_share, the tiers whose "
        "negotiator stopped its accounting group at its fair share in its "
        "last cycle (their own report) and the share of its free capacity "
        "there; free_jobs_previous_run, its free capacity in the run "
        "before; starting, when its main running cores rose fast.")
    notes.append(REASON_RULES)
    largest = max(configs, key=lambda c: c["idle_jobs"] or 0) \
        if configs else None
    out = {"as_of": _iso(asof), "age_seconds": age,
           "configurations": configs,
           "reason": largest["reason"] if largest else None}
    hist = _why_idle_history(files, name, configs)
    if hist:
        out["history"] = hist
        notes.append(WHY_IDLE_HISTORY_NOTE)
    if any(c.get("what_if") for c in configs):
        notes.append(WHAT_IF_NOTE)
    return out


WHY_IDLE_HISTORY_POINTS = 48
WHY_IDLE_HISTORY_NOTE = (
    "why_idle.history: for each configuration listed, the why-idle facts "
    "at each run (every 30 minutes) since gwmsmon first worked it out, at "
    "most 48 points evenly spaced: how the fitting and free slots and the "
    "pilots that could take it changed while it waited.")
WHAT_IF_NOTE = (
    "what_if: the slots and pilots that would fit with the change, by "
    "gwmsmon's attribute checks alone (site, cores, memory, disk, wall "
    "time, retirement, draining), against the same checks for the job as "
    "it is (attribute_checks_now; slots_fit above is HTCondor's own "
    "matching, a little lower). slots_fit counts the dynamic slots of "
    "exactly the job's size, mostly busy with jobs like it: for a change "
    "of cores, compare slots_fit_free and pilots_could_fit, not "
    "slots_fit. The memory change to its measured peak "
    "and 20% is offered only when gwmsmon has seen its jobs' memory "
    "(request's jobs_health.memory). more_sites: the pilots at sites not "
    "in its list that could take it (total cores, memory, disk, time "
    "left), and those with the room free now, from gwmsmon's pilot "
    "inventory of the whole pool every 30 minutes. Whether to change a "
    "request is "
    "P&R's decision; this says only what a change would open.")


def _why_idle_history(files, name, configs):
    """The why-idle facts of the request's configurations at each run
    (spec M2), from why_idle_history/<request>.jsonl."""
    path = os.path.join(files.basedir, "why_idle_history", name + ".jsonl")
    try:
        with open(path) as f:
            lines = f.read().splitlines()
    except OSError:
        return None
    keys = ("idle_jobs", "running_jobs", "slots_fit", "slots_fit_free",
            "free_jobs", "slots_fit_busy", "pilots_could_fit")

    # configurations that differ only by their site list are apart
    def ckey(c):
        return (c.get("subtask"), c.get("cores"), c.get("memory_mb"),
                c.get("walltime_min"), tuple(c.get("sites") or ()))
    wanted = {ckey(c): {"subtask": c.get("subtask"), "cores": c.get("cores"),
                        "memory_mb": c.get("memory_mb"),
                        "walltime_min": c.get("walltime_min"),
                        "sites": list(c.get("sites") or ()),
                        "t": [], **{k: [] for k in keys}}
              for c in configs}
    for line in lines:
        try:
            run = json.loads(line)
        except ValueError:
            continue
        for c in run.get("configurations", []):
            w = wanted.get(ckey(c))
            if w is None or (w["t"] and w["t"][-1] == _iso(run["t"])):
                continue
            w["t"].append(_iso(run["t"]))
            for k in keys:
                w[k].append(c.get(k))
    out = []
    for w in wanted.values():
        n = len(w["t"])
        if not n:
            continue
        step = max(1, math.ceil(n / WHY_IDLE_HISTORY_POINTS))
        idx = list(range(n - 1, -1, -step))[::-1]   # the last one always
        w["first_analysed"] = w["t"][0]
        for k in ("t",) + keys:
            w[k] = [w[k][i] for i in idx]
        out.append(w)
    return out


def workflow(files, base, name, hours=24):
    _check_name(name, "request")
    totals, index = files.requests()
    now = totals.get("updated", 0)
    notes = []
    out = _freshness(now, notes)
    detail = files.load(name, "detail.json", required=False)
    r = index.get(name)
    if r is None and detail is None:
        raise ToolError(
            f"gwmsmon has no production request {name!r}: it knows requests "
            "with jobs in the pool in the last 30 days, by their full name")
    out["request"] = name
    out["url"] = _url(base, "request", name)
    out["in_queue"] = in_queue = r is not None
    if not in_queue:
        notes.append("No jobs in the pool now; the counts are 0 and the "
                     "history shows the last jobs.")
        r = {"priority": 0, "main": _zero(), "special": _zero()}
    out["priority"] = r["priority"]
    out["main_jobs"] = _counts(r["main"])
    out["special_jobs"] = _counts(r["special"])
    tree = (detail or {}).get("subtasks", {})
    prio = r["priority"]

    subtasks, configs, sites = [], {}, {}
    prefix = "/" + name + "/"
    completions = totals.get("workflows", {}).get(name, {})
    for st_name, st in _subtasks(tree):
        job_prio = st.get("_priority", {}).get("_min", 0)
        if not prio and job_prio:
            prio = out["priority"] = int(job_prio % SPECIAL_JOB_PRIO)
        kind = _kind(job_prio)
        short = st_name[len(prefix):] if st_name.startswith(prefix) \
            else st_name
        item = {"subtask": short, "kind": kind, "job_prio": job_prio}
        item.update(_counts(st.get("Summary", {})))
        done = completions.get(st_name, {}).get("_completion", {}).get("24h")
        if done:
            item["completed_24h"] = {"jobs": done["total"],
                                     "failed": done["failures"]}
            covered = _covered(totals, 24)
            if covered < 24:
                item["completed_24h"]["covers_hours"] = round(covered, 1)
        subtasks.append(item)
        for site, c in _subtasks(st):
            if site == "Summary":
                continue
            s = sites.setdefault(site, {"main": _zero(), "special": _zero(),
                                        "only_here": 0})
            side = s["main" if kind == "main" else "special"]
            for k in side:
                side[k] += c.get(k, 0)
            if kind == "main":
                s["only_here"] += c.get("UniquePressure", 0)
        # gwmsmon groups jobs by configuration and schedd; the same
        # configuration on several schedds is one here
        for c in st.get("_debug", {}).values():
            sites_str = c.get("DesiredSites") or ""
            key = (short, c.get("Cpus"), c.get("Memory"), c.get("WallTime"),
                   sites_str)
            cfg = configs.get(key)
            if cfg is None:
                cfg = configs[key] = {
                    "subtask": short, "kind": kind, "cores": c.get("Cpus"),
                    "memory_mb": c.get("Memory"),
                    "walltime_min": c.get("WallTime"),
                    "sites": [x for x in sites_str.split(",") if x],
                    "schedds": [], "_counts": _zero()}
            cfg["schedds"].append(c.get("Schedd"))
            # _debug keeps the last active cycle's counts once a
            # request left the queue
            if in_queue:
                for k in cfg["_counts"]:
                    cfg["_counts"][k] += c.get(k, 0)
    configs = list(configs.values())
    for cfg in configs:
        cfg.update(_counts(cfg.pop("_counts")))
        cfg["schedds"].sort()

    def main_first(i):
        return i["kind"] != "main", -i["idle_cores"], -i["running_cores"]

    subtasks.sort(key=main_first)
    configs.sort(key=main_first)
    site_list = []
    # most sites may take all of the request's idle main jobs: their
    # counts would repeat the request's own, so only the others have them
    all_idle = (r["main"]["MatchingIdle"], r["main"]["CpusPending"])
    repeated = 0
    for site, s in sites.items():
        m, sp = s["main"], s["special"]
        item = {"site": site, "running_jobs": m["Running"],
                "running_cores": m["CpusInUse"]}
        if all_idle[0] and (m["MatchingIdle"], m["CpusPending"]) == all_idle:
            repeated += 1
        else:
            item["idle_jobs_that_may_run_here"] = m["MatchingIdle"]
            item["idle_cores_that_may_run_here"] = m["CpusPending"]
        if s["only_here"]:
            item["idle_jobs_only_here"] = s["only_here"]
        if sp["CpusInUse"] or sp["CpusPending"]:
            item["special_running_cores"] = sp["CpusInUse"]
            item["special_idle_cores"] = sp["CpusPending"]
        site_list.append(item)
    site_list.sort(key=lambda i: (-i["running_cores"],
                                  -i.get("idle_cores_that_may_run_here",
                                         all_idle[1]),
                                  i["site"]))
    if repeated:
        notes.append(f"sites: {repeated} of {len(site_list)} may take all of "
                     "the request's idle main jobs (main_jobs) and do not "
                     "repeat the count; the others give "
                     "idle_jobs_that_may_run_here.")

    meta = tree.get("_metadata", {})
    request_info = None
    if meta:
        request_info = {
            "campaign": meta.get("CMS_CampaignName"),
            "request_type": meta.get("CMS_RequestType"),
            "job_type": meta.get("CMS_JobType"),
            "cmssw": meta.get("CMSSW_Versions"),
            "owner": meta.get("Owner"),
            "memory_mb": meta.get("OriginalMemory"),
            "walltime_min": meta.get("OriginalMaxWallTimeMins"),
            "disk_kb": meta.get("RequestDisk"),
            "sites": [x for x in (meta.get("DESIRED_Sites") or "").split(",")
                      if x],
        }
        notes.append("request_info is from the first job gwmsmon saw, "
                     "possibly a special job; job_configurations are per "
                     "subtask.")
    req_samples = _samples(files.series("request:" + name), _REQUEST_KEYS)
    idle_since, _ = _waiting_since(req_samples, 1.0, now)
    out["idle_since"] = _iso(idle_since) if idle_since else None
    day = _last_day(req_samples, now)
    if day:
        out["last_24h"] = day
    # why_idle and a reason only while main jobs are idle: the job's
    # snapshot can be 30 minutes older than the jobs that since started
    idle_now = in_queue and r["main"]["MatchingIdle"]
    why = _why_idle(files, name, prio, _own_main_cores(detail), notes,
                    idle_hours=((now - idle_since) / 3600
                                if idle_since else None)) \
        if idle_now else None
    if why:
        out["reason"] = why["reason"]
    elif idle_now:
        out["reason"] = _not_analysed(
            files.load("why_idle.json", required=False, cache=True), prio,
            name)
    elif in_queue:
        notes.append("No idle main jobs now: no why_idle, no reason.")
    # Site lists are long and shared by many configurations: each is
    # given once, and configurations name it
    site_lists = {}
    for cfg in configs[:CONFIGS_LISTED] + (why["configurations"]
                                           if why else []):
        key = ",".join(cfg["sites"] or [])
        if key not in site_lists:
            site_lists[key] = f"S{len(site_lists) + 1}"
        cfg["sites"] = site_lists[key]
    for h in (why or {}).get("history", []):
        h["sites"] = site_lists.get(",".join(h["sites"]), h["sites"])
    main_subtasks = [st_name for st_name, st in _subtasks(tree)
                     if _kind(st.get("_priority", {}).get("_min", 0))
                     == "main"]
    if in_queue:
        out["finish"] = _finish(completions, main_subtasks,
                                r["main"]["MatchingIdle"]
                                + r["main"]["Running"], totals,
                                running=(r["main"]["CpusInUse"],
                                         (day or {}).get(
                                             "running_cores_mean")))
        if _covered(totals, 168) < 168:
            out["subtask_completions_since"] = _iso(
                totals["counting_since"]["subtask_completions"])
        if any(k.startswith("covers_hours") for k in out["finish"]):
            notes.append(
                "finish: per-subtask completions are counted since "
                + _iso(totals["counting_since"]["subtask_completions"])
                + " (gwmsmon lost them before); covers_hours_* says how "
                "much of the window that is, and the pace is over it.")
        camp = trends.campaign_of(tree.get("_metadata") or {})
        if camp:
            rtype = (tree.get("_metadata") or {}).get("CMS_RequestType")
            same = [x for x in _finished(files, 90)
                    if x.get("campaign") == camp
                    and (not rtype or x.get("request_type") == rtype)]
            if same:
                out["finish"]["same_campaign_finished_90d"] = dict(
                    _typical(same), campaign=camp, request_type=rtype)
    # what explains the request first: a reader that cuts long answers
    # loses the history first
    out["why_idle"] = why
    health = _health(files, name)
    if health:
        since = (totals.get("counting_since") or {}).get("finished_memory")
        if since:
            health["finished_counted_since"] = _iso(since)
        out["jobs_health"] = health
        notes.append(HEALTH_NOTE)
    if in_queue:
        notes.append(FINISH_NOTE)
    out["site_lists"] = {name: [x for x in key.split(",") if x]
                         for key, name in site_lists.items()}
    out["subtasks"] = subtasks
    out["job_configurations"] = configs[:CONFIGS_LISTED]
    if len(configs) > CONFIGS_LISTED:
        out["truncated"] = (
            f"{len(configs) - CONFIGS_LISTED} more job configurations not "
            "listed, the main jobs' and the most idle first. gwmsmon's "
            "request page has them all.")

    out["sites"] = site_list
    if request_info:
        out["request_info"] = request_info
    out["notes"] = notes

    samples = _samples(files.series("request:" + name),
                       _REQUEST_KEYS + ("Running", "MatchingIdle"))
    step, grid, vals = _resample(samples, now, hours)
    hist = {"step_seconds": step, "t": [_iso(g) for g in grid],
            "running_cores": [], "idle_cores": [],
            "special_running_cores": [], "special_idle_cores": []}
    for v in vals:
        run, idle = _main_cores(v) if v else (None, None)
        hist["running_cores"].append(run)
        hist["idle_cores"].append(idle)
        hist["special_running_cores"].append(
            v.get("SpecialCpusInUse", 0) if v else None)
        hist["special_idle_cores"].append(
            v.get("SpecialCpusPending", 0) if v else None)
    out["history"] = hist
    return out


def site(files, base, site):
    _check_name(site, "site")
    totals, index = files.requests()
    now = totals.get("updated", 0)
    notes = []
    out = _freshness(now, notes)
    summary = files.load("site_summary.json", cache=True).get(site)
    site_prios = _site_prios(files, notes)
    if summary is None and site not in (site_prios or {}):
        raise ToolError(
            f"no production jobs run at or wait for {site!r} now (site "
            "names look like T2_CH_CERN)")
    # The collector writes a site's file only while it has jobs: an older
    # one is a site that went quiet, not its requests now
    sf = files.load("_sites", site + ".json", required=False) or {}
    reqs = (sf.get("requests", {})
            if sf.get("updated", 0) >= now - SITE_FILE_STALE else {})
    out["site"] = site
    out["url"] = _url(base, "site", site)
    s = summary or {}
    out["production"] = {
        "running_jobs": s.get("Running", 0),
        "running_cores": s.get("CpusInUse", 0),
        "idle_jobs_that_may_run_here": s.get("MatchingIdle", 0),
        "idle_cores_that_may_run_here": s.get("CpusPending", 0),
        "idle_jobs_only_here": s.get("UniquePressure", 0),
        "requests": len(reqs),
    }
    if site_prios is not None:
        main = _site_main_prio(site_prios, site)
        special = site_prios.get(site, {}).get("special", 0)
        out["running_cores_by_priority"] = {"special": special,
                                            "main": _by_prio(main)}
        blocks = {}
        for p, c in main.items():
            b = _prio_block(p)
            blocks[b] = blocks.get(b, 0) + c
        if special:
            blocks["B0"] = blocks.get("B0", 0) + special
        out["running_cores_by_block"] = dict(sorted(blocks.items()))
    series = files.series("site:" + site)
    out["all_running_cores_by_category"] = {
        label: _last(series, key)
        for key, label in (("CpusProd", "production"), ("CpusAna", "analysis"),
                           ("CpusTier0", "tier0"), ("CpusOther", "other"))}

    def row(req, c, keys):
        r = index.get(req, {})
        item = {"request": req, "priority": r.get("priority")}
        for k in keys:
            item[k] = _counts(c)[k]
        return item

    by_run = sorted((kv for kv in reqs.items() if kv[1].get("CpusInUse")),
                    key=lambda kv: -kv[1]["CpusInUse"])
    by_idle = sorted((kv for kv in reqs.items() if kv[1].get("CpusPending")),
                     key=lambda kv: -kv[1]["CpusPending"])
    out["top_running"] = [row(q, c, ("running_jobs", "running_cores"))
                          for q, c in by_run[:TOP]]
    out["top_waiting"] = [row(q, c, ("idle_jobs", "idle_cores",
                                     "running_cores"))
                          for q, c in by_idle[:TOP]]
    if len(by_run) > TOP or len(by_idle) > TOP:
        out["truncated"] = (
            f"{len(by_run)} requests run here and {len(by_idle)} wait for "
            f"it; the {TOP} largest of each are listed. request(name) "
            "gives any one request; site(name, include='requests') "
            "all of those in the pool.")
    notes.append("Request counts here include their special jobs; "
                 "running_cores_by_block puts special jobs in B0, as "
                 "HTCondor's JobPrio does.")
    out["notes"] = notes
    return out


def pool(files, base, hours=24):
    totals, index = files.requests()
    summary = files.load("summary.json", cache=True)
    now = summary.get("updated", 0)
    notes = []
    out = _freshness(now, notes)
    out["url"] = base + "/prodview/"
    out["now"] = _counts(summary.get("totals", {}))
    main, special, by_prio = _zero(), _zero(), {}
    for r in index.values():
        for k in main:
            main[k] += r["main"][k]
            special[k] += r["special"][k]
        if any(r["main"].values()):
            p = by_prio.setdefault(r["priority"], dict(_zero(), requests=0))
            p["requests"] += 1
            for k in main:
                p[k] += r["main"][k]
    out["main_jobs"] = _counts(main)
    out["special_jobs"] = _counts(special)
    out["main_jobs_by_priority"] = {
        str(p): dict(_counts(c), requests=c["requests"])
        for p, c in sorted(by_prio.items(), reverse=True)}
    out["by_block"] = {b: _counts(c) for b, c in
                       sorted(summary.get("priorities", {}).items())}
    out["averages"] = {w: _counts(c)
                       for w, c in summary.get("averages", {}).items()}

    keys = ("Running", "MatchingIdle", "CpusInUse", "CpusPending")
    step, grid, vals = _resample(_samples(files.series("_summary"), keys),
                                 now, hours)
    hist = {"step_seconds": step, "t": [_iso(g) for g in grid],
            "running_cores": [v["CpusInUse"] if v else None for v in vals],
            "idle_cores": [v["CpusPending"] if v else None for v in vals],
            "by_block": {}}
    for b in ("B0", "B1", "B2", "B3", "B4", "B5", "B6", "B7"):
        bs = files.series("priority:" + b)
        if not bs:
            continue
        _, _, bv = _resample(_samples(bs, ("CpusInUse", "CpusPending")),
                             now, hours)
        hist["by_block"][b] = {
            "running_cores": [v["CpusInUse"] if v else None for v in bv],
            "idle_cores": [v["CpusPending"] if v else None for v in bv]}
    out["history"] = hist
    notes.append("Idle cores count each idle job once. Blocks are "
                 "gwmsmon's by JobPrio: B0 from 130000 holds every special "
                 "job, B1 from 110000, B2 from 90000, B3 from 85000, B4 "
                 "from 80000, B5 from 70000, B6 from 63000, B7 below.")
    out["notes"] = notes
    return out


def _sum_kinds(cycles):
    out = {}
    for c in cycles:
        for kind, v in c.get("by_kind", {}).items():
            o = out.setdefault(kind, dict.fromkeys(v, 0))
            for k, x in v.items():
                o[k] = o.get(k, 0) + x
    for o in out.values():
        o["seconds"] = round(o.get("seconds", 0), 1)
    return out


def gwmsmon_load(files, base):
    """What gwmsmon asks of the pool, and how busy the daemons are (M13)."""
    data = files.view("poolview", "query_load.json")
    if not data:
        raise ToolError("gwmsmon's query load is not recorded yet "
                        "(poolview/query_load.json): treat it as unknown")
    notes = []
    out = _freshness(data.get("updated", 0), notes)
    last = data.get("last_cycle", {})
    queries = last.get("queries", [])
    out["last_cycle"] = {
        "started": _iso(last.get("started", 0)),
        "seconds": last.get("seconds"),
        "by_kind": last.get("by_kind", {}),
        "slowest": queries[:10],
        "failed": [dict(q, failing_since=_iso(q["failing_since"]))
                   if q.get("failing_since") else q
                   for q in last.get("failed")
                   or [q for q in queries if q.get("failed")]],
        "skipped": last.get("skipped", []),
    }
    cycles = data.get("cycles", [])
    day = _sum_kinds(cycles)
    out["last_day"] = {
        "cycles": len(cycles),
        "since": _iso(cycles[0]["t"]) if cycles else None,
        "by_kind": day,
        "skipped": sum(c.get("skipped", 0) for c in cycles),
    }
    collectors = last.get("collectors", {})
    out["collectors"] = collectors
    out["collectors_dropping_queries"] = sorted(
        h for h, c in collectors.items() if c.get("RecentDroppedQueries"))
    out["busy_schedds"] = last.get("busy_schedds", {})
    wi = files.load("why_idle.json", required=False, cache=True) or {}
    if wi:
        out["why_idle"] = {
            "last_run": _iso(wi["updated"]) if wi.get("updated") else None,
            "by_kind": (wi.get("load") or {}).get("by_kind", {}),
            "slowest": (wi.get("load") or {}).get("slowest", []),
            "runs_per_day": 48,
        }
        if wi.get("run_skipped"):
            out["why_idle"]["run_skipped"] = dict(
                wi["run_skipped"], at=_iso(wi["run_skipped"]["at"]))
    notes.append(
        "Kinds: jobs, history and completed are schedd queries (all jobs "
        "in the queue; jobs finished since the last cycle; finished jobs "
        "still in the queue); schedd_ads, submitter_ads, slot_ads, "
        "negotiator_ads, negotiator_cycles (the tiers' negotiators' own "
        "ads), accounting_ads, unclaimed_slots and collector_ad are "
        "collector queries; factory_xml is HTTP to the factories; "
        "why_idle_slots, why_idle_pilots and why_idle_jobs are the "
        "why-idle run's (every 30 minutes). bytes is estimated from the "
        "records' size as JSON (0 for factory_xml); a failed query counts "
        "its time until it failed. last_cycle.seconds runs from the "
        "cycle's start to its last query; the cycle then writes its files "
        "(gwmsmon()'s cycle_time is the whole cycle). A cycle starts every "
        "5 minutes at most.")
    notes.append(
        f"Back-off: a schedd at {load.SCHEDD_BUSY_DUTY:.0%} duty cycle or "
        f"more is not asked for its history (at most "
        f"{load.HISTORY_MAX_SKIPS} cycles in a row; the next read catches "
        "up); a collector that dropped queries recently is not asked for "
        "its unclaimed slots, and the why-idle run is skipped.")
    out["notes"] = notes
    return out


SIGNALS_LISTED = 15
FREE_SITES_LISTED = 30
_TREND_RE = re.compile(r"^(pool|(site|schedd|campaign|priority):"
                       r"[A-Za-z0-9._@-]+)$")
_TREND_STEPS = {"hour": 3600, "day": 86400, "week": 7 * 86400}
_finished_cache = {}


def _finished(files, days):
    """Finished requests (left the pool) of the last `days`, newest
    first, from history/finished_requests.jsonl, parsed once per change."""
    path = os.path.join(files.basedir, trends.HISTORY_DIR,
                        "finished_requests.jsonl")
    try:
        st = os.stat(path)
    except OSError:
        return []
    key = (st.st_mtime_ns, st.st_size)
    hit = _finished_cache.get(path)
    if not hit or hit[0] != key:
        # one record per request, its last (records before 2026-12-07 were
        # written at each brief gap); campaign lists of old records cut to
        # the first step's; those first seen when tracking began flagged
        by_req = {}
        with open(path) as f:
            for line in f:
                try:
                    r = json.loads(line)
                except ValueError:
                    continue
                if r.get("request"):
                    by_req[r["request"]] = r
        recs = list(by_req.values())
        start = min((r.get("first_seen", 0) for r in recs), default=0)
        for r in recs:
            if r.get("campaign"):
                r["campaign"] = str(r["campaign"]).split(",")[0].strip()
            r.pop("campaigns", None)
            if r.get("first_seen", 0) - start < 600:
                r["first_seen_at_tracking_start"] = True
        hit = _finished_cache[path] = (key, recs)
    # a request back in the pool has not finished
    life = files.load(trends.HISTORY_DIR, "request_life.json",
                      required=False, cache=True) or {}
    cut = time.time() - days * 86400
    return sorted((r for r in hit[1] if r.get("left", 0) >= cut
                   and not (r["request"] in life
                            and not life[r["request"]].get("left"))),
                  key=lambda r: -r.get("left", 0))


def _typical(recs):
    """Medians over the requests whose whole time in the pool gwmsmon
    saw: one already running when tracking began would only measure
    gwmsmon's own uptime."""
    known = [r for r in recs if not r.get("first_seen_at_tracking_start")]
    hours = [r["hours_in_pool"] for r in known if "hours_in_pool" in r]
    ch = [r["core_hours"] for r in known if "core_hours" in r]
    return {"requests": len(recs),
            "requests_with_known_time": len(known),
            "median_hours_in_pool": round(statistics.median(hours), 1)
            if hours else None,
            "median_core_hours": round(statistics.median(ch))
            if ch else None}


def free_cores(files, base, site=""):
    """Free cores by site and why they stay free (M1)."""
    data = files.load("free_cores.json", required=False, cache=True)
    if not data:
        raise ToolError("gwmsmon has no free-core figures yet "
                        "(free_cores.json): treat them as unknown")
    notes = []
    out = _freshness(data.get("updated", 0), notes)
    out["totals"] = data.get("totals", {})
    if data.get("collectors_not_read"):
        out["collectors_not_read"] = data["collectors_not_read"]
        notes.append("Partial: the slots of " + ", ".join(
            m["collector"] for m in data["collectors_not_read"])
            + " were not read this cycle, so their free cores are missing.")
    sites = data.get("sites", {})
    if site:
        _check_name(site, "site")
        row = sites.get(site)
        out["site"] = dict(row, site=site) if row else None
        if row is None:
            notes.append(f"No unclaimed slot at {site} now, or gwmsmon "
                         "cannot see its slots.")
    else:
        out["sites"] = [dict(v, site=k) for k, v in
                        list(sites.items())[:FREE_SITES_LISTED]]
        if len(sites) > FREE_SITES_LISTED:
            out["truncated"] = (f"{len(sites) - FREE_SITES_LISTED} more "
                                "sites with fewer free cores; "
                                "site(name) gives any one.")
    out["weekly_pressure"] = trends.weekly_pressure(os.path.join(
        files.basedir, trends.HISTORY_DIR, "hourly", "_summary.tsv"))
    notes.append(
        "Free cores: unclaimed cores of the pilots gwmsmon can see (the "
        "global and CERN pools), read every cycle; I/O slots (1 core, only "
        "for jobs that ask for one) are counted apart in io_slots, the "
        "unclaimed ones (the pilot inventory's io_slots counts them all). "
        "free_cores_by_reason, why they stay free against the idle "
        "production jobs that may run at the site: fits_idle_jobs (idle "
        "jobs fit them, counted up to those jobs' cores: matching takes a "
        "negotiation cycle, or something gwmsmon does not check, like a "
        "pilot's own policy, keeps them off), not_enough_idle_work (more "
        "free cores of fitting shapes than the idle jobs that fit them "
        "need), no_idle_job (no idle production job may run there), or "
        "the check that rules out the most idle jobs: too_few_cores, "
        "too_little_memory, pilot_ends_too_soon (the job's wall time is "
        "longer than the pilot has left before it ends, GLIDEIN_ToDie, or "
        "the pilot is retiring, past GLIDEIN_ToRetire, and takes no new "
        "job). collectors_not_read: collectors whose slots were not read "
        "this cycle (the figures are partial then). "
        "Memory in MB and time left in minutes. weekly_pressure: average "
        "running, idle and free cores per week, from gwmsmon's hourly "
        "history (kept since 2026-12-05).")
    out["notes"] = notes
    return out


def signals(files, base):
    """Facts that may need attention (M3, M5, M6, M7)."""
    notes = []
    drops = files.load("drops.json", required=False, cache=True) or {}
    out = _freshness(drops.get("updated", 0), notes)
    out["drops"] = [dict(d, since=_iso(d["since"]))
                    for d in drops.get("drops", [])[:SIGNALS_LISTED]]
    left = files.load("left_pool.json", required=False, cache=True) or {}
    out["left_pool"] = [
        {"request": r["request"], "left": _iso(r["left"]),
         "first_seen": _iso(r["first_seen"]),
         **{k: r.get(k) for k in ("priority", "campaign", "request_type",
                                  "core_hours", "max_running_cores")}}
        for r in left.get("requests", [])[:SIGNALS_LISTED]]
    if len(left.get("requests", [])) > SIGNALS_LISTED:
        out["left_pool_not_listed"] = (len(left["requests"])
                                       - SIGNALS_LISTED)
    stuck = files.load("stuck.json", required=False, cache=True) or {}
    groups = stuck.get("groups", [])
    # requests beyond the 10 largest are counted, not dropped silently
    out["stuck_at_sites_running_nothing"] = [
        dict(g, requests=dict(list(g["requests"].items())[:10]),
             **({"requests_not_listed": len(g["requests"]) - 10}
                if len(g["requests"]) > 10 else {}))
        for g in groups[:SIGNALS_LISTED]]
    if len(groups) > SIGNALS_LISTED:
        out["stuck_groups_not_listed"] = len(groups) - SIGNALS_LISTED
    health = (files.load("health.json", required=False, cache=True)
              or {}).get("requests", {})
    held = sorted(((n, h["held"]) for n, h in health.items()
                   if h.get("held")), key=lambda kv: -kv[1]["jobs"])
    out["held"] = [
        {"request": n, "jobs": h["jobs"], "cores": h.get("cores", 0),
         "top_hold_codes": dict(sorted(
             ((c, v["jobs"]) for c, v in h.get("by_code", {}).items()),
             key=lambda kv: -kv[1])[:3])}
        for n, h in held[:SIGNALS_LISTED]]
    out["held_totals"] = {"requests": len(held),
                          "jobs": sum(h["jobs"] for _n, h in held)}
    restarted = sorted(((n, h["restarted"]) for n, h in health.items()
                        if h.get("restarted")),
                       key=lambda kv: (-kv[1].get("4+", 0),
                                       -kv[1].get("2-3", 0)))
    out["restarted"] = [dict(r, request=n)
                        for n, r in restarted[:SIGNALS_LISTED]]
    notes.append(
        "drops: running production cores of a site, schedd or request "
        f"under {trends.DROP_SHARE:.0%} of its normal, and at least "
        f"{trends.DROP_MIN_CORES['site']} cores below it "
        f"({trends.DROP_MIN_CORES['request']} for a request); the normal "
        "is the median at the same hour of the week once two weeks are "
        "known, else of the recent cycles (basis says how many hours: up to "
        "24, 6 for a request; kept across restarts); since: when it first "
        "fell under. Sites and schedds seen before and absent now count 0 "
        "(a schedd that does not answer, a site whose pilots are gone); a "
        "request is flagged only while it has idle main jobs (one that is "
        "finishing is not held back). left_pool: requests that have had "
        "no job in the pool for 6 hours, left in the last day and not back "
        "(finished, or the agents stopped submitting: WMStats tells which). "
        "stuck_at_sites_running_nothing: idle production jobs whose sites "
        "all run no job at all now (down, draining, in downtime), by site "
        "list. held: requests with held jobs, by HTCondor hold code. "
        "restarted: idle and running jobs that started before, by how "
        "many earlier starts.")
    out["notes"] = notes
    return out


def trend(files, base, entity, days=90, step="day", hours=None):
    """An entity's production cores over months (M12)."""
    if not _TREND_RE.match(entity):
        raise ToolError(
            f"{entity!r} is not an entity: pool, site:<site>, "
            "schedd:<schedd>, campaign:<campaign> or priority:<B0..B7>")
    if step not in _TREND_STEPS:
        raise ToolError("step must be hour, day or week")
    name = "_summary" if entity == "pool" else entity
    since = int(time.time() - (hours * 3600 if hours else days * 86400))
    data = trends.read_tsv(os.path.join(
        files.basedir, trends.HISTORY_DIR, "hourly",
        trends.entity_file(name)), since) or {"t": []}
    notes = []
    # the hours not rolled up yet (the current one at least) are in the
    # 5-minute file: one partial row per hour, and the data's age from its
    # last row (an hourly row is an hour old when it is written)
    after = data["t"][-1] + 3600 if data["t"] else since
    recent = trends.read_tsv(os.path.join(
        files.basedir, trends.HISTORY_DIR, "5min",
        trends.entity_file(name)), after) or {"t": []}
    if recent["t"]:
        keys = [k for k in recent if k != "t"]
        if not data["t"]:
            data = {"t": [], **{k: [] for k in keys}}
        hours = {}
        for i, t in enumerate(recent["t"]):
            h = hours.setdefault(t // 3600 * 3600, {k: [] for k in keys})
            for k in keys:
                h[k].append(recent[k][i])
        for h in sorted(hours):
            data["t"].append(h)
            for k in keys:
                if k in data:
                    data[k].append(sum(hours[h][k]) / len(hours[h][k]))
    if not data["t"]:
        raise ToolError(f"gwmsmon has no history for {entity} (kept since "
                        "2026-12-05)")
    last = recent["t"][-1] if recent["t"] else data["t"][-1] + 3600
    width = _TREND_STEPS[step]
    keys = [k for k in data if k != "t"]
    buckets = {}
    for i, t in enumerate(data["t"]):
        b = buckets.setdefault(t // width * width, {k: [] for k in keys})
        for k in keys:
            b[k].append(data[k][i])
    out = _freshness(last, notes)
    out["entity"] = entity
    out["step"] = step
    out["t"] = [_iso(t) for t in sorted(buckets)]
    for k in keys:
        out[k] = [round(sum(buckets[t][k]) / len(buckets[t][k]))
                  for t in sorted(buckets)]
    notes.append(
        "Averages per step of gwmsmon's hourly means (hourly rows for "
        "years, kept since 2026-12-05; the hours not rolled up yet, the "
        "current one included, from the 5-minute rows, so the last step "
        "can be partial). "
        "Pool: production CpusInUse and CpusPending (idle cores), "
        "Running and MatchingIdle (jobs), FreeCpus (unclaimed cores seen). "
        "Site: ProdCpus (production running), ProdIdleCpus (idle "
        "production cores that may run there), AllCpus, AnaCpus, T0Cpus "
        "(all jobs, analysis, Tier-0), FreeCpus. Schedd, campaign and "
        "priority block: production CpusInUse and CpusPending.")
    out["notes"] = notes
    return out


def finished_requests(files, base, campaign="", days=30, limit=50):
    """Requests that left the pool, with how long they took (M12)."""
    if campaign:
        _check_name(campaign, "campaign")
    recs = _finished(files, days)
    if campaign:
        recs = [r for r in recs if r.get("campaign") == campaign]
    notes = []
    # left_pool.json is rewritten every cycle; the records only when a
    # request leaves
    out = _freshness((files.load("left_pool.json", required=False,
                                 cache=True) or {}).get("updated", 0), notes)
    by_campaign = {}
    for r in recs:
        by_campaign.setdefault(r.get("campaign") or "unknown", []).append(r)
    out["typical_by_campaign"] = dict(sorted(
        ((c, _typical(rs)) for c, rs in by_campaign.items()),
        key=lambda kv: -kv[1]["requests"])[:30])
    out["requests"] = [dict(r, left=_iso(r["left"]),
                            first_seen=_iso(r["first_seen"]),
                            last_seen=_iso(r["last_seen"]))
                       for r in recs[:limit]]
    out["total"] = len(recs)
    notes.append(
        "A request is recorded once, when it has had no job in the pool for "
        "6 hours (left is its last time seen; one back in the pool is not "
        "listed): first_seen and last_seen in the pool by gwmsmon (kept "
        "since 2026-12-05: first_seen_at_tracking_start marks requests "
        "already running then, whose time in the pool is not known; the "
        "typical values leave them out, requests_with_known_time counts "
        "the rest), core_hours of its jobs, its largest running cores. "
        "Leaving the pool is not finishing: WMStats says whether it "
        "completed.")
    out["notes"] = notes
    return out


# --- The tools: gwmsmon's information by its own entities ---
#
# gwmsmon's five views (production, analysis, global, pool, factory) and
# their entities: requests (production) and tasks (analysis), sites,
# schedds, users, campaigns. One tool per entity, a summary by default
# and more with include=; list() finds and ranks them; history() gives
# any series; gwmsmon() the service itself. The analyses (why idle,
# held jobs and memory, finish, drops, free cores...) are sections of
# these, not tools of their own.

VIEW_DIRS = {"production": "prodview", "analysis": "analysisview",
             "global": "globalview", "pool": "poolview",
             "factory": "factoryview"}
LISTED = 25              # rows in a list, and the largest in an overview
TOP_CODES = 8            # failure codes per window
FAILED_LISTED = 25       # failed jobs listed
_ENTITY_NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:@#-]*"
                             r"(/[A-Za-z0-9][A-Za-z0-9._:@#-]*)?$")
_HISTORY_RE = re.compile(r"^(pool|(request|site|schedd|priority|campaign|"
                         r"fairshare):[A-Za-z0-9][A-Za-z0-9._:@#/-]*)$")


_KEEP = frozenset({"data_as_of", "data_age_seconds", "request", "task",
                   "site", "url", "view", "what", "total", "reason"})
NOTES_LEFT_OUT = ("The notes, which explain the fields, were left out for "
                  "max_chars; the same call without it has them.")


def _fit(out, max_chars):
    """At most max_chars of JSON (0: no limit). From the end of the
    answer, which puts what matters most first: a list is cut, anything
    else left out, until it fits; the answer says what went."""
    if not max_chars or not isinstance(out, dict):
        return out

    def size():
        return len(json.dumps(out, default=str))
    if size() <= max_chars:
        return out
    left, cut = [], {}
    # counted while cutting, so the answer with it stays within the limit
    out["left_out"] = {"sections": left, "lists_cut": cut,
                       "max_chars": max_chars}
    for k in reversed([k for k in out if k != "left_out"]):
        if size() <= max_chars:
            break
        if k in _KEEP:
            continue
        if k == "notes":     # the facts matter more than their legend
            out[k] = [NOTES_LEFT_OUT]
            left.append(k)
            continue
        v = out[k]
        if isinstance(v, list) and len(v) > 1:
            n = len(v)
            while len(out[k]) > 1 and size() > max_chars:
                out[k] = out[k][:len(out[k]) // 2]
            cut[k] = f"{len(out[k])} of {n}"
            if size() <= max_chars:
                break
        left.append(k)
        del out[k]
    return out


def _view_dir(view):
    if view not in VIEW_DIRS:
        raise ToolError(f"view must be one of {', '.join(VIEW_DIRS)}")
    return VIEW_DIRS[view]


def _vload(files, view, *parts, cache=True):
    """A view's file, or None. Per-entity files are not cached."""
    d = _view_dir(view)
    if d == "prodview":
        return files.load(*parts, required=False, cache=cache)
    return files.view(d, *parts, cache=cache)


def _vurl(base, view, *parts):
    return (base + "/" + _view_dir(view) + "/"
            + "/".join(quote(p, safe="/:") for p in parts))


def _check_entity(value, what):
    if not _ENTITY_NAME_RE.match(value) or ".." in value:
        raise ToolError(f"{value!r} is not a {what} name")


def _include(include, allowed):
    """The sections asked for: a comma-separated list, or all."""
    asked = {x.strip() for x in include.split(",") if x.strip()}
    if "all" in asked:
        return set(allowed)
    unknown = asked - set(allowed)
    if unknown:
        raise ToolError(f"unknown section(s) {', '.join(sorted(unknown))}; "
                        f"include takes {', '.join(allowed)} or all")
    return asked


def _sum_counts(subtasks):
    """Running and idle jobs and cores over a totals.json entry."""
    c = _zero()
    for k, st in subtasks.items():
        if k.startswith("_") or not isinstance(st, dict):
            continue
        src = st.get("Summary", st)
        for key in c:
            c[key] += src.get(key, 0)
    return c


def _completions(ec):
    """Jobs finished over 3 hours, 24 hours and 7 days: how many failed,
    and the failure codes with their meaning."""
    out = {}
    for w, d in (ec or {}).get("windows", {}).items():
        if not isinstance(d, dict):
            continue
        fails = sorted(((c, n) for c, n in d.get("codes", {}).items()
                        if c != "0"), key=lambda kv: -kv[1])
        out[w] = {"jobs": d.get("total", 0), "failed": d.get("failures", 0),
                  "failure_rate": d.get("failure_rate", 0),
                  "top_failures": [
                      {"code": c, "jobs": n, "meaning": describe_exit_code(c)}
                      for c, n in fails[:TOP_CODES]]}
    return out


def _efficiency(eff):
    return {w: {k: v for k, v in e.items()
                if k in ("running_eff", "processing_eff", "cpu_hours",
                         "wall_cpu_hours")}
            for w, e in (eff or {}).items() if isinstance(e, dict)}


COMPLETIONS_NOTE = (
    "completions: jobs that finished over 3 hours, 24 hours and 7 days (the "
    "collector keeps 7 days), failed ones (a non-zero WMCore or CMSSW exit "
    "code for production) and the most frequent failure codes with what "
    "they mean. efficiency: running_eff, CPU time over wall time times "
    "cores; processing_eff, the share of slot time spent in jobs that "
    "succeeded.")


def _entries(view, totals):
    """(name, counts) of a view's entries: production requests,
    analysis users, global users."""
    workflows = totals.get("workflows", {})
    if view == "analysis":
        users = {}
        for name, subtasks in workflows.items():
            c = users.setdefault(name.split("/", 1)[0], _zero())
            for k, v in _sum_counts(subtasks).items():
                c[k] += v
        return list(users.items())
    return [(name, _sum_counts(st)) for name, st in workflows.items()]


def _largest(entries, key, label, n=15):
    return [dict(_counts(c), **{label: name})
            for name, c in sorted(entries, key=lambda kv: -kv[1][key])[:n]
            if c[key]]


def overview(files, base, view="production", max_chars=0):
    """A view as a whole, like its front page."""
    return _fit(_overview(files, base, view), max_chars)


def _overview(files, base, view):
    d = _view_dir(view)
    if d == "poolview":
        return _overview_pool(files, base)
    if d == "factoryview":
        return _overview_factory(files, base)
    summary = _vload(files, view, "summary.json")
    if not summary:
        raise ToolError(f"gwmsmon's {view} view is not available: treat it "
                        "as unknown")
    notes = []
    out = _freshness(summary.get("updated", 0), notes)
    out["view"] = view
    out["url"] = _vurl(base, view)
    out["now"] = _counts(summary.get("totals", {}))
    out["averages"] = {w: _counts(c)
                       for w, c in summary.get("averages", {}).items()}
    ec = _vload(files, view, "exit_codes.json") or {}
    out["completions"] = _completions(ec)
    totals = _vload(files, view, "totals.json") or {}
    entries = _entries(view, totals)
    label = "request" if view == "production" else "user"
    # with jobs running or idle now (what the pages list), and those
    # known only by jobs that finished within the 7 days kept
    active = [e for e in entries
              if e[1].get("Running") or e[1].get("MatchingIdle")]
    out["entries"] = len(active)
    out["entries_with_finished_jobs_only"] = len(entries) - len(active)
    notes.append(f"entries: the view's {label}s with jobs running or idle "
                 "now (the pages list these; the global view's page one row "
                 "per user and group); entries_with_finished_jobs_only: "
                 "known only by jobs that finished in the 7 days kept.")
    out["largest_running"] = _largest(entries, "CpusInUse", label)
    out["largest_idle"] = _largest(entries, "CpusPending", label)
    sites = _vload(files, view, "site_summary.json") or {}
    sites = sites.get("sites") or sites
    out["sites_running_most"] = [
        {"site": s, "running_jobs": v.get("Running", 0),
         "running_cores": v.get("CpusInUse", 0),
         "idle_cores_that_may_run_here": v.get("CpusPending", 0)}
        for s, v in sorted(((s, v) for s, v in sites.items()
                            if isinstance(v, dict) and not s.startswith("_")),
                           key=lambda kv: -kv[1].get("CpusInUse", 0))[:15]]
    if view == "production":
        p = pool(files, base, hours=24)
        for k in ("main_jobs", "special_jobs", "main_jobs_by_priority",
                  "by_block"):
            out[k] = p[k]
        w = waiting(files, base)
        out["high_priority_waiting"] = {
            "requests": w["waiting_requests"],
            "idle_cores": w["waiting_idle_cores"],
            "by_reason": w["by_reason"]}
        # the same priority with any share running: a request that runs
        # 18% of its cores and has 129,740 idle is not "waiting" above
        _, index = files.requests()
        hp = [r for r in index.values()
              if r["priority"] >= 110000 and r["main"]["MatchingIdle"]]
        out["high_priority_idle"] = {
            "requests": len(hp),
            "idle_cores": sum(r["main"]["CpusPending"] for r in hp)}
        fc = files.load("free_cores.json", required=False, cache=True) or {}
        out["free_cores"] = fc.get("totals")
        if fc.get("collectors_not_read"):
            out["free_cores_collectors_not_read"] = fc["collectors_not_read"]
        out["pilots_in_pool"] = (files.load(
            "pilots.json", required=False, cache=True) or {}).get("totals")
        out["weekly_pressure"] = trends.weekly_pressure(os.path.join(
            files.basedir, trends.HISTORY_DIR, "hourly", "_summary.tsv"))
        s = signals(files, base)
        out["attention"] = {
            "drops": s["drops"],
            "left_pool_last_day": len(s["left_pool"])
            + s.get("left_pool_not_listed", 0),
            "stuck_at_sites_running_nothing": [
                {"sites": g["sites"], "idle_jobs": g["idle_jobs"],
                 "requests": list(g["requests"]),
                 "requests_not_listed": g.get("requests_not_listed", 0)}
                for g in s["stuck_at_sites_running_nothing"]],
            "held": s["held_totals"]}
        notes.append("Production counts main and special jobs together in "
                     "now, averages and the largest; main_jobs and "
                     "special_jobs apart. high_priority_waiting: requests at "
                     "or above 110000 with 5% or less running, by gwmsmon's "
                     "reason (list(what='requests', state='waiting')); "
                     "high_priority_idle: all requests at or above 110000 "
                     "with idle main jobs, whatever share runs. The "
                     "website's High-Priority Idle tab starts at 85000, "
                     "with any share running. "
                     "free_cores: unclaimed cores, read every cycle, and why "
                     "they stay free (pilots_in_pool.free_cores comes from "
                     "the 30-minute pilot read, so the two differ) "
                     "(fits_idle_jobs, not_enough_idle_work, "
                     "no_idle_job, too_few_cores, "
                     "too_little_memory, pilot_ends_too_soon; by site: "
                     "list(what='sites', sort='free')); weekly_pressure: "
                     "average running, idle and free cores per week. "
                     "attention: running cores far below normal, requests "
                     "that left the pool, work stuck at sites that run "
                     "nothing, held jobs; details in list() and site().")
    elif view == "global":
        fs = _vload(files, view, "fairshare.json") or {}
        out["by_category"] = {k: _counts(v) for k, v in
                              fs.get("categories", {}).items()}
        out["pilots_in_pool"] = (files.load(
            "pilots.json", required=False, cache=True) or {}).get("totals")
        notes.append("The global view counts every job in the pool by user "
                     "(production, analysis, Tier-0 and others) and by "
                     "accounting category.")
    else:
        notes.append("The analysis view counts CRAB jobs by user and task.")
    notes.append(COMPLETIONS_NOTE)
    out["notes"] = notes
    return out


def _schedd_row(name, sd, prod=None):
    run, mx = sd.get("TotalRunningJobs", 0), sd.get("MaxJobsRunning", 0)
    row = {"schedd": name, "type": sd.get("CMSGWMS_Type"),
           "running_jobs": run, "idle_jobs": sd.get("TotalIdleJobs", 0),
           "held_jobs": sd.get("TotalHeldJobs", 0),
           "max_jobs_running": mx,
           "share_of_limit": round(run / mx, 3) if mx else None,
           "duty_cycle": round(sd.get("RecentDaemonCoreDutyCycle", 0), 3),
           "waiting_to_upload": sd.get("TransferQueueNumWaitingToUpload", 0),
           "waiting_to_download": sd.get(
               "TransferQueueNumWaitingToDownload", 0)}
    if prod:
        row["production_running_cores"] = prod.get("CpusInUse", 0)
        row["production_idle_cores"] = prod.get("CpusPending", 0)
    return row


def _overview_pool(files, base):
    summary = files.view("poolview", "summary.json")
    if not summary:
        raise ToolError("gwmsmon's pool view is not available")
    notes = []
    out = _freshness(summary.get("updated", 0), notes)
    out["view"] = "pool"
    out["url"] = _vurl(base, "pool")
    out["totals"] = summary.get("totals", {})
    prod = (files.load("summary.json", required=False, cache=True)
            or {}).get("schedds", {})
    rows = [_schedd_row(n, sd, prod.get(n))
            for n, sd in summary.get("schedds", {}).items()]
    out["schedds_running_most"] = sorted(
        rows, key=lambda r: -r["running_jobs"])[:LISTED]
    out["schedds_busy"] = [r for r in rows if r["duty_cycle"] >= 0.95
                           or (r["share_of_limit"] or 0) >= 0.95]
    out["users_running_most"] = [
        dict(v, user=u) for u, v in sorted(
            summary.get("user_summary", {}).items(),
            key=lambda kv: -kv[1].get("Running", 0))[:15]]
    out["negotiator"] = summary.get("negotiator", {})
    notes.append("The pool view is the schedds (access points): jobs "
                 "running, idle and held by schedd, their limit "
                 "(MaxJobsRunning), duty cycle and file-transfer queues; "
                 "schedd(name) gives one, list(what='schedds') all.")
    out["notes"] = notes
    return out


def _overview_factory(files, base):
    totals = files.view("factoryview", "totals.json")
    if not totals:
        raise ToolError("gwmsmon's factory view is not available")
    notes = []
    out = _freshness(totals.get("updated", 0), notes)
    out["view"] = "factory"
    out["url"] = _vurl(base, "factory")
    out["totals"] = totals.get("totals", {})
    out["sites_most_pilots"] = [
        dict(v, site=s) for s, v in sorted(
            totals.get("sites", {}).items(),
            key=lambda kv: -kv[1].get("Running", 0))[:LISTED]]
    summary = files.view("factoryview", "summary.json") or {}
    if summary.get("errors"):
        out["factory_errors"] = summary["errors"]
    notes.append(f"Pilots (glideins) {factories(files)} have running, "
                 "idle (queued at the site) and held, by site (other "
                 "factories' pilots are not counted); "
                 "site(name, view='factory') gives a site's entries.")
    out["notes"] = notes
    return out


def _request_schedds(files, name):
    """The schedds holding a request's jobs, from schedd_queue.json."""
    data = files.load("schedd_queue.json", required=False, cache=True) or {}
    return sorted(sd for sd, reqs in data.get("schedds", {}).items()
                  if name in reqs)


REQUEST_SECTIONS = ("why_idle", "health", "configurations", "sites",
                    "failures", "history")


def request_tool(files, base, name, view="production", include="",
                 max_chars=0):
    """A production request, or an analysis task (user/task)."""
    sections = _include(include, REQUEST_SECTIONS)
    if view == "production":
        _check_name(name, "request")
        return _fit(_production_request(files, base, name, sections),
                    max_chars)
    if view == "analysis":
        _check_entity(name, "task")
        return _fit(_task(files, base, view, name, sections), max_chars)
    raise ToolError("request() is for production requests and analysis "
                    "tasks; the global view's entries are users: "
                    "user(name, view='global')")


def _production_request(files, base, name, sections):
    out = workflow(files, base, name, hours=24)
    notes = out["notes"]
    ec = files.load(name, "exit_codes.json", required=False) or {}
    out["completions"] = _completions(ec)
    out["efficiency"] = _efficiency(ec.get("efficiency"))
    if ec.get("lifetime_efficiency"):
        lt = ec["lifetime_efficiency"]
        out["efficiency"]["lifetime"] = _efficiency({"x": lt})["x"]
        # not the request's whole life: since gwmsmon counted its first
        # completion (kept until 30 days without one)
        out["efficiency"]["lifetime"]["since"] = (
            _iso(lt["since"]) if lt.get("since") else None)
    if out.get("main_jobs", {}).get("idle_jobs"):
        q = _request_queue(files, name, _request_schedds(files, name))
        if q:
            out["schedd_queue"] = q
            notes.append(
                "schedd_queue: where its idle jobs stand in each of its "
                "schedds' queues, row by row (the most idle first; its "
                "special jobs rank apart from its main jobs): HTCondor's "
                "queue keys, the idle jobs of other requests ranked ahead "
                "(all, and of the same cores, memory and disk), the "
                "largest of those of the same shape. "
                "schedd(name, include='queue') gives the whole queue. "
                + QUEUE_NOTE)
    why = out.get("why_idle")
    if why and "why_idle" not in sections:
        c = max(why["configurations"], key=lambda c: c["idle_jobs"] or 0) \
            if why["configurations"] else {}
        out["why_idle"] = {
            "as_of": why["as_of"], "configurations": len(why[
                "configurations"]),
            "largest": {k: c.get(k) for k in (
                "subtask", "cores", "memory_mb", "walltime_min", "idle_jobs",
                "free_jobs", "slots_fit_free", "slots_fit_busy",
                "pilots_could_fit", "pilots_at_sites", "rules_out_most")},
            "more": "include='why_idle': every configuration, the slots "
                    "and pilots that fit by site, what rules them out, "
                    "what runs there, the schedds, history and what-ifs"}
    health = out.get("jobs_health")
    if health and "health" not in sections:
        out["jobs_health"] = {
            "held_jobs": health.get("held", {}).get("jobs", 0),
            "restarted_jobs": sum(v for k, v in health.get(
                "restarted", {}).items() if k in ("1", "2-3", "4+")),
            "memory_rows": len(health.get("memory", [])),
            "more": "include='health': held jobs by hold code, restarts, "
                    "memory used against asked by subtask"}
    if "configurations" not in sections and \
            len(out.get("job_configurations", [])) > 5:
        n = len(out["job_configurations"])
        out["job_configurations"] = out["job_configurations"][:5]
        out["job_configurations_not_listed"] = n - 5
    site_ec = ec.get("sites", {})
    if "sites" in sections:
        for row in out.get("sites", []):
            if row["site"] in site_ec:
                row["completions"] = site_ec[row["site"]]
        listed = {r["site"] for r in out.get("sites", [])}
        out["sites_finished_only"] = {s: v for s, v in site_ec.items()
                                      if s not in listed}
    elif len(out.get("sites", [])) > 10:
        n = len(out["sites"])
        out["sites"] = out["sites"][:10]
        out["sites_not_listed"] = n - 10
    if "failures" in sections:
        failing = [s for s, v in site_ec.items()
                   if v.get("7d", {}).get("failures")]
        out["failed_jobs"] = _failed_jobs(files, base, "production",
                                          request=name, sites=failing)
    if "history" not in sections:
        out.pop("history", None)
    out["sections"] = sorted(sections)
    notes.append(COMPLETIONS_NOTE)
    notes.append("include= adds: " + ", ".join(REQUEST_SECTIONS)
                 + " (or all).")
    out["notes"] = list(dict.fromkeys(notes))
    return _ordered(out, REQUEST_FIRST, ("notes", "history"))


# what explains a request first: a reader that cuts long answers loses
# the history first
REQUEST_FIRST = ("data_as_of", "data_age_seconds", "request", "url",
                 "in_queue", "priority", "main_jobs", "special_jobs",
                 "idle_since", "reason", "finish", "completions",
                 "efficiency", "why_idle", "jobs_health", "site_lists")


def _ordered(out, first, last):
    keys = ([k for k in first if k in out]
            + [k for k in out if k not in first and k not in last]
            + [k for k in last if k in out])
    return {k: out[k] for k in keys}


def _task(files, base, view, name, sections):
    totals = _vload(files, view, "totals.json") or {}
    subtasks = totals.get("workflows", {}).get(name)
    parts = name.split("/")
    detail = _vload(files, view, *parts, "detail.json", cache=False)
    if subtasks is None and detail is None:
        raise ToolError(f"gwmsmon has no {view} task {name!r} (user/task, "
                        "with jobs in the pool in the last 30 days)")
    notes = []
    out = _freshness(totals.get("updated", 0), notes)
    out["task"] = name
    out["view"] = view
    out["url"] = _vurl(base, view, "request", name)
    out["in_queue"] = subtasks is not None
    out["now"] = _counts(_sum_counts(subtasks or {}))
    sites = (detail or {}).get("sites", {})
    rows = sorted(({"site": s, **_counts(v)} for s, v in sites.items()),
                  key=lambda r: -r["running_cores"])
    ec = _vload(files, view, *parts, "exit_codes.json", cache=False) or {}
    out["completions"] = _completions(ec)
    out["efficiency"] = _efficiency(ec.get("efficiency"))
    if "sites" in sections:
        for r in rows:
            if r["site"] in ec.get("sites", {}):
                r["completions"] = ec["sites"][r["site"]]
        out["sites"] = rows
    else:
        out["sites"] = rows[:10]
        if len(rows) > 10:
            out["sites_not_listed"] = len(rows) - 10
    if "history" in sections:
        samples = _samples(_view_series(files, view, "request:" + name),
                           ("Running", "MatchingIdle", "CpusInUse",
                            "CpusPending"))
        step, grid, vals = _resample(samples, totals.get("updated", 0), 24)
        out["history"] = {"step_seconds": step,
                          "t": [_iso(g) for g in grid],
                          "running_cores": [v["CpusInUse"] if v else None
                                            for v in vals],
                          "idle_cores": [v["CpusPending"] if v else None
                                         for v in vals]}
    notes.append(COMPLETIONS_NOTE)
    out["notes"] = notes
    return out


def _view_series(files, view, entity):
    safe = entity.replace("/", "_").replace(":", "_")
    data = _vload(files, view, "timeseries", safe + ".json", cache=False)
    return (data or {}).get("series", {})


def _failed_jobs(files, base, view, request=None, sites=(), code=None,
                 hours=168, limit=FAILED_LISTED):
    """Failed jobs (newest first) from the per-site records, with the
    link to their log on gwmsmon's pages when EOS has it."""
    cut = time.time() - hours * 3600
    jobs = []
    for s in sites:
        if not _NAME_RE.match(s):
            continue
        data = _vload(files, view, "_sites", s + "_failed_jobs.json",
                      cache=False) or {}
        for req, recs in data.get("requests", {}).items():
            if request and req != request:
                continue
            for r in recs:
                if r.get("ts", 0) < cut or (code and str(r.get("code"))
                                            != code):
                    continue
                jobs.append(dict(r, site=s, request=req))
    jobs.sort(key=lambda j: -j.get("ts", 0))
    out = []
    for j in jobs[:limit]:
        task = (j.get("task") or "").rsplit("/", 1)[-1]
        row = {"time": _iso(j["ts"]) if j.get("ts") else None,
               "request": j["request"], "site": j["site"],
               "task": task, "code": j.get("code"),
               "meaning": describe_exit_code(str(j.get("code"))),
               **{k: j.get(k) for k in ("schedd", "jobid", "retry", "wall",
                                        "rss_mb", "req_mem", "cpus", "host",
                                        "cmssw_events")}}
        if j.get("has_log"):
            row["log_url"] = _vurl(base, view, "log", j["request"], task,
                                   str(j.get("schedd")), str(j.get("jobid")),
                                   str(j.get("retry", 0)))
        out.append(row)
    return {"jobs": out, "matching": len(jobs), "hours": hours}


SITE_SECTIONS = ("requests", "failures", "pilots", "free_cores", "history")


def site_tool(files, base, name, view="production", include="",
              max_chars=0):
    """A site in a view: what runs and waits there, how its jobs end, and
    (production) its free cores, pilots, drops and stuck work."""
    return _fit(_site(files, base, name, view, include), max_chars)


def _site(files, base, name, view, include):
    _check_name(name, "site")
    sections = _include(include, SITE_SECTIONS)
    if view == "factory":
        return _site_factory(files, base, name)
    _view_dir(view)
    if view == "pool":
        raise ToolError("the pool view has no sites; view is production, "
                        "analysis, global or factory")
    if view == "production":
        out = site(files, base, name)
        notes = out["notes"]
    else:
        ss = _vload(files, view, "site_summary.json") or {}
        ss = ss.get("sites") or ss
        if name not in ss:
            raise ToolError(f"gwmsmon's {view} view has nothing at {name!r}")
        notes = []
        out = _freshness((_vload(files, view, "summary.json") or {}).get(
            "updated", 0), notes)
        out["site"] = name
        out["now"] = dict(_counts(ss[name]), idle_jobs_only_here=ss[
            name].get("UniquePressure", 0))
    out["view"] = view
    out["url"] = _vurl(base, view, "site", name)
    sec = dict((_vload(files, view, "site_exit_codes.json") or {}).get(
        "sites", {}).get(name, {}))
    codes_7d = sec.pop("codes_7d", {})
    sec.pop("codes", None)
    eff = sec.pop("efficiency", {})
    comp = {w: dict(v) for w, v in sec.items()
            if w in ("3h", "24h", "7d") and isinstance(v, dict)}
    if "7d" in comp:
        comp["7d"]["top_failures"] = [
            {"code": c, "jobs": n, "meaning": describe_exit_code(c)}
            for c, n in sorted(((c, n) for c, n in codes_7d.items()
                                if c != "0"), key=lambda kv: -kv[1])[
                :TOP_CODES]]
    out["completions"] = comp
    # null, not 0, for a window in which no job finished here
    out["efficiency"] = {w: ({k: e.get(k) for k in ("running_eff",
                                                      "processing_eff")}
                             if comp.get(w, {}).get("total") else None)
                         for w, e in eff.items()}
    if view == "production":
        free = (files.load("free_cores.json", required=False, cache=True)
                or {}).get("sites", {}).get(name)
        out["free_cores"] = free if "free_cores" in sections or not free \
            else {k: free[k] for k in ("free_cores", "free_slots",
                                       "free_cores_by_reason")}
        ft = (files.view("factoryview", "totals.json") or {}).get(
            "sites", {}).get(name)
        out["pilots"] = ft
        out["pilot_inventory"] = (files.load(
            "pilots.json", required=False, cache=True) or {}).get(
            "sites", {}).get(name)
        drops = files.load("drops.json", required=False, cache=True) or {}
        d = [x for x in drops.get("drops", []) if x["entity"] == "site:"
             + name]
        out["drop"] = dict(d[0], since=_iso(d[0]["since"])) if d else None
        stuck = files.load("stuck.json", required=False, cache=True) or {}
        out["stuck_here"] = [
            {"sites": g["sites"], "idle_jobs": g["idle_jobs"],
             "requests": len(g["requests"])}
            for g in stuck.get("groups", []) if name in g["sites"]]
    if "requests" in sections:
        reqs = (_vload(files, view, "_sites", name + ".json", cache=False)
                or {}).get("requests", {})
        rec = (_vload(files, view, "_sites", name + "_exit_codes.json",
                      cache=False) or {}).get("requests", {})
        rows = [dict(_counts(v), request=r, completions=rec.get(r))
                for r, v in reqs.items()]
        rows.sort(key=lambda r: (-r.get("running_cores", 0),
                                 -r.get("idle_cores", 0)))
        # every request in the pool here, then those with only finished
        # jobs here (the last 7 days), most finished first, up to 100 rows
        done = sorted(({"request": r, "completions": v}
                       for r, v in rec.items() if r not in reqs),
                      key=lambda r: -((r["completions"] or {}).get(
                          "7d", {}).get("total", 0)))
        room = max(0, 100 - len(rows))
        out["requests"] = rows + done[:room]
        if len(done) > room:
            out["requests_not_listed"] = len(done) - room
    if "failures" in sections:
        out["failed_jobs"] = _failed_jobs(files, base, view, sites=[name])
    if "pilots" in sections:
        fs = files.view("factoryview", name, "summary.json") or {}
        out["pilot_entries"] = fs.get("entries", {})
    if "history" in sections:
        series = (files.series("site:" + name) if view == "production"
                  else _view_series(files, view, "site:" + name))
        keys = [k for k in series][:12]
        step, grid, vals = _resample(_samples(series, keys), time.time(), 24)
        out["history"] = {"step_seconds": step,
                          "t": [_iso(g) for g in grid],
                          **{k: [v.get(k) if v else None for v in vals]
                             for k in keys}}
    out["sections"] = sorted(sections)
    notes.append(COMPLETIONS_NOTE)
    if view == "production":
        notes.append("free_cores: unclaimed cores here and why they stay "
                     "free (list(what='sites', sort='free') ranks sites); "
                     f"pilots: {factories(files)}' pilots running, idle "
                     "and held here (not other factories'); pilot_inventory: the pilots in the pool here "
                     "(every 30 minutes): how many, their cores and memory "
                     "in all, by size, cores free now, I/O slots apart "
                     "(io_slots: all of them, claimed or not); "
                     "drop: running production cores far below "
                     "normal; stuck_here: idle work whose sites, this one "
                     "among them, all run nothing.")
    notes.append("include= adds: " + ", ".join(SITE_SECTIONS) + " (or all).")
    out["notes"] = list(dict.fromkeys(notes))
    return out


def _site_factory(files, base, name):
    data = files.view("factoryview", name, "summary.json")
    if not data:
        raise ToolError(f"no factory pilots at {name!r}")
    notes = []
    out = _freshness(data.get("updated", 0), notes)
    out["site"] = name
    out["view"] = "factory"
    out["url"] = _vurl(base, "factory", "site", name)
    out["pilots"] = {k: data.get(k) for k in ("Running", "Idle", "Held",
                                               "Entries")}
    out["entries"] = data.get("entries", {})
    notes.append("Each factory entry (a CE queue) by factory: pilots "
                 "running, idle and held, and the entry's limits (maxIdle, "
                 "maxHeld, maxMem MB, maxWalltime s, maxCpus).")
    out["notes"] = notes
    return out


QUEUE_LISTED = 40
QUEUE_NOTE = (
    "queue: the schedd's idle production jobs by request and subtask, in "
    "HTCondor's queue order: JobPrio, then PostJobPrio1, then PostJobPrio2, "
    "higher first (ties here by the oldest idle job). WMCore sets JobPrio "
    "from the request's priority (special jobs 10,000,000 times more), "
    "PostJobPrio1 to minus the job's number of sites and PostJobPrio2 to "
    "minus the agent's task id (an older task in that agent first). The "
    "negotiator takes a schedd's jobs in this order, for each submitter; "
    "a job is offered a slot only if it fits it (cores, memory, disk, "
    "sites). idle_jobs_ahead: idle jobs of the rows ranked ahead; "
    "running_jobs: the row's jobs running now. Facts, not a reason: "
    "gwmsmon draws no conclusion from them.")


def _queue(files, schedd):
    """The schedd's idle production jobs in HTCondor's queue order, as
    rows with the idle jobs ranked ahead of each; None without data."""
    data = files.load("schedd_queue.json", required=False, cache=True)
    if data is None:
        return None
    rows = []
    for req, subtasks in (data.get("schedds", {}).get(schedd) or {}).items():
        for st, keys in subtasks.items():
            for key, v in keys.items():
                if not v.get("IdleJobs"):
                    continue
                prio, p1, p2, cores, mem, disk, nsites = (
                    int(x) for x in key.split("|"))
                prefix = "/" + req + "/"
                rows.append({
                    "request": req,
                    "subtask": st[len(prefix):] if st.startswith(prefix)
                    else st,
                    "job_prio": prio, "post_job_prio1": p1,
                    "post_job_prio2": p2, "cores": cores, "memory_mb": mem,
                    "disk_kb": disk, "sites": nsites,
                    "idle_jobs": v["IdleJobs"],
                    "idle_cores": v.get("IdleCores", 0),
                    "running_jobs": v.get("RunningJobs", 0),
                    "oldest_idle": _iso(v["OldestIdleQDate"])
                    if v.get("OldestIdleQDate") else None,
                    "_qdate": v.get("OldestIdleQDate") or 0})
    rows.sort(key=lambda r: (-r["job_prio"], -r["post_job_prio1"],
                             -r["post_job_prio2"], r["_qdate"]))
    ahead = 0
    for i, r in enumerate(rows):
        same = (i and (rows[i - 1]["job_prio"], rows[i - 1]["post_job_prio1"],
                       rows[i - 1]["post_job_prio2"])
                == (r["job_prio"], r["post_job_prio1"], r["post_job_prio2"]))
        if not same:
            r["idle_jobs_ahead"] = ahead
        else:   # equal keys: ranked together
            r["idle_jobs_ahead"] = rows[i - 1]["idle_jobs_ahead"]
        ahead += r["idle_jobs"]
    for r in rows:
        r.pop("_qdate")
    return rows


def _request_queue(files, name, schedds):
    """Where the request's idle jobs stand in each of its schedds'
    queues, row by row (its main jobs and its special jobs rank
    differently): the idle jobs of other requests ranked ahead of the
    row, all of them and those of the same cores, memory and disk, and
    the largest of them."""
    def key(r):
        return (r["job_prio"], r["post_job_prio1"], r["post_job_prio2"])
    out = []
    for sd in schedds:
        rows = _queue(files, sd)
        if not rows:
            continue
        mine = sorted((r for r in rows if r["request"] == name),
                      key=lambda r: -r["idle_jobs"])
        if not mine:
            continue
        standing = []
        for r in mine[:5]:
            ahead = [o for o in rows if o["request"] != name
                     and key(o) > key(r)]
            shape = (r["cores"], r["memory_mb"], r["disk_kb"])
            same = [o for o in ahead
                    if (o["cores"], o["memory_mb"], o["disk_kb"]) == shape]
            standing.append(dict(
                {k: r[k] for k in (
                    "subtask", "job_prio", "post_job_prio1",
                    "post_job_prio2", "cores", "memory_mb", "disk_kb",
                    "sites", "idle_jobs", "running_jobs", "oldest_idle")},
                idle_jobs_of_others_ahead=sum(o["idle_jobs"] for o in ahead),
                idle_jobs_of_others_ahead_same_shape=sum(
                    o["idle_jobs"] for o in same),
                largest_ahead_same_shape=[{k: o[k] for k in (
                    "request", "subtask", "job_prio", "post_job_prio1",
                    "post_job_prio2", "sites", "idle_jobs", "running_jobs")}
                    for o in sorted(same, key=lambda o: -o["idle_jobs"])[:3]]))
        out.append({"schedd": sd, "its_rows": standing})
    return out


def schedd(files, base, name, include=""):
    """One schedd (access point): its health, limits and jobs."""
    _check_entity(name, "schedd")       # CRAB schedds are crab3@host
    summary = files.view("poolview", "summary.json") or {}
    sd = summary.get("schedds", {}).get(name)
    if sd is None:
        raise ToolError(f"gwmsmon knows no schedd {name!r}")
    notes = []
    out = _freshness(summary.get("updated", 0), notes)
    out["url"] = _vurl(base, "pool", "schedd", name)
    prod = (files.load("summary.json", required=False, cache=True)
            or {}).get("schedds", {}).get(name)
    out.update(_schedd_row(name, sd, prod))
    out["by_universe"] = {
        u: {"running": sd.get(u + "Running", 0), "idle": sd.get(u + "Idle", 0),
            "held": sd.get(u + "Held", 0)}
        for u in ("vanilla", "scheduler", "local", "other")}
    out["daemon"] = {k: sd.get(k) for k in (
        "ShadowsRunning", "MonitorSelfAge", "MonitorSelfCPUUsage",
        "MonitorSelfResidentSetSize", "RecentJobsStarted",
        "RecentJobsCompleted", "RecentJobsExited", "CondorVersion")}
    aux = sd.get("_aux", {})
    out["held_by_hold_code"] = dict(sorted(
        aux.get("held_by_reason", {}).items(), key=lambda kv: -kv[1]))
    out["service_jobs"] = {k: aux.get(k, 0) for k in (
        "dagman_count", "scheduler_other", "local_universe", "long_idle")}
    dags = sorted(aux.get("dagman", {}).values(),
                  key=lambda d: (-d.get("nodes_failed", 0),
                                 -d.get("nodes_total", 0)))
    out["dagmans_most_failed_nodes"] = dags[:5]
    tasks = sorted(sd.get("_tasks", {}).items(),
                   key=lambda kv: (-kv[1].get("Running", 0),
                                   -kv[1].get("MatchingIdle", 0)))
    out["tasks_running_most"] = [dict(v, task=t) for t, v in tasks[:LISTED]]
    out["tasks"] = len(tasks)
    ql = files.view("poolview", "query_load.json") or {}
    last = ql.get("last_cycle", {})
    out["gwmsmon_queries_last_cycle"] = [
        q for q in last.get("queries", []) if q.get("target") == name]
    out["gwmsmon_skipped_last_cycle"] = [
        q for q in last.get("skipped", []) if q.get("target") == name]
    notes.append("share_of_limit: running jobs over MaxJobsRunning; "
                 "duty_cycle: the schedd's RecentDaemonCoreDutyCycle (near "
                 "1, it cannot keep up); held_by_hold_code: HTCondor's "
                 "HoldReasonCode; long_idle: idle jobs queued over an hour "
                 "ago (QDate); "
                 "gwmsmon_queries_last_cycle: what gwmsmon asked of it.")
    asked = _include(include, ("queue",))
    if "queue" in asked:
        rows = _queue(files, name)
        if rows is None:
            notes.append("queue: not recorded yet (schedd_queue.json).")
        else:
            out["queue"] = rows[:QUEUE_LISTED]
            if len(rows) > QUEUE_LISTED:
                out["queue_rows_not_listed"] = len(rows) - QUEUE_LISTED
            notes.append(QUEUE_NOTE)
    else:
        notes.append("include='queue' adds its idle production jobs in "
                     "HTCondor's queue order.")
    out["notes"] = notes
    return out


def user(files, base, name, view="analysis"):
    """A user: analysis (CRAB tasks), global (all their jobs by task and
    accounting group) or pool (by schedd type)."""
    _check_entity(name, "user")
    if view not in ("analysis", "global", "pool"):
        raise ToolError("user() takes view analysis, global or pool")
    notes = []
    if view == "pool":
        summary = files.view("poolview", "summary.json") or {}
        u = summary.get("user_summary", {}).get(name)
        if u is None:
            raise ToolError(f"no user {name!r} in the pool view")
        out = _freshness(summary.get("updated", 0), notes)
        out.update(user=name, view=view, now=u)
        out["notes"] = notes
        return out
    totals = _vload(files, view, "totals.json") or {}
    workflows = totals.get("workflows", {})
    if view == "analysis":
        tasks = {k: v for k, v in workflows.items()
                 if k.startswith(name + "/")}
        groups = None
    else:
        entry = workflows.get(name) or {}
        tasks = {k: v for k, v in entry.items()
                 if not k.startswith("_") and isinstance(v, dict)}
        groups = entry.get("_group_stats")
    if not tasks:
        raise ToolError(f"gwmsmon has no {view} user {name!r} with jobs now")
    out = _freshness(totals.get("updated", 0), notes)
    out["user"] = name
    out["view"] = view
    out["url"] = _vurl(base, view, "user" if view == "analysis" else
                       "request", name)
    rows = [(t, _sum_counts({"x": v}) if "Summary" not in v else
             _sum_counts(v)) for t, v in tasks.items()]
    total = _zero()
    for _t, c in rows:
        for k in total:
            total[k] += c[k]
    out["now"] = _counts(total)
    if groups:
        out["by_group"] = {g: _counts(c) for g, c in groups.items()}
    comp = (_vload(files, view, "wf_completion.json") or {}).get(
        "workflows", {})
    prefix = "" if view == "analysis" else name + "/"
    out["tasks"] = len(rows)
    out["tasks_largest"] = [
        dict(_counts(c), task=t,
             completions_7d=comp.get(prefix + t, {}).get("windows", {}).get(
                 "7d")) for t, c in sorted(
            rows, key=lambda kv: (-kv[1]["CpusInUse"],
                                  -kv[1]["CpusPending"]))[:LISTED]]
    if view == "analysis":
        xref = (_vload(files, view, "completion_cross_reference.json")
                or {}).get(name, {})
        cpu = sum(v[8] for v in xref.values() if len(v) >= 10)
        wall = sum(v[9] for v in xref.values() if len(v) >= 10)
        out["cpu_efficiency_7d"] = round(cpu / wall, 4) if wall else None
        notes.append("Tasks are user/task, as request(name, "
                     "view='analysis') takes them.")
    else:
        notes.append("The global view's tasks of a user: production "
                     "requests, CRAB tasks, Tier-0 and others; by_group: "
                     "the accounting groups.")
    out["notes"] = notes
    return out


LIST_WHAT = ("requests", "sites", "schedds", "users", "campaigns",
             "releases", "exit_codes", "failed_jobs", "groups", "tiers")


def list_tool(files, base, what, view="production", state="", sort="",
              min_priority=0, campaign="", site="", code="", hours=168,
              days=30, limit=LISTED, min_hours=0.0, max_running_share=0.05,
              max_chars=0):
    """Find and rank gwmsmon's entities."""
    return _fit(_list(files, base, what, view, state, sort, min_priority,
                      campaign, site, code, hours, days, limit, min_hours,
                      max_running_share), max_chars)


def _list(files, base, what, view, state, sort, min_priority, campaign,
          site, code, hours, days, limit, min_hours, max_running_share):
    if what not in LIST_WHAT:
        raise ToolError(f"what must be one of {', '.join(LIST_WHAT)}")
    _view_dir(view)
    for v, label in ((campaign, "campaign"), (site, "site")):
        if v:
            _check_name(v, label)
    if code and not re.match(r"^[A-Za-z0-9:_-]+$", code):
        raise ToolError(f"{code!r} is not an exit code")
    fn = {"requests": _list_requests, "sites": _list_sites,
          "schedds": _list_schedds, "users": _list_users,
          "campaigns": _list_campaigns, "releases": _list_releases,
          "exit_codes": _list_exit_codes,
          "failed_jobs": _list_failed, "groups": _list_groups,
          "tiers": _list_tiers}[what]
    return fn(files, base, view=view, state=state, sort=sort,
              min_priority=min_priority, campaign=campaign, site=site,
              code=code, hours=hours, days=days, limit=limit,
              min_hours=min_hours, max_running_share=max_running_share)


def _sorted_rows(rows, sort, keys, default):
    key = sort or default
    if key not in keys:
        raise ToolError(f"sort takes {', '.join(keys)}")
    field, reverse = keys[key]
    return sorted(rows, key=lambda r: (r.get(field) is None,
                                       -(r.get(field) or 0) if reverse
                                       else (r.get(field) or 0)))


def _list_out(files, updated, what, view, rows, limit, notes, **extra):
    out = _freshness(updated, notes)
    out.update(what=what, view=view, total=len(rows))
    out.update(extra)
    out[what] = rows[:limit]
    if len(rows) > limit:
        out["not_listed"] = len(rows) - limit
    out["notes"] = notes
    return out


def _list_requests(files, base, view, state, sort, min_priority, campaign,
                   site, limit, days, min_hours, max_running_share, **_):
    if view == "production" and state == "waiting":
        return waiting(files, base, min_priority=min_priority or 110000,
                       max_running_share=max_running_share,
                       min_hours=min_hours, limit=limit)
    if state == "left":
        if view != "production":
            raise ToolError("state='left' is kept for production requests")
        return finished_requests(files, base, campaign=campaign, days=days,
                                 limit=limit)
    if state:
        raise ToolError("state takes '' (in the pool now), 'waiting' or "
                        "'left'")
    notes = []
    if view == "production":
        totals, index = files.requests()
        life = (files.load("history", "request_life.json", required=False,
                           cache=True) or {})
        comp = (files.load("wf_completion.json", required=False, cache=True)
                or {}).get("workflows", {})
        health = (files.load("health.json", required=False, cache=True)
                  or {}).get("requests", {})
        names = set(index)
        if site:
            names &= set((files.load("_sites", site + ".json",
                                     required=False) or {}).get(
                "requests", {}))
        rows = []
        for n in names:
            r = index[n]
            if r["priority"] < min_priority:
                continue
            camp = life.get(n, {}).get("campaign")
            if campaign and camp != campaign:
                continue
            c24 = comp.get(n, {}).get("windows", {}).get("24h", {})
            h = health.get(n, {})
            rows.append(dict(
                _counts(r["main"]), request=n, priority=r["priority"],
                campaign=camp,
                special_running_cores=r["special"]["CpusInUse"],
                special_idle_cores=r["special"]["CpusPending"],
                completed_24h=c24.get("total"),
                failure_rate_24h=c24.get("failure_rate"),
                held_jobs=h.get("held", {}).get("jobs", 0),
                restarted_jobs=sum(v for k, v in h.get(
                    "restarted", {}).items() if k in ("1", "2-3", "4+"))))
        keys = {"running": ("running_cores", True),
                "idle": ("idle_cores", True),
                "priority": ("priority", True),
                "failures": ("failure_rate_24h", True),
                "completed": ("completed_24h", True),
                "held": ("held_jobs", True),
                "restarted": ("restarted_jobs", True)}
        rows = _sorted_rows(rows, sort, keys, "running")
        notes.append("Production requests in the pool now: main jobs' "
                     "counts, special jobs' cores apart, jobs finished "
                     "over 24 hours and the failure rate, held jobs, and "
                     "idle or running jobs that started before. "
                     "state='waiting': "
                     "high-priority requests waiting, with gwmsmon's "
                     "reason; state='left': requests that left the pool. "
                     "request(name) gives one.")
        return _list_out(files, totals.get("updated", 0), "requests", view,
                         rows, limit, notes)
    if view != "analysis":
        raise ToolError("requests are production requests and analysis "
                        "tasks; the global view lists users: "
                        "list(what='users', view='global')")
    totals = _vload(files, view, "totals.json") or {}
    comp = (_vload(files, view, "wf_completion.json") or {}).get(
        "workflows", {})
    rows = []
    for n, st in totals.get("workflows", {}).items():
        c24 = comp.get(n, {}).get("windows", {}).get("24h", {})
        rows.append(dict(_counts(_sum_counts(st)), task=n,
                         completed_24h=c24.get("total"),
                         failure_rate_24h=c24.get("failure_rate")))
    keys = {"running": ("running_cores", True), "idle": ("idle_cores", True),
            "failures": ("failure_rate_24h", True),
            "completed": ("completed_24h", True)}
    rows = _sorted_rows(rows, sort, keys, "running")
    notes.append("Analysis tasks (user/task) in the pool now.")
    return _list_out(files, totals.get("updated", 0), "requests", view,
                     rows, limit, notes)


def _list_sites(files, base, view, sort, limit, **_):
    if view in ("pool",):
        raise ToolError("the pool view has no sites")
    notes = []
    if view == "factory":
        totals = files.view("factoryview", "totals.json") or {}
        rows = [dict(v, site=s) for s, v in totals.get("sites", {}).items()]
        rows = _sorted_rows(rows, sort, {"running": ("Running", True),
                                         "idle": ("Idle", True),
                                         "held": ("Held", True)}, "running")
        notes.append(f"Pilots by site, from {factories(files)} only.")
        return _list_out(files, totals.get("updated", 0), "sites", view,
                         rows, limit, notes)
    ss = _vload(files, view, "site_summary.json") or {}
    ss = ss.get("sites") or ss
    updated = files.mtime("site_summary.json", view=_view_dir(view))
    sec = (_vload(files, view, "site_exit_codes.json") or {}).get("sites", {})
    free, pilots, dropped, inv = {}, {}, set(), {}
    if view == "production":
        inv = (files.load("pilots.json", required=False, cache=True)
               or {}).get("sites", {})
        free = (files.load("free_cores.json", required=False, cache=True)
                or {}).get("sites", {})
        pilots = (files.view("factoryview", "totals.json") or {}).get(
            "sites", {})
        dropped = {d["entity"][5:] for d in (files.load(
            "drops.json", required=False, cache=True) or {}).get("drops", [])
            if d["entity"].startswith("site:")}
    rows = []
    for s in set(k for k, v in ss.items() if isinstance(v, dict)
                 and not k.startswith("_")) | set(free):
        v = ss.get(s, {})
        c = sec.get(s, {})
        row = {"site": s, "running_jobs": v.get("Running", 0),
               "running_cores": v.get("CpusInUse", 0),
               "idle_cores_that_may_run_here": v.get("CpusPending", 0),
               "idle_jobs_only_here": v.get("UniquePressure", 0),
               "requests": v.get("RequestCount"),
               "completed_24h": c.get("24h", {}).get("total"),
               "failure_rate_24h": c.get("24h", {}).get("failure_rate"),
               "running_eff_24h": c.get("efficiency", {}).get(
                   "24h", {}).get("running_eff")}
        if view == "production":
            row["free_cores"] = free.get(s, {}).get("free_cores", 0)
            row["pilots_running"] = pilots.get(s, {}).get("Running")
            row["pilots_in_pool"] = inv.get(s, {}).get("pilots")
            row["pilot_cores"] = inv.get(s, {}).get("cores")
            row["dropped"] = s in dropped
        rows.append(row)
    keys = {"running": ("running_cores", True),
            "idle": ("idle_cores_that_may_run_here", True),
            "only_here": ("idle_jobs_only_here", True),
            "failures": ("failure_rate_24h", True),
            "efficiency": ("running_eff_24h", False),
            "free": ("free_cores", True),
            "pilot_cores": ("pilot_cores", True)}
    rows = _sorted_rows(rows, sort, keys, "running")
    notes.append("Sites of the view: running jobs and cores, idle cores "
                 "that may run there and jobs that may run only there, "
                 "finished jobs and failure rate over 24 hours, CPU "
                 f"efficiency; production: free cores, {factories(files)}' "
                 "pilots running (pilots_running; pilots_in_pool counts "
                 "every pilot), and whether production dropped far below "
                 "normal. site(name) gives one.")
    return _list_out(files, updated, "sites", view, rows, limit, notes)


def _list_schedds(files, base, sort, limit, **_):
    summary = files.view("poolview", "summary.json") or {}
    prod = (files.load("summary.json", required=False, cache=True)
            or {}).get("schedds", {})
    rows = [_schedd_row(n, sd, prod.get(n))
            for n, sd in summary.get("schedds", {}).items()]
    keys = {"running": ("running_jobs", True), "idle": ("idle_jobs", True),
            "held": ("held_jobs", True), "duty": ("duty_cycle", True),
            "limit": ("share_of_limit", True),
            "uploads": ("waiting_to_upload", True)}
    rows = _sorted_rows(rows, sort, keys, "running")
    return _list_out(files, summary.get("updated", 0), "schedds", "pool",
                     rows, limit, ["All schedds (access points) of the pool; "
                                   "schedd(name) gives one."])


def _list_users(files, base, view, sort, limit, **_):
    notes = []
    if view == "pool":
        summary = files.view("poolview", "summary.json") or {}
        rows = [dict(v, user=u) for u, v in summary.get(
            "user_summary", {}).items()]
        rows = _sorted_rows(rows, sort, {"running": ("Running", True),
                                         "idle": ("MatchingIdle", True),
                                         "held": ("Held", True)}, "running")
        return _list_out(files, summary.get("updated", 0), "users", view,
                         rows, limit, ["Users by their jobs in all schedds."])
    if view not in ("analysis", "global"):
        raise ToolError("users are in the analysis, global and pool views")
    totals = _vload(files, view, "totals.json") or {}
    rows = [dict(_counts(c), user=u) for u, c in _entries(view, totals)]
    rows = _sorted_rows(rows, sort, {"running": ("running_cores", True),
                                     "idle": ("idle_cores", True)},
                        "running")
    notes.append("user(name, view) gives one.")
    return _list_out(files, totals.get("updated", 0), "users", view, rows,
                     limit, notes)


# WMCore's special tasks: their jobs get JobPrio above SPECIAL_JOB_PRIO
_SPECIAL_TASK_RE = re.compile(r"(Merge|Cleanup|LogCollect|Harvest)")


def _memory_groups(files, key):
    """Main jobs' memory used against asked, by campaign or release
    (spec M4), from health.json: running jobs now and finished jobs."""
    health = (files.load("health.json", required=False, cache=True)
              or {}).get("requests", {})
    workflows = (files.load("totals.json", required=False, cache=True)
                 or {}).get("workflows", {})

    def main(request, st):
        """Main jobs by priority, as everywhere else; for a request no
        longer in the pool, by the special tasks' names (TaskChain steps
        such as /req/GEN/SIM are main jobs too)."""
        prio = workflows.get(request, {}).get(st, {}).get("_prio")
        if prio is not None:
            return prio < SPECIAL_JOB_PRIO
        return not _SPECIAL_TASK_RE.search(st.rsplit("/", 1)[-1])
    groups = {}
    for request, r in health.items():
        name = str(r.get(key) or "").split(",")[0] or "unknown"
        g = groups.setdefault(name, {
            "requests": 0, "running": [0] * MEMORY_BUCKETS,
            "finished": [0] * MEMORY_BUCKETS, "running_used_mb_max": 0,
            "finished_used_mb_max": 0, "finished_jobs": 0,
            "finished_used_over_asked": 0, "asked_mb": {}})
        g["requests"] += 1
        for store, prefix in (("memory", "running"),
                              ("memory_finished", "finished")):
            for st, by_asked in r.get(store, {}).items():
                if not main(request, st):
                    continue
                for asked, m in by_asked.items():
                    hist = m.get("hist") or []
                    if len(hist) == MEMORY_BUCKETS:
                        g[prefix] = [a + b for a, b in zip(g[prefix], hist)]
                    g[prefix + "_used_mb_max"] = max(
                        g[prefix + "_used_mb_max"], m.get("used_mb_max", 0))
                    if prefix == "finished":
                        g["finished_jobs"] += m.get("jobs", 0)
                        g["finished_used_over_asked"] += m.get(
                            "used_over_asked", 0)
                    g["asked_mb"][asked] = g["asked_mb"].get(asked, 0) + sum(
                        hist)
    out = {}
    for name, g in groups.items():
        out[name] = {
            "requests": g["requests"],
            "running_measured": sum(g["running"]),
            "running_used_pct_median_at_most": _pct_at_most(g["running"],
                                                            0.5),
            "running_used_pct_p95_at_most": _pct_at_most(g["running"], 0.95),
            "running_used_mb_max": g["running_used_mb_max"],
            "finished_jobs": g["finished_jobs"],
            "finished_used_pct_median_at_most": _pct_at_most(g["finished"],
                                                             0.5),
            "finished_used_pct_p95_at_most": _pct_at_most(g["finished"],
                                                          0.95),
            "finished_used_mb_max": g["finished_used_mb_max"],
            "finished_used_over_asked": g["finished_used_over_asked"],
            "jobs_by_memory_asked_mb": dict(sorted(
                g["asked_mb"].items(), key=lambda kv: -kv[1])[:5])}
    return out


MEMORY_GROUP_NOTE = (
    "memory: the main jobs' memory used (ResidentSetSize_RAW, the most each "
    "used) against asked, over the campaign's or release's requests that "
    "gwmsmon has seen since 2026-12-05: running jobs now and finished "
    "jobs (two separate sets, not added up; jobs_by_memory_asked_mb "
    "counts both); the median and 95th percentile of used/asked in steps "
    "of 10% (null: above 300%), the most any job used, and finished jobs "
    "that used more than they asked. Main jobs by priority (TaskChain "
    "steps included); a request's campaign and release are its first "
    "step's, kept after it leaves. A job is killed when it uses more than "
    "it asks: compare the peaks and the 95th percentile, not the median.")


def _list_releases(files, base, sort, limit, **_):
    mem = _memory_groups(files, "cmssw")
    rows = [dict(v, release=k) for k, v in mem.items()]
    rows = _sorted_rows(rows, sort, {
        "requests": ("requests", True),
        "running": ("running_measured", True),
        "finished": ("finished_jobs", True),
        "over_asked": ("finished_used_over_asked", True)}, "requests")
    data = files.load("health.json", required=False, cache=True) or {}
    return _list_out(files, data.get("updated", 0), "releases",
                     "production", rows, limit, [
                         "CMSSW releases of production requests (a "
                         "request's first step's), with their main jobs' "
                         "memory. " + MEMORY_GROUP_NOTE])


def _list_campaigns(files, base, sort, limit, days, **_):
    life = files.load("history", "request_life.json", required=False,
                      cache=True) or {}
    camps = {}
    for r in life.values():
        if r.get("left"):
            continue
        c = camps.setdefault(r.get("campaign") or "unknown", {
            "requests": 0, "running_cores": 0, "idle_cores": 0})
        c["requests"] += 1
        c["running_cores"] += r.get("running_cores", 0)
        c["idle_cores"] += r.get("idle_cores", 0)
    finished = {}
    for r in _finished(files, max(days, 1)):
        finished.setdefault(r.get("campaign") or "unknown", []).append(r)
    memory = _memory_groups(files, "campaign")
    rows = [dict(v, campaign=k,
                 finished=_typical(finished[k]) if k in finished else None,
                 memory=memory.get(k))
            for k, v in camps.items()]
    rows += [{"campaign": k, "requests": 0, "running_cores": 0,
              "idle_cores": 0, "finished": _typical(v)}
             for k, v in finished.items() if k not in camps]
    rows = _sorted_rows(rows, sort, {"running": ("running_cores", True),
                                     "idle": ("idle_cores", True),
                                     "requests": ("requests", True)},
                        "running")
    return _list_out(files, files.mtime("history", "request_life.json"),
                     "campaigns", "production",
                     rows, limit, [
                         "Production campaigns: requests in the pool now "
                         "with their running and idle cores (main and "
                         "special jobs), and requests of the campaign that "
                         f"left the pool in the last {days} days, typical "
                         "time in the pool and core-hours (kept since "
                         "2026-12-05). history('campaign:<name>') gives "
                         "its cores over time. " + MEMORY_GROUP_NOTE])


def _list_exit_codes(files, base, view, code, hours, limit, **_):
    if view in ("pool", "factory"):
        raise ToolError("exit codes are in the production, analysis and "
                        "global views")
    w = "3h" if hours <= 3 else "24h" if hours <= 24 else "7d"
    notes = []
    if not code:
        ec = _vload(files, view, "exit_codes.json") or {}
        d = ec.get("windows", {}).get(w, {})
        rows = [{"code": c, "jobs": n, "meaning": describe_exit_code(c)}
                for c, n in sorted(d.get("codes", {}).items(),
                                   key=lambda kv: -kv[1])]
        notes.append(f"Exit codes of the jobs that finished over {w}, the "
                     "most frequent first (0 is success). code= gives one "
                     "code's requests, sites and users.")
        return _list_out(files, ec.get("updated", 0), "exit_codes", view,
                         rows, limit, notes, window=w,
                         jobs=d.get("total", 0), failed=d.get("failures", 0))
    data = _vload(files, view, "_exitcodes", code.replace(":", "_")
                  + ".json", cache=False)
    if not data:
        raise ToolError(f"no job finished with exit code {code} in 7 days")
    src = data.get("window_detail", {}).get(w) or data
    rows = [{"request": r, "jobs": n,
             "request_jobs": src.get("wf_totals", {}).get(r),
             "share": (round(n / src["wf_totals"][r], 4)
                       if src.get("wf_totals", {}).get(r) else None)}
            for r, n in sorted(src.get("workflows", {}).items(),
                               key=lambda kv: -kv[1])]
    notes.append(f"The requests (tasks, users) whose jobs finished with "
                 f"exit code {code} over {w}: how many, out of how many "
                 "that finished, and the sites and users most hit.")
    return _list_out(files, data.get("updated", 0), "exit_codes", view,
                     rows, limit, notes, code=code,
                     meaning=describe_exit_code(code), window=w,
                     sites=dict(sorted(src.get("sites", {}).items(),
                                       key=lambda kv: -kv[1])[:15]),
                     users=dict(sorted(src.get("users", {}).items(),
                                       key=lambda kv: -kv[1])[:15]))


def _list_failed(files, base, view, site, code, hours, limit, **_):
    if view in ("pool", "factory"):
        raise ToolError("failed jobs are in the production, analysis and "
                        "global views")
    if not site:
        raise ToolError("failed_jobs needs a site (site=); for one request "
                        "use request(name, include='failures'); exit codes "
                        "across the view: list(what='exit_codes')")
    r = _failed_jobs(files, base, view, sites=[site], code=code or None,
                     hours=hours, limit=limit)
    notes = ["Failed jobs at the site, newest first, with their exit code "
             "and meaning, resources and host; log_url opens the job's "
             "log on gwmsmon's pages (CERN SSO) when EOS has it."]
    # the view's heartbeat: a site's file changes only when a job fails
    out = _freshness((_vload(files, view, "summary.json") or {}).get(
        "updated", 0), notes)
    out.update(what="failed_jobs", view=view, site=site, **r)
    out["notes"] = notes
    return out


def _list_groups(files, base, **_):
    fs = files.view("globalview", "fairshare.json") or {}
    rows = [dict(_counts(v), group=g) for g, v in
            fs.get("categories", {}).items()]
    rows.sort(key=lambda r: -r["running_cores"])
    return _list_out(files, fs.get("updated", 0), "groups", "global", rows,
                     LISTED, ["Jobs by accounting category (group) in the "
                              "whole pool. list(what='tiers') gives each "
                              "group's share of each tier against its "
                              "quota."])


def _list_tiers(files, base, **_):
    acc = files.view("globalview", "accounting.json") or {}
    out_tiers = {}
    for tier, groups in acc.get("groups", {}).items():
        used = {}
        for u in acc.get("users", {}).get(tier, []):
            g = u.get("group", "")
            used[g] = used.get(g, 0) + int(u.get("WeightedResourcesUsed", 0))
        total = sum(g.get("EffectiveQuota", 0) for g in groups.values())
        demanding = {g for g, v in groups.items()
                     if v.get("Requested", 0) > v.get("EffectiveQuota", 0)}
        dq = sum(groups[g].get("ConfigQuota", 0) for g in demanding)
        rows = []
        for g, v in groups.items():
            share = used.get(g, 0) / total if total else 0
            exp = (v.get("ConfigQuota", 0) / dq
                   if g in demanding and dq else None)
            rows.append({"group": g, "cores_used": used.get(g, 0),
                         "share": round(share, 4),
                         "expected_share": round(exp, 4) if exp else None,
                         "fulfillment": round(share / exp, 3) if exp else None,
                         "config_quota": v.get("ConfigQuota"),
                         "requested": v.get("Requested"),
                         "surplus_policy": v.get("SurplusPolicy")})
        rows.sort(key=lambda r: -r["cores_used"])
        out_tiers[tier] = {
            "cores": int(round(total)), "groups": rows,
            "unclaimed": acc.get("unclaimed_by_tier", {}).get(tier)}
    notes = ["Each tier's cores (the negotiators' EffectiveQuota) and each "
             "accounting group's use of them: share used, the share pure "
             "byquota would give it when it asks for more than its quota "
             "(expected_share), and fulfillment (share over expected: below "
             "1, the group gets less than its quota says)."]
    out = _freshness(acc.get("updated", 0), notes)
    out.update(what="tiers", view="global", tiers=out_tiers)
    out["notes"] = notes
    return out


def history(files, base, entity, view="production", hours=24, step=""):
    """Any series gwmsmon keeps, over hours to years."""
    if not _HISTORY_RE.match(entity) or ".." in entity:
        raise ToolError(
            f"{entity!r} is not an entity: pool, request:<name>, "
            "site:<site>, schedd:<schedd>, priority:<B0..B7>, "
            "campaign:<campaign> or fairshare:<group>")
    d = _view_dir(view)
    kind = entity.split(":", 1)[0]
    long_kinds = ("pool", "site", "schedd", "priority", "campaign")
    if step and step not in _TREND_STEPS:
        raise ToolError("step takes hour, day or week (long history), or "
                        "nothing for about 96 points")
    if (hours > MAX_HOURS or step or kind == "campaign") and \
            d == "prodview" and kind in long_kinds:
        out = trend(files, base, entity, hours=hours,
                    step=step or ("hour" if hours <= 72 else "day"))
        out["view"] = view
        out["source"] = "long history (on disk, since 2026-12-05)"
        return out
    if hours > MAX_HOURS:
        raise ToolError(f"{entity} keeps {MAX_HOURS} hours in the {view} "
                        "view")
    name = "_summary" if entity == "pool" else entity
    series = (files.series(name) if d == "prodview"
              else _view_series(files, view, name))
    if not series:
        raise ToolError(f"gwmsmon has no series {entity} in the {view} "
                        "view")
    keys = sorted(series)[:16]
    now = max((pts["t"][-1] for pts in series.values() if pts.get("t")),
              default=0)
    step_s, grid, vals = _resample(_samples(series, keys), now, hours)
    notes = []
    out = _freshness(now, notes)
    if step:
        notes.append("step= applies to the long history (pool, site, "
                     "schedd, priority and campaign in the production "
                     "view); this series is resampled to about 96 points "
                     "instead.")
    out.update(entity=entity, view=view, step_seconds=step_s,
               source="the collector's series (5 minutes for 3.5 days, "
                      "hourly for 30)",
               t=[_iso(g) for g in grid])
    for k in keys:
        out[k] = [v.get(k) if v else None for v in vals]
    notes.append("Each point is the value at its time. Running and "
                 "MatchingIdle are jobs, CpusInUse and CpusPending cores "
                 "(idle cores count each idle job once); Special* are "
                 "special jobs (Merge, Cleanup, LogCollect) of a request. "
                 "Beyond 30 days, or per hour/day/week, production's pool, "
                 "sites, schedds, priority blocks and campaigns have a "
                 "longer history (step=).")
    out["notes"] = notes
    return out


GUIDE = (
    "gwmsmon monitors CMS's HTCondor global pool (cms-gwmsmon.cern.ch). Its "
    "views: production (WMAgent requests), analysis (CRAB tasks by user), "
    "global (every job by user and accounting group), pool (the schedds) "
    "and factory (the pilots). Tools: overview(view) a view as a whole; "
    "request(name) a production request or analysis task, with "
    "include=why_idle,health,configurations,sites,failures,history; "
    "site(name, view) a site, include=requests,failures,pilots,free_cores,"
    "history; schedd(name); user(name, view); list(what, view, ...) to "
    "find and rank requests (state='waiting' or 'left'), sites, schedds, "
    "users, campaigns, releases, exit codes, failed jobs, groups and "
    "tiers; "
    "history(entity, view, hours, step) any series; gwmsmon() this. Every "
    "answer carries data_as_of.")


def gwmsmon_tool(files, base):
    """The service itself: how fresh its data is, what it costs the pool,
    and how to ask it."""
    notes = []
    status = files.load("service_status.json", required=False,
                        cache=True) or {}
    out = _freshness(status.get("updated", 0), notes)
    out["guide"] = GUIDE
    fresh = {}
    for view, d in VIEW_DIRS.items():
        f = "totals.json" if d == "factoryview" else "summary.json"
        data = _vload(files, view, f) or {}
        fresh[view] = _iso(data["updated"]) if data.get("updated") else None
    for f in ("why_idle.json", "health.json", "free_cores.json",
              "drops.json", "pilots.json"):
        data = files.load(f, required=False, cache=True) or {}
        fresh[f[:-5]] = _iso(data["updated"]) if data.get("updated") else None
    out["data_as_of_by_part"] = fresh
    out["collector"] = {k: status.get(k) for k in (
        "cycle", "cycle_time", "rss_mb", "ts_entities",
        "exit_code_workflows", "failed_job_records")}
    try:
        out["load_on_the_pool"] = gwmsmon_load(files, base)
        out["load_on_the_pool"].pop("notes", None)
        out["load_on_the_pool"].pop("data_as_of", None)
        out["load_on_the_pool"].pop("data_age_seconds", None)
    except ToolError as e:
        out["load_on_the_pool"] = str(e)
    out["kept"] = {
        "series": "5-minute points for 3.5 days, hourly for 30 days",
        "long_history": "production pool, sites, schedds, priority blocks "
                        "and campaigns: 5-minute rows for 30 days, hourly "
                        "for 5 years (since 2026-12-05)",
        "finished_jobs": "7 days of exit codes and efficiency; production "
                         "requests' completions and efficiency by hour for "
                         "30 days",
        "why_idle": "every 30 minutes, requests at or above 85000",
        "finished_requests": "since 2026-12-05"}
    notes.append(
        "load_on_the_pool: each query of gwmsmon's last cycle and of the "
        "why-idle run (time, ads, bytes estimated), totals over the last "
        "day, the collectors' busy signals and the schedds at a high duty "
        "cycle. gwmsmon backs off: a busy schedd's history is not read (at "
        "most 6 cycles in a row), a collector that drops queries is not "
        "asked for its unclaimed slots, and the why-idle run is skipped.")
    out["notes"] = notes
    return out


_HOURS = {"type": "integer", "minimum": 1, "maximum": MAX_HOURS,
          "default": 24,
          "description": "History over this many hours, as about 96 "
                         "points, each the value at its time (the series "
                         "behind has points every 5 minutes for 3.5 days, "
                         "hourly up to 30 days)."}
_READ_ONLY = {"readOnlyHint": True, "destructiveHint": False,
              "idempotentHint": True, "openWorldHint": False}

_MAX_CHARS = {"type": "integer", "minimum": 0, "maximum": 1000000,
              "default": 0,
              "description": "Answer at most this many characters (0: no "
                             "limit): the end of the answer goes first, "
                             "and left_out says what went."}
_VIEW = {"type": "string", "enum": list(VIEW_DIRS), "default": "production",
         "description": "gwmsmon's view: production (WMAgent requests), "
                        "analysis (CRAB tasks), global (every job by user), "
                        "pool (schedds), factory (pilots)."}

TOOLS = [
    {
        "name": "overview",
        "title": "A view as a whole",
        "description": (
            "One of gwmsmon's views as a whole, like its front page: jobs "
            "and cores running and idle now and on average over 3 hours, 24 "
            "hours and 7 days, how jobs finished (failure rate, top failure "
            "codes), the largest requests or users, the sites running most. "
            "Production adds main and special jobs, cores by request "
            "priority, the high-priority requests waiting and why, free "
            "cores, week-by-week pressure, and what needs attention (drops, "
            "requests that left the pool, stuck work, held jobs). Pool: the "
            "schedds; factory: the pilots. Start here."),
        "inputSchema": {"type": "object",
                        "properties": {"view": _VIEW,
                                       "max_chars": _MAX_CHARS},
                        "additionalProperties": False},
        "handler": overview,
    },
    {
        "name": "request",
        "title": "A request or task",
        "description": (
            "One production request (workflow, by its full name as in "
            "WMStats) or analysis task (user/task): its jobs and cores "
            "running and idle by subtask and site, its job configurations, "
            "how its jobs finished (failure rate and codes, efficiency), "
            "and for production its priority, since when it is idle, "
            "gwmsmon's reason for idle jobs and when its jobs would finish. "
            "include= adds sections: why_idle (the slots and pilots that "
            "fit each configuration, what rules them out, what runs there, "
            "history, what-ifs), health (held jobs, restarts, memory used "
            "against asked), configurations, sites (all, with how jobs "
            "finished at each), failures (failed jobs with log links), "
            "history; or all."),
        "inputSchema": {
            "type": "object",
            "properties": {
                "name": {"type": "string",
                         "description": "Full request name, or user/task "
                                        "for analysis."},
                "view": dict(_VIEW, enum=["production", "analysis"]),
                "include": {"type": "string", "default": "",
                            "description": "Comma-separated: why_idle, "
                                           "health, configurations, sites, "
                                           "failures, history, or all."},
                "max_chars": _MAX_CHARS,
            },
            "required": ["name"], "additionalProperties": False},
        "handler": request_tool,
    },
    {
        "name": "site",
        "title": "A site",
        "description": (
            "One CMS site in a view: jobs and cores running there (production "
            "by request priority, all jobs by category), jobs idle that may "
            "run there or only there, the requests that run or wait there "
            "most, how jobs finished there (failure rate, codes, "
            "efficiency); production adds its free cores and why they stay "
            "free, the FNAL and CERN factories' pilots, a drop below "
            "normal, and stuck "
            "work. include= adds: requests (all of those in the pool here, "
            "then those with only finished jobs here up to 100 rows, with "
            "how their jobs finished here), failures (failed jobs with log links), pilots "
            "(the factory entries), free_cores (by reason), history; or "
            "all. view='factory' gives the site's factory entries."),
        "inputSchema": {
            "type": "object",
            "properties": {
                "name": {"type": "string",
                         "description": "CMS site, e.g. T1_US_FNAL"},
                "view": _VIEW,
                "include": {"type": "string", "default": "",
                            "description": "Comma-separated: requests, "
                                           "failures, pilots, free_cores, "
                                           "history, or all."},
                "max_chars": _MAX_CHARS,
            },
            "required": ["name"], "additionalProperties": False},
        "handler": site_tool,
    },
    {
        "name": "schedd",
        "title": "A schedd",
        "description": (
            "One schedd (access point, e.g. vocms0255.cern.ch): jobs "
            "running, idle and held by universe, its limit "
            "(MaxJobsRunning) and how close it is, its duty cycle and "
            "file-transfer queues, held jobs by hold code, service jobs "
            "(DAGMan and others), the tasks with most jobs, and what "
            "gwmsmon asked of it; include='queue' its idle production "
            "jobs in HTCondor's queue order."),
        "inputSchema": {
            "type": "object",
            "properties": {
                "name": {"type": "string",
                         "description": "The schedd's name."},
                "include": {"type": "string", "default": "",
                            "description": "queue: its idle production "
                                           "jobs by request in HTCondor's "
                                           "queue order (JobPrio, "
                                           "PostJobPrio1, PostJobPrio2), "
                                           "with the idle jobs ranked ahead "
                                           "of each."}},
            "required": ["name"], "additionalProperties": False},
        "handler": schedd,
    },
    {
        "name": "user",
        "title": "A user",
        "description": (
            "One user: in the analysis view their CRAB tasks (jobs, cores, "
            "how they finished, CPU efficiency); in the global view all "
            "their jobs in the pool by task and accounting group; in the "
            "pool view their jobs over all schedds."),
        "inputSchema": {
            "type": "object",
            "properties": {
                "name": {"type": "string", "description": "User name."},
                "view": dict(_VIEW, enum=["analysis", "global", "pool"],
                             default="analysis"),
            },
            "required": ["name"], "additionalProperties": False},
        "handler": user,
    },
    {
        "name": "list",
        "title": "Find and rank",
        "description": (
            "Find and rank gwmsmon's entities. what=requests (production "
            "requests or analysis tasks in the pool; state='waiting': "
            "high-priority requests waiting, with gwmsmon's reason; "
            "state='left': requests that left the pool, with how long they "
            "took), sites, schedds, users, campaigns and releases (with "
            "their main jobs' memory used against asked), exit_codes (code= "
            "for one code's requests and sites), failed_jobs (at a site), "
            "groups and tiers (accounting). Filters: min_priority, "
            "campaign, site, code, hours; sort by running, idle, priority, "
            "failures, free, duty..."),
        "inputSchema": {
            "type": "object",
            "properties": {
                "what": {"type": "string", "enum": list(LIST_WHAT),
                         "description": "What to list."},
                "view": _VIEW,
                "state": {"type": "string", "enum": ["", "waiting", "left"],
                          "default": "",
                          "description": "Requests: in the pool now (''), "
                                         "high-priority waiting, or left "
                                         "the pool."},
                "sort": {"type": "string", "default": "",
                         "description": "running, idle, priority, failures, "
                                        "completed, held, restarted "
                                        "(requests); running, idle, "
                                        "free, efficiency, only_here, "
                                        "failures, pilot_cores (sites); "
                                        "running, idle, held, duty, "
                                        "limit, uploads (schedds); "
                                        "running, idle, held (users); "
                                        "running, idle, requests "
                                        "(campaigns); requests, running, "
                                        "finished, over_asked "
                                        "(releases)."},
                "min_priority": {"type": "integer", "minimum": 0,
                                 "default": 0,
                                 "description": "Requests at or above this "
                                                "priority (waiting: 110000 "
                                                "if 0)."},
                "campaign": {"type": "string", "default": "",
                             "description": "Requests of this campaign."},
                "site": {"type": "string", "default": "",
                         "description": "Requests that run or may run at "
                                        "this site; failed_jobs at it."},
                "code": {"type": "string", "default": "",
                         "description": "One exit code."},
                "hours": {"type": "integer", "minimum": 1, "maximum": 168,
                          "default": 168,
                          "description": "Exit codes and failed jobs over "
                                         "3, 24 or 168 hours."},
                "days": {"type": "integer", "minimum": 1, "maximum": 1830,
                         "default": 30,
                         "description": "Requests that left the pool, and "
                                        "campaigns' finished requests, over "
                                        "this many days."},
                "limit": {"type": "integer", "minimum": 1, "maximum": 500,
                          "default": LISTED,
                          "description": "List at most this many."},
                "min_hours": {"type": "number", "minimum": 0,
                              "maximum": MAX_HOURS, "default": 0,
                              "description": "Waiting requests: waiting at "
                                             "least this many hours."},
                "max_running_share": {
                    "type": "number", "minimum": 0, "maximum": 1,
                    "default": 0.05,
                    "description": "Waiting requests: running cores at "
                                   "most this share of running and idle."},
                "max_chars": _MAX_CHARS,
            },
            "required": ["what"], "additionalProperties": False},
        "handler": list_tool,
    },
    {
        "name": "history",
        "title": "Over time",
        "description": (
            "Any series gwmsmon keeps, as values over time: the pool, a "
            "request or task, a site, a schedd, a priority block, a "
            "campaign or an accounting group, in a view. The last 30 days "
            "at up to 5-minute resolution (about 96 points); beyond, or "
            "with step=hour/day/week, production's pool, sites, schedds, "
            "priority blocks and campaigns over years."),
        "inputSchema": {
            "type": "object",
            "properties": {
                "entity": {"type": "string",
                           "description": "pool, request:<name>, "
                                          "site:<site>, schedd:<schedd>, "
                                          "priority:<B0..B7>, "
                                          "campaign:<name> or "
                                          "fairshare:<group>"},
                "view": _VIEW,
                "hours": {"type": "integer", "minimum": 1,
                          "maximum": 5 * 365 * 24, "default": 24,
                          "description": "Over this many hours."},
                "step": {"type": "string", "default": "",
                         "enum": ["", "hour", "day", "week"],
                         "description": "Averages per hour, day or week "
                                        "(long history)."},
            },
            "required": ["entity"], "additionalProperties": False},
        "handler": history,
    },
    {
        "name": "gwmsmon",
        "title": "gwmsmon itself",
        "description": (
            "gwmsmon itself: what it has and how to ask for it, how fresh "
            "each part of its data is, the collector's state, how long it "
            "keeps what, and what it costs the pool's collectors and "
            "schedds (each query of its last cycle, totals over a day, the "
            "daemons' busy signals, what it skipped to spare them)."),
        "inputSchema": {"type": "object", "properties": {},
                        "additionalProperties": False},
        "handler": gwmsmon_tool,
    },
]
for _t in TOOLS:
    _t["annotations"] = dict(_READ_ONLY, title=_t["title"])
_TOOLS_BY_NAME = {t["name"]: t for t in TOOLS}
_TOOL_SPECS = [{k: v for k, v in t.items() if k != "handler"} for t in TOOLS]


def _arguments(tool, args):
    """Arguments checked against the tool's input schema, with defaults."""
    if not isinstance(args, dict):
        raise ToolError("arguments must be an object")
    schema = tool["inputSchema"]
    props = schema["properties"]
    unknown = sorted(set(args) - set(props))
    if unknown:
        raise ToolError(f"unknown argument(s) {', '.join(unknown)}; "
                        f"{tool['name']} takes {', '.join(props) or 'none'}")
    out = {}
    for name, p in props.items():
        if name not in args:
            if name in schema.get("required", ()):
                raise ToolError(f"{name} is required")
            if "default" in p:
                out[name] = p["default"]
            continue
        v = args[name]
        if p["type"] == "string":
            if not isinstance(v, str) or (not v and p.get("default") != ""):
                raise ToolError(f"{name} must be a non-empty string")
            if "enum" in p and v not in p["enum"]:
                raise ToolError(f"{name} must be one of "
                                f"{', '.join(repr(x) for x in p['enum'])}")
        else:
            if isinstance(v, bool) or not isinstance(v, (int, float)) \
                    or not math.isfinite(v):
                raise ToolError(f"{name} must be a finite number")
            if p["type"] == "integer":
                if v != int(v):
                    raise ToolError(f"{name} must be an integer")
                v = int(v)
            if v < p.get("minimum", v) or v > p.get("maximum", v):
                raise ToolError(f"{name} must be between {p.get('minimum')} "
                                f"and {p.get('maximum')}")
        out[name] = v
    return out


_CALLS = threading.BoundedSemaphore(CONCURRENT_CALLS)


def _call_tool(tool, args, files, base):
    # A few calls at a time: one costs up to a second of CPU and a few
    # MB; unbounded, a burst would exhaust the service's memory
    if not _CALLS.acquire(timeout=BUSY_WAIT):
        return {"content": [{"type": "text",
                             "text": "gwmsmon-mcp is busy; retry shortly"}],
                "isError": True}
    try:
        return _run_tool(tool, args, files, base)
    finally:
        _CALLS.release()


def _run_tool(tool, args, files, base):
    t0 = time.monotonic()
    try:
        result = tool["handler"](files, base, **_arguments(tool, args))
    except ToolError as e:
        log.info("%s(%s): %s", tool["name"], args, e)
        return {"content": [{"type": "text", "text": str(e)}],
                "isError": True}
    except Exception:
        log.exception("%s(%s) failed", tool["name"], args)
        return {"content": [{"type": "text",
                             "text": "gwmsmon-mcp failed on this call; "
                                     "its log has the error"}],
                "isError": True}
    log.info("%s(%s) %.2fs", tool["name"], args, time.monotonic() - t0)
    return {"content": [{"type": "text", "text": json.dumps(result)}],
            "structuredContent": result, "isError": False}


def _error(mid, code, message):
    return {"jsonrpc": "2.0", "id": mid,
            "error": {"code": code, "message": message}}


def handle(msg, files, base):
    """Answer one JSON-RPC message; None for notifications and responses."""
    if not isinstance(msg, dict) or msg.get("jsonrpc") != "2.0":
        return _error(None, -32600, "not a JSON-RPC 2.0 message")
    if "method" not in msg:
        if "id" in msg and ("result" in msg or "error" in msg):
            return None   # a response; this server sends no requests
        return _error(msg.get("id"), -32600, "no method")
    if "id" not in msg:
        return None  # notifications (initialized, cancelled)
    mid, method = msg["id"], msg["method"]
    params = msg.get("params") or {}
    if not isinstance(params, dict):
        return _error(mid, -32602, "params must be an object")
    if method == "initialize":
        asked = params.get("protocolVersion")
        result = {
            "protocolVersion": (asked if asked in PROTOCOL_VERSIONS
                                else PROTOCOL_VERSIONS[0]),
            "capabilities": {"tools": {"listChanged": False}},
            "serverInfo": {"name": "gwmsmon-mcp", "title": "gwmsmon",
                           "version": SERVER_VERSION},
            "instructions": INSTRUCTIONS,
        }
    elif method == "ping":
        result = {}
    elif method == "tools/list":
        result = {"tools": _TOOL_SPECS}
    elif method == "tools/call":
        name = params.get("name")
        tool = _TOOLS_BY_NAME.get(name) if isinstance(name, str) else None
        if tool is None:
            return _error(mid, -32602,
                          f"unknown tool {params.get('name')!r}; tools: "
                          + ", ".join(_TOOLS_BY_NAME))
        result = _call_tool(tool, params.get("arguments") or {}, files, base)
    else:
        return _error(mid, -32601, f"method {method!r} not supported")
    return {"jsonrpc": "2.0", "id": mid, "result": result}


def _json(body, status=200):
    return Response(json.dumps(body), status=status,
                    mimetype="application/json")


def create_app(config_path="/etc/gwmsmon.conf"):
    cfg = config.load(config_path)
    files = Files(cfg.get("prodview", "basedir"),
                  {v: cfg.get(v, "basedir") for v in VIEW_DIRS.values()
                   if v != "prodview"})
    base = cfg.get("mcp", "base_url", fallback=BASE_URL).rstrip("/")
    app = Flask(__name__)
    app.config["MAX_CONTENT_LENGTH"] = 64 * 1024

    def reject_constant(name):
        raise ValueError(f"{name} is not JSON")

    # The MCP spec asks servers to check Origin: a page a CERN user opens
    # elsewhere must not drive the server through their browser. Clients
    # like the gateway send no Origin. And JSON only: a browser's simple
    # (text/plain) POST needs no CORS preflight.
    @app.route("/mcp", methods=["POST"])
    def mcp_post():
        origin = request.headers.get("Origin")
        if origin and (urlsplit(origin).hostname or "") not in \
                ALLOWED_ORIGIN_HOSTS:
            return _json(_error(None, -32600, f"origin {origin} not allowed"),
                         403)
        if request.mimetype != "application/json":
            return _json(_error(None, -32600,
                                "Content-Type must be application/json"), 415)
        version = request.headers.get("MCP-Protocol-Version")
        if version and version not in PROTOCOL_VERSIONS:
            return _json(_error(None, -32600,
                                f"unsupported MCP-Protocol-Version {version}; "
                                "supported: " + ", ".join(PROTOCOL_VERSIONS)),
                         400)
        try:
            msg = json.loads(request.get_data(),
                             parse_constant=reject_constant)
        except (ValueError, RecursionError):
            return _json(_error(None, -32700, "body is not JSON"), 400)
        if isinstance(msg, list):
            # JSON-RPC batches, sent by 2025-03-26 clients; a few only
            if not msg or len(msg) > MAX_BATCH:
                return _json(_error(None, -32600,
                                    f"a batch has 1 to {MAX_BATCH} messages"),
                             400)
            replies = [r for r in (handle(m, files, base) for m in msg)
                       if r is not None]
        else:
            replies = handle(msg, files, base)
        if not replies:
            return Response(status=202)
        return _json(replies)

    @app.route("/mcp", methods=["GET", "DELETE"])
    def mcp_other():
        # No server-sent event stream and no sessions to end
        return Response(status=405, headers={"Allow": "POST"})

    return app


def main():
    parser = argparse.ArgumentParser(description="gwmsmon MCP server")
    parser.add_argument("--config", default="/etc/gwmsmon.conf")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=5001)
    args = parser.parse_args()

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(name)s %(levelname)s %(message)s",
    )

    app = create_app(args.config)
    app.run(host=args.host, port=args.port)


if __name__ == "__main__":
    main()
