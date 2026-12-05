"""MCP server over gwmsmon's production view.

Read-only tools for the CMS Ops Console and for people in P&R and
Computing Operations: high-priority work held back, one workflow, one
site, the pool (spec-gwmsmon-mcp.md). It reads the files the collector
writes under prodview's basedir, the same the web application serves,
and keeps nothing of its own.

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
import threading
import time
from datetime import datetime, timezone
from urllib.parse import quote, urlsplit

from flask import Flask, Response, request

from gwmsmon import config
from gwmsmon.state import SPECIAL_JOB_PRIO, _prio_block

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
# Free fitting slots that could take this share of its idle jobs, and at
# least so many: they should have started. Fewer is churn: slots free at
# the snapshot, taken at the next match, by any of the requests that fit.
FREE_SHARE, FREE_MIN = 0.1, 20
RESTRICTED_SHARE = 0.5       # fewer pilots at its sites could take it: restricted
SCHEDD_LIMIT_SHARE = 0.95    # of MaxJobsRunning: at its limit
SCHEDD_BUSY = 0.95           # RecentDaemonCoreDutyCycle: busy
SCHEDD_TRANSFER = 100        # jobs waiting to send input: transfers hold starts
PILOTS_QUEUED_SHARE, PILOTS_QUEUED_MIN = 0.2, 100  # queued of running pilots
HOLDERS = (("this_request_production", "this request"),
           ("same_priority_others_production", "same priority"),
           ("higher_priority_production", "higher priority"),
           ("lower_priority_production", "lower priority"),
           ("special_jobs_production", "special jobs"),
           ("analysis", "analysis"), ("tier0", "Tier-0"))
REASON_RULES = (
    "reason is gwmsmon's reading of the facts beside it, by fixed rules, "
    "the first that applies, for the largest configuration of the idle "
    "main jobs: just_submitted (idle under 1 hour); no_slots_at_sites (no "
    "slots gwmsmon can see at any of its sites); no_pilot_fits (no pilot "
    "there could ever take it); free_slots_schedd (free slots fit, for 10% "
    "of its idle jobs and 20, and one of its schedds is at 95% of its running-"
    "job limit, busy at a 95% duty cycle, or has 100 jobs waiting to send "
    "input); free_slots_not_matched (free slots fit, no schedd at a limit: "
    "not matched yet); refused_by_matching (no slot fits now, and some that "
    "pass the attribute checks are refused by the pilot's START or the "
    "job's Requirements); no_slot_fits_now (pilots could take it once "
    "free, no slot fits now); fitting_slots_full (otherwise). details add: "
    "what runs at the sites with fitting slots (all of each site, not only "
    "the fitting slots); restricted (under half the "
    "pilots at its sites could take it); pilots queued at its sites "
    "(factories' idle pilots at 20% of running and 100); sites not "
    "visible. not_analysed when why_idle does not cover it. A reason is "
    "given only for requests with idle main jobs.")
SPECIAL_KINDS = {1: "Cleanup", 2: "LogCollect", 4: "Merge"}
_NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*$")

INSTRUCTIONS = (
    "gwmsmon's view of CMS production (WMAgent) jobs in the HTCondor "
    "global pool, refreshed every 5 minutes. Read-only, no verdicts. A "
    "request's priority is its main (processing) jobs' JobPrio; special "
    "jobs (Merge, Cleanup, LogCollect) go ahead of every main job by "
    "design and are kept apart. Cores are CPU cores. Every answer "
    "carries data_as_of: data more than an hour old means gwmsmon "
    "stopped collecting; treat it as unknown, not as all-clear. A reason "
    "for idle jobs is gwmsmon's reading by fixed rules, given with the "
    "rule that decided it and every fact it read: judge from the facts, "
    "not from the label alone. Work "
    "the agents have not injected into the pool yet is not here "
    "(WMStats has it).")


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

    def view(self, view, *parts):
        """Another view's file, or None."""
        if view not in self.views:
            return None
        return self._read(os.path.join(self.views[view], *parts), parts,
                          False, True)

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
    return since, since == samples[0][0]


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


def _pilots(files, sites):
    """The factories' pilots at the sites (factoryview): queued is idle."""
    fsites = (files.view("factoryview", "totals.json") or {}).get("sites", {})
    if not fsites:
        return None
    out = {"running": 0, "queued": 0, "held": 0}
    for s in sites:
        f = fsites.get(s, {})
        out["running"] += f.get("Running") or 0
        out["queued"] += f.get("Idle") or 0
        out["held"] += f.get("Held") or 0
    return out


REASON_TITLES = {
    "just_submitted": "Just submitted",
    "no_slots_at_sites": "No slots at its sites",
    "no_pilot_fits": "No pilot fits",
    "free_slots_schedd": "Free slots fit, schedd holds jobs back",
    "free_slots_not_matched": "Free slots fit, not matched yet",
    "refused_by_matching": "Refused by HTCondor's matching",
    "no_slot_fits_now": "No slot fits now",
    "fitting_slots_full": "Fitting slots full",
    "not_analysed": "Not analysed",
}


def _done(code, summary, rule, details=()):
    """A reason: its title, a summary that does not repeat it, the rule
    that decided it with the numbers, and one point per detail."""
    return {"code": code, "title": REASON_TITLES[code], "summary": summary,
            "rule": rule, "details": list(details)}


def _reason(c, idle_hours):
    """gwmsmon's reading of one configuration's facts (REASON_RULES)."""
    if idle_hours is not None and idle_hours < JUST_SUBMITTED_HOURS:
        return _done("just_submitted",
                     f"Idle for {idle_hours * 60:.0f} minutes",
                     f"idle for {idle_hours:.2f} h < {JUST_SUBMITTED_HOURS} h")
    nv = c.get("sites_not_visible") or []
    not_visible = ([f"Slots not visible to gwmsmon: {', '.join(nv)} "
                    "(production runs there, in a pool gwmsmon cannot read)"]
                   if nv else [])
    if not c.get("pilots_at_sites"):
        return _done("no_slots_at_sites",
                     "None of its sites has slots gwmsmon can see",
                     "pilots_at_sites == 0", not_visible)
    most = c.get("rules_out_most")
    if not c.get("pilots_could_fit"):
        return _done("no_pilot_fits",
                     "No pilot at its sites could take it"
                     + (f": {most['requirement']} rules out "
                        f"{most['pilots']:,} of {c['pilots_at_sites']:,}"
                        if most else ""),
                     f"pilots_could_fit == 0 of pilots_at_sites "
                     f"{c['pilots_at_sites']}", not_visible)
    q = []
    share = c["pilots_could_fit"] / c["pilots_at_sites"]
    if share < RESTRICTED_SHARE and most:
        q.append(f"Restricted: {share:.0%} of the pilots at its sites could "
                 f"take it ({most['requirement']} rules out "
                 f"{most['pilots']:,})")
    p = c.get("pilots_at_its_sites")
    if p and p["queued"] >= max(PILOTS_QUEUED_MIN,
                                PILOTS_QUEUED_SHARE * p["running"]):
        q.append(f"Pilots queued at its sites: {p['queued']:,} waiting, "
                 f"{p['running']:,} running")
    q += not_visible
    free, fit = c.get("slots_fit_free") or 0, c.get("slots_fit") or 0
    idle = c.get("idle_jobs") or 0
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
    need = max(FREE_MIN, FREE_SHARE * idle)
    cmp_ = (f"slots_fit_free {free} {'>=' if free >= need else '<'} "
            f"max({FREE_MIN}, {FREE_SHARE:.0%} of idle_jobs {idle})")
    if free >= need:
        problems = []
        for name, st in (c.get("schedds_state") or {}).items():
            if st["max_jobs_running"] and st["running_jobs"] >= \
                    SCHEDD_LIMIT_SHARE * st["max_jobs_running"]:
                problems.append(f"{name} at its running-job limit "
                                f"({st['running_jobs']:,} of "
                                f"{st['max_jobs_running']:,})")
            if st["duty_cycle"] >= SCHEDD_BUSY:
                problems.append(f"{name} busy (duty cycle "
                                f"{st['duty_cycle']:.0%})")
            if st["waiting_to_send_input"] >= SCHEDD_TRANSFER:
                problems.append(f"{name}: {st['waiting_to_send_input']:,} "
                                "jobs waiting to send input")
        limits = (f"schedd: running >= {SCHEDD_LIMIT_SHARE:.0%} of "
                  f"max_jobs_running, duty_cycle >= {SCHEDD_BUSY:.0%}, or "
                  f"waiting_to_send_input >= {SCHEDD_TRANSFER}")
        if problems:
            return _done("free_slots_schedd",
                         f"{free:,} free slots fit, but its schedds hold "
                         "jobs back", f"{cmp_}; {limits}: met", problems + q)
        unknown = [n for n in (c.get("schedds") or [])
                   if n not in (c.get("schedds_state") or {})]
        if unknown:
            q.insert(0, f"State unknown for schedds {', '.join(unknown)}")
        return _done("free_slots_not_matched",
                     f"{free:,} free slots fit, and no schedd with a known "
                     "state is at its limits" if unknown else
                     f"{free:,} free slots fit, and its schedds are not at "
                     "their limits",
                     f"{cmp_}; {limits}: none met"
                     + (f"; unknown: {', '.join(unknown)}" if unknown else ""),
                     q)
    run = c.get("cores_running_at_fitting_sites") or {}
    total = sum(run.get(k, 0) for k, _ in HOLDERS)
    held = sorted(((run[k], label) for k, label in HOLDERS if run.get(k)),
                  reverse=True)
    if total:   # what runs at those sites, not only on the fitting slots
        q.insert(0, "Running at the sites with fitting slots: "
                 + ", ".join(f"{label} {v / total:.0%}"
                             for v, label in held[:4]))
    return _done("fitting_slots_full",
                 f"{free:,} of {fit:,} fitting slots free", cmp_, q)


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
        why = ("its idle jobs could not be read in the last why_idle run, "
               "or had started")
    return _done("not_analysed", why[0].upper() + why[1:],
                 "no why_idle for the request")


def _check_name(value, what):
    if not _NAME_RE.match(value):
        raise ToolError(f"{value!r} is not a {what} name")


# --- Tools ---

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
        b = by_reason.setdefault(reason["code"], {"requests": 0,
                                                  "idle_cores": 0})
        b["requests"] += 1
        b["idle_cores"] += r["main"]["CpusPending"]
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
        item["reason"] = reason
        if why and why["configurations"]:
            c = max(why["configurations"], key=lambda c: c["idle_jobs"] or 0)
            # the facts the reason reads, for the largest configuration;
            # workflow(name) has every configuration
            item["why_idle"] = {k: c.get(k) for k in (
                "cores", "memory_mb", "disk_kb", "walltime_min", "idle_jobs",
                "slots_fit", "slots_fit_free", "pilots_could_fit",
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
    out["by_reason"] = dict(sorted(by_reason.items(),
                                   key=lambda kv: -kv[1]["idle_cores"]))
    out["requests"] = listed
    if len(found) > limit:
        out["truncated"] = (
            f"{len(found) - limit} more requests not listed (the totals "
            "above count them). Raise limit, min_priority or min_hours, "
            "or lower max_running_share, to see them.")
    if any("sites" not in i for i in listed):
        notes.append(f"Requests with more than {SITES_LISTED} sites list "
                     "only n_sites: workflow(name) gives them all.")
    notes.append("Why a request's idle jobs do not start: workflow(name), "
                 "its why_idle.")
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
    configs = []
    for c in r.get("configurations", []):
        # numbers 0, lists and maps empty when missing: one bad field
        # must not fail the call (and the overview with it)
        item = {k: c.get(k) for k in ("subtask", "job")}
        item.update({k: c.get(k) or 0 for k in (
            "cores", "memory_mb", "disk_kb", "walltime_min", "idle_jobs",
            "running_jobs", "slots_at_sites", "rejected_by_matching",
            "slots_fit", "slots_fit_free", "pilots_at_sites",
            "pilots_could_fit")})
        item.update({k: c.get(k) or [] for k in (
            "sites", "schedds", "sites_without_slots", "sites_not_visible")})
        item.update({k: c.get(k) or {} for k in (
            "ruled_out_at_sites", "pilots_ruled_out")})
        if c.get("unchecked"):
            item["unchecked"] = c["unchecked"]
        # what rules pilots out for good, not slots busy with other jobs
        ruled = c.get("pilots_ruled_out") or {}
        most = max(ruled, key=ruled.get) if ruled else None
        item["rules_out_most"] = ({"requirement": most, "pilots": ruled[most]}
                                  if most and ruled[most] else None)
        fit = list((c.get("fit_by_site") or {}).items())
        item["fit_by_site"] = {s: {"slots": f[0], "free": f[1]}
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
        item["reason"] = _reason(item, idle_hours)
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
        "slots_fit, the slots HTCondor would match now (the job's "
        "Requirements and the pilot's START), slots_fit_free the unclaimed "
        "ones; ruled_out_at_sites, among the slots at its sites as they are "
        "now, how many each requirement rules out (a slot can fail "
        "several; dynamic slots busy with jobs of another size fail cores); "
        "pilots_ruled_out, among the pilots at its sites, how many each "
        "requirement rules out whatever runs on them (total cores, memory "
        "and disk, wall time before the pilot ends), and rules_out_most the "
        "largest of these; pilots_could_fit, the pilots that could take it "
        "once free; rejected_by_matching, slots that pass the checks but "
        "that HTCondor's matching refuses (the pilot's START, for pilots "
        "reserved to a group, or the job's own Requirements); "
        "sites_not_visible, sites where production runs but whose slots "
        "gwmsmon cannot read (HEPCloud's); cores_running_at_fitting_sites, "
        "what runs at the sites with fitting slots (all of each site, not "
        "only the fitting slots), production by priority against this "
        "request's.")
    notes.append(REASON_RULES)
    largest = max(configs, key=lambda c: c["idle_jobs"] or 0) \
        if configs else None
    return {"as_of": _iso(asof), "age_seconds": age,
            "configurations": configs,
            "reason": largest["reason"] if largest else None}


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
    for site, s in sites.items():
        m, sp = s["main"], s["special"]
        item = {"site": site, "running_jobs": m["Running"],
                "running_cores": m["CpusInUse"],
                "idle_jobs_that_may_run_here": m["MatchingIdle"],
                "idle_cores_that_may_run_here": m["CpusPending"]}
        if s["only_here"]:
            item["idle_jobs_only_here"] = s["only_here"]
        if sp["CpusInUse"] or sp["CpusPending"]:
            item["special_running_cores"] = sp["CpusInUse"]
            item["special_idle_cores"] = sp["CpusPending"]
        site_list.append(item)
    site_list.sort(key=lambda i: (-i["running_cores"],
                                  -i["idle_cores_that_may_run_here"],
                                  i["site"]))
    out["subtasks"] = subtasks
    out["sites"] = site_list

    meta = tree.get("_metadata", {})
    if meta:
        out["request_info"] = {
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
    idle_since, _ = _waiting_since(
        _samples(files.series("request:" + name), _REQUEST_KEYS), 1.0, now)
    out["idle_since"] = _iso(idle_since) if idle_since else None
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
    out["job_configurations"] = configs[:CONFIGS_LISTED]
    out["why_idle"] = why
    out["site_lists"] = {name: [x for x in key.split(",") if x]
                         for key, name in site_lists.items()}
    if len(configs) > CONFIGS_LISTED:
        out["truncated"] = (
            f"{len(configs) - CONFIGS_LISTED} more job configurations not "
            "listed, the main jobs' and the most idle first. gwmsmon's "
            "request page has them all.")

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
    out["notes"] = notes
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
            f"it; the {TOP} largest of each are listed. workflow(name) "
            "gives any one request.")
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


_HOURS = {"type": "integer", "minimum": 1, "maximum": MAX_HOURS,
          "default": 24,
          "description": "History over this many hours, as about 96 "
                         "points, each the value at its time (the series "
                         "behind has points every 5 minutes for 3.5 days, "
                         "hourly up to 30 days)."}
_READ_ONLY = {"readOnlyHint": True, "destructiveHint": False,
              "idempotentHint": True, "openWorldHint": False}

TOOLS = [
    {
        "name": "waiting",
        "title": "High-priority work waiting",
        "description": (
            "High-priority production work waiting in the CMS global pool: "
            "requests at or above a priority with idle jobs and little or "
            "nothing running, their idle and running cores, since when, and "
            "the sites they may run at, gwmsmon's reason with the rule that "
            "decided it and the facts it read (slots that fit and free, what "
            "rules pilots out, who holds the fitting slots, the schedds' "
            "state, pilots queued at its sites), and idle cores by reason. "
            "Use for 'which high-priority workflows are waiting?', 'what is "
            "stuck idle, and why?', 'is there a bottleneck?'. Judge from the "
            "facts; workflow(name) has every configuration and site, site() "
            "what runs at a site. Main (processing) jobs only; special jobs "
            "(Merge, "
            "Cleanup, LogCollect) are kept apart. Largest idle first, with "
            "totals over all waiting requests."),
        "inputSchema": {
            "type": "object",
            "properties": {
                "min_priority": {
                    "type": "integer", "minimum": 0, "default": 110000,
                    "description": "Lowest request priority to include; "
                                   "110000 is P&R's high-priority line."},
                "max_running_share": {
                    "type": "number", "minimum": 0, "maximum": 1,
                    "default": 0.05,
                    "description": "Waiting: running cores at most this "
                                   "share of running plus idle cores."},
                "min_hours": {
                    "type": "number", "minimum": 0, "maximum": MAX_HOURS,
                    "default": 0,
                    "description": "Only requests waiting at least this "
                                   "many hours."},
                "limit": {
                    "type": "integer", "minimum": 1, "maximum": 1000,
                    "default": 30,
                    "description": "List at most this many requests."},
            },
            "additionalProperties": False,
        },
        "handler": waiting,
    },
    {
        "name": "workflow",
        "title": "One production workflow",
        "description": (
            "One production request (workflow) in the CMS global pool: its "
            "priority, running and idle jobs and cores by subtask and by "
            "site, its job requests (cores, memory, wall time, sites) by "
            "configuration, completions over 24 hours, running and idle "
            "cores over the last hours, and why_idle: for each "
            "configuration of its idle jobs, how many slots in the pool fit "
            "it and at which sites, how many are free, which requirement "
            "rules out the most slots, what runs at the sites that fit, by "
            "priority against the request's, its schedds' state and the "
            "pilots queued at its sites; and gwmsmon's reason, with the rule "
            "that decided it, to check against those facts. Configurations "
            "name their "
            "site list in site_lists. Use for 'why isn't this workflow "
            "running?', 'where could it run?', 'what does it ask for?', "
            "'since when is it idle?'. Takes the full request name, as in "
            "WMStats."),
        "inputSchema": {
            "type": "object",
            "properties": {
                "name": {"type": "string",
                         "description": "Full request name, e.g. "
                                        "cmsunified_task_X__v1_T_261130_"
                                        "203235_1720"},
                "hours": _HOURS,
            },
            "required": ["name"],
            "additionalProperties": False,
        },
        "handler": workflow,
    },
    {
        "name": "site",
        "title": "One site",
        "description": (
            "One CMS site: production cores running there by request "
            "priority (special jobs apart), all cores running there by "
            "category (production, analysis, Tier-0), production jobs idle "
            "that may run there or only there, and the requests that run "
            "or wait there most. Use for 'what runs at T2_CH_CERN?', 'who "
            "uses this site?', 'which workflows wait for this site?'."),
        "inputSchema": {
            "type": "object",
            "properties": {
                "site": {"type": "string",
                         "description": "CMS site name, e.g. T1_US_FNAL"},
            },
            "required": ["site"],
            "additionalProperties": False,
        },
        "handler": site,
    },
    {
        "name": "pool",
        "title": "Production in the pool",
        "description": (
            "Production in the CMS global pool as a whole: running and idle "
            "jobs and cores now, by request priority (special jobs apart) "
            "and by gwmsmon's priority block, averages over 3 hours, 24 "
            "hours and 7 days, and running and idle cores over the last "
            "hours. Use to judge scale: 'how big is production now?', 'how "
            "much high-priority work is idle compared to the pool?', 'has "
            "idle work grown today?'."),
        "inputSchema": {
            "type": "object",
            "properties": {"hours": _HOURS},
            "additionalProperties": False,
        },
        "handler": pool,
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
            if not isinstance(v, str) or not v:
                raise ToolError(f"{name} must be a non-empty string")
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
                  {v: cfg.get(v, "basedir") for v in ("poolview", "factoryview")})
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
