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
import os
import re
import threading
import time
from datetime import datetime, timezone
from urllib.parse import quote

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
SITES_LISTED = 20        # held_back lists a request's sites up to this many
TOP = 20                 # site: requests listed by running and by idle
CONFIGS_LISTED = 30      # workflow: job configurations listed
SPECIAL_KINDS = {1: "Cleanup", 2: "LogCollect", 4: "Merge"}
_NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*$")

INSTRUCTIONS = (
    "gwmsmon's view of CMS production (WMAgent) jobs in the HTCondor "
    "global pool, refreshed every 5 minutes. Read-only, no verdicts. A "
    "request's priority is its main (processing) jobs' JobPrio; special "
    "jobs (Merge, Cleanup, LogCollect) go ahead of every main job by "
    "design and are kept apart. Cores are CPU cores. Every answer "
    "carries data_as_of: data more than an hour old means gwmsmon "
    "stopped collecting; treat it as unknown, not as all-clear. Work "
    "the agents have not injected into the pool yet is not here "
    "(WMStats has it).")


class ToolError(Exception):
    """A call that cannot be answered; the message says why."""


class Files:
    """prodview's files. The shared ones are parsed once per change."""

    def __init__(self, basedir):
        self.basedir = basedir
        self._cache = {}
        self._index = None
        self._lock = threading.Lock()

    def load(self, *parts, required=True, cache=False):
        path = os.path.join(self.basedir, *parts)
        try:
            st = os.stat(path)
        except FileNotFoundError:
            if required:
                raise ToolError(
                    f"gwmsmon's data is not available ({'/'.join(parts)} "
                    "is missing): treat this as unknown") from None
            return None
        key = (st.st_mtime_ns, st.st_size)
        if cache:
            with self._lock:
                hit = self._cache.get(path)
            if hit and hit[0] == key:
                return hit[1]
        with open(path) as f:
            data = json.load(f)
        if cache:
            with self._lock:
                self._cache[path] = (key, data)
        return data

    def series(self, entity):
        safe = entity.replace("/", "_").replace(":", "_")
        data = self.load("timeseries", safe + ".json", required=False)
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


def _main_cores(v):
    """Main jobs' running and idle cores in a request series sample."""
    return (max(0, v.get("CpusInUse", 0) - v.get("SpecialCpusInUse", 0)),
            max(0, v.get("CpusPending", 0) - v.get("SpecialCpusPending", 0)))


_REQUEST_KEYS = ("CpusInUse", "CpusPending", "SpecialCpusInUse",
                 "SpecialCpusPending")


def _held_since(samples, share, now):
    """Start of the stretch up to now in which main jobs were held back
    (idle, with running cores at most share of running plus idle), and
    whether it reaches back to the series' first sample."""
    since = None
    for t, v in reversed(samples):
        if t > now:
            continue
        run, idle = _main_cores(v)
        if not (idle > 0 and run <= share * (run + idle)):
            break
        since = t
    if since is None:
        return now, False
    return since, since == samples[0][0]


def _site_main_prio(site_prios, site):
    return {int(p): c for p, c in site_prios.get(site, {}).get(
        "main", {}).items()}


def _lower_priority(site_prios, sites, priority):
    """Running cores of main jobs below priority at sites."""
    by_site, by_prio = {}, {}
    for s in sites:
        for p, cores in _site_main_prio(site_prios, s).items():
            if p < priority and cores:
                by_site[s] = by_site.get(s, 0) + cores
                by_prio[p] = by_prio.get(p, 0) + cores
    return by_site, by_prio


def _top(d, n=10):
    return dict(sorted(d.items(), key=lambda kv: -kv[1])[:n])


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
                     "at each site yet: lower-priority cores not given.")
        return None
    return data.get("sites", {})


def _check_name(value, what):
    if not _NAME_RE.match(value):
        raise ToolError(f"{value!r} is not a {what} name")


# --- Tools ---

def held_back(files, base, min_priority=110000, max_running_share=0.05,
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
        since, at_start = _held_since(samples, max_running_share, now)
        if (now - since) / 3600 < min_hours:
            continue
        found.append((name, r, since, at_start))
    found.sort(key=lambda f: -f[1]["main"]["CpusPending"])

    site_prios = _site_prios(files, notes) if found else None
    listed = []
    for name, r, since, at_start in found[:limit]:
        item = {"request": name, "priority": r["priority"]}
        item.update(_counts(r["main"]))
        item["held_back_since"] = _iso(since)
        item["held_back_hours"] = round((now - since) / 3600, 1)
        if at_start:
            item["held_back_since_series_start"] = True
        sites = sorted(_idle_sites(files.load(name, "detail.json",
                                              required=False)))
        item["n_sites"] = len(sites)
        if len(sites) <= SITES_LISTED:
            item["sites"] = sites
        if site_prios is not None:
            by_site, by_prio = _lower_priority(site_prios, sites,
                                               r["priority"])
            item["lower_priority_running_cores"] = sum(by_site.values())
            item["lower_priority_running_cores_by_site"] = _top(by_site)
            item["lower_priority_running_cores_by_priority"] = \
                _by_prio(by_prio)
        sp = r["special"]
        if sp["CpusInUse"] or sp["CpusPending"]:
            item["special_jobs"] = {"running_cores": sp["CpusInUse"],
                                    "idle_cores": sp["CpusPending"]}
        item["url"] = _url(base, "request", name)
        listed.append(item)

    out["criteria"] = {"min_priority": min_priority,
                       "max_running_share": max_running_share,
                       "min_hours": min_hours}
    out["held_back_requests"] = len(found)
    out["held_back_idle_cores"] = sum(f[1]["main"]["CpusPending"]
                                      for f in found)
    out["held_back_idle_jobs"] = sum(f[1]["main"]["MatchingIdle"]
                                     for f in found)
    out["production"] = _counts(totals.get("totals", {}))
    out["requests"] = listed
    if len(found) > limit:
        out["truncated"] = (
            f"{len(found) - limit} more requests not listed (the totals "
            "above count them). Raise limit, min_priority or min_hours, "
            "or lower max_running_share, to see them.")
    if any("sites" not in i for i in listed):
        notes.append(f"Requests with more than {SITES_LISTED} sites list "
                     "only n_sites: workflow(name) gives them all.")
    out["notes"] = notes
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
    site_prios = _site_prios(files, notes) if tree else None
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
        if site_prios is not None:
            item["lower_priority_running_cores"] = sum(
                c for p, c in _site_main_prio(site_prios, site).items()
                if p < prio)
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
    # Site lists are long and shared by many configurations: each is
    # given once, and configurations name it
    site_lists = {}
    for cfg in configs[:CONFIGS_LISTED]:
        key = ",".join(cfg["sites"])
        if key not in site_lists:
            site_lists[key] = f"S{len(site_lists) + 1}"
        cfg["sites"] = site_lists[key]
    out["job_configurations"] = configs[:CONFIGS_LISTED]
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
    reqs = (files.load("_sites", site + ".json", required=False)
            or {}).get("requests", {})
    if summary is None and not reqs and site not in (site_prios or {}):
        raise ToolError(
            f"no production jobs run at or wait for {site!r} now (site "
            "names look like T2_CH_CERN)")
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
    cats = {}
    for key, label in (("CpusProd", "production"), ("CpusAna", "analysis"),
                       ("CpusTier0", "tier0"), ("CpusOther", "other")):
        pts = series.get(key)
        cats[label] = pts["v"][-1] if pts and pts["v"] else 0
    out["all_running_cores_by_category"] = cats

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
          "description": "History over this many hours; points every 5 "
                         "minutes for 3.5 days, hourly up to 30 days."}
_READ_ONLY = {"readOnlyHint": True, "destructiveHint": False,
              "idempotentHint": True, "openWorldHint": False}

TOOLS = [
    {
        "name": "held_back",
        "title": "High-priority work held back",
        "description": (
            "High-priority production work held back in the CMS global pool "
            "(priority inversion): requests at or above a priority with "
            "idle jobs and little or nothing running, since when, the sites "
            "they may run at, and the cores of lower-priority production "
            "jobs running at those sites instead. Use for 'is high-priority "
            "work waiting while lower-priority work runs?', 'which urgent "
            "workflows are stuck idle?', 'what runs instead of them?'. "
            "Compares main (processing) jobs only; special jobs (Merge, "
            "Cleanup, LogCollect) are kept apart. Largest idle first, with "
            "totals over all held-back requests to judge the scale."),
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
                    "description": "Held back: running cores at most this "
                                   "share of running plus idle cores."},
                "min_hours": {
                    "type": "number", "minimum": 0, "maximum": MAX_HOURS,
                    "default": 0,
                    "description": "Only requests held back at least this "
                                   "many hours."},
                "limit": {
                    "type": "integer", "minimum": 1, "maximum": 1000,
                    "default": 30,
                    "description": "List at most this many requests."},
            },
            "additionalProperties": False,
        },
        "handler": held_back,
    },
    {
        "name": "workflow",
        "title": "One production workflow",
        "description": (
            "One production request (workflow) in the CMS global pool: its "
            "priority, running and idle jobs and cores by subtask and by "
            "site, the sites its idle jobs may run at and the lower-priority "
            "cores running there, its job requests (cores, memory, wall "
            "time, sites) by configuration, each configuration naming its "
            "site list in site_lists, completions over 24 hours, and "
            "running and idle cores over the last hours. Use for 'why isn't "
            "this workflow running?', 'where does it run?', 'what does it "
            "ask for?', 'since when is it idle?'. Takes the full request "
            "name, as in WMStats."),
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
            if isinstance(v, bool) or not isinstance(v, (int, float)):
                raise ToolError(f"{name} must be a number")
            if p["type"] == "integer":
                if v != int(v):
                    raise ToolError(f"{name} must be an integer")
                v = int(v)
            if v < p.get("minimum", v) or v > p.get("maximum", v):
                raise ToolError(f"{name} must be between {p.get('minimum')} "
                                f"and {p.get('maximum')}")
        out[name] = v
    return out


def _call_tool(tool, args, files, base):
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
    if "method" not in msg or "id" not in msg:
        return None  # notifications (initialized, cancelled), responses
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
        tool = _TOOLS_BY_NAME.get(params.get("name"))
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
    files = Files(cfg.get("prodview", "basedir"))
    base = cfg.get("mcp", "base_url", fallback=BASE_URL).rstrip("/")
    app = Flask(__name__)
    app.config["MAX_CONTENT_LENGTH"] = 64 * 1024

    # No Origin check: the server is reached only through Apache, its
    # data are public, and without CORS headers a browser page from
    # another origin cannot read its answers.
    @app.route("/mcp", methods=["POST"])
    def mcp_post():
        version = request.headers.get("MCP-Protocol-Version")
        if version and version not in PROTOCOL_VERSIONS:
            return _json(_error(None, -32600,
                                f"unsupported MCP-Protocol-Version {version}; "
                                "supported: " + ", ".join(PROTOCOL_VERSIONS)),
                         400)
        try:
            msg = json.loads(request.get_data())
        except ValueError:
            return _json(_error(None, -32700, "body is not JSON"), 400)
        if isinstance(msg, list):
            # JSON-RPC batches, sent by 2025-03-26 clients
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
