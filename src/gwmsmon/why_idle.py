"""Why a high-priority request's idle jobs do not start.

Run every 30 minutes by gwmsmon-why-idle.timer, apart from the
collector: nothing here needs to be live, and the collectors should
not be asked for every slot every cycle.

For each configuration of the idle main jobs of each request at or
above MIN_PRIORITY, one idle job's ad is read from its schedd and
matched against the slots of the pools gwmsmon can read (the
negotiator collectors in /etc/gwmsmon.conf: the global pool and the
CERN pool; HEPCloud's collector does not answer from here). First by
attributes: site, cores, memory, disk, wall time before the pilot
ends, retirement and draining, which also says what rules slots out;
and the same for the pilots (partitionable and static slots) by their
total resources, which says what rules them out whatever runs on them.
Then the slots that pass, by HTCondor's own matching (the job's
Requirements and the pilot's START), which makes the count exact: the
attributes alone overcounted by up to 8%, at pilots reserved to a
group (spec-gwmsmon-mcp.md, G4).

The pilots' START expressions are long and few: they are cached per
slot in CACHE_FILE and read only for pilots started since the last
run (all of them once a day). Each run reads the other attributes the
matching uses, of the slots at the sites the jobs ask for, and one job
per configuration.

Writes prodview/why_idle.json, which the MCP's workflow tool reads.
"""

import argparse
import json
import logging
import os
import re
import resource
import time

from gwmsmon import config
from gwmsmon.convert import classad_to_python
from gwmsmon.state import SPECIAL_JOB_PRIO, _atomic_json, _parse_desired_sites

log = logging.getLogger(__name__)

MIN_PRIORITY = 85000         # the overview's high-priority idle tab
MAX_CONFIGS = 100            # job ads read per run, the most idle first
# Under systemd, its state directory: the service may not write the
# account's home (gwmsmon-why-idle.service)
CACHE_FILE = os.path.join(os.environ.get("STATE_DIRECTORY", "/var/lib/gwmsmon"),
                          "why_idle_cache.json")
OUTPUT = "why_idle.json"
FULL_REFRESH = 86400         # re-read every pilot's START once a day
SINCE_MARGIN = 900
SITE_BATCH = 8               # sites per slot query: bounds memory
JOB_WORKERS = 4              # schedds asked at a time
JOBS_DEADLINE = 300          # for all job lookups: a schedd may hang
MAX_REF_LOOKUPS = 20         # full slot ads read per run, one per new START
REPAIR_MAX = 2000            # pilots missing from the START cache, per run
NAME_BATCH = 100
# Cached per slot, and given to its dynamic slots: long, and the same in
# every dynamic slot as in its partitionable slot. Requirements and
# WithinResourceLimits are not: a few dynamic slots differ.
EXPR_ATTRS = ("START", "CMS_MATCH_MICROARCH")
REF_ATTRS = EXPR_ATTRS + ("Requirements", "WithinResourceLimits")
BASE_ATTRS = ("Name", "MyType", "Requirements", "SlotType", "State",
              "Activity", "Cpus",
              "Memory", "Disk", "GLIDEIN_CMSSite", "GLIDEIN_ToRetire",
              "GLIDEIN_ToDie", "MyCurrentTime", "SiteWMS_WN_Draining",
              "TotalSlotCpus", "TotalSlotMemory", "TotalSlotDisk")
PILOT_TYPES = ("Partitionable", "Static")
CHECKS = ("cores", "memory", "disk", "walltime", "retiring", "draining")
_NAME_RE = re.compile(r"^[A-Za-z0-9._/-]+$")
_SLOT_NAME_RE = re.compile(r"^[A-Za-z0-9._@:-]+$")   # safe in a constraint
_DYNAMIC_RE = re.compile(r"^(slot\d+)_\d+@")


# --- What the jobs ask for ---

def idle_configs(basedir, min_priority=MIN_PRIORITY):
    """Configurations of idle main jobs of requests at or above
    min_priority, from the collector's files, the most idle first.

    A configuration is gwmsmon's grouping (cores, memory, wall time,
    sites) per subtask, over its schedds."""
    with open(os.path.join(basedir, "totals.json")) as f:
        totals = json.load(f)
    out = []
    for req, subtasks in totals.get("workflows", {}).items():
        main = [st for name, st in subtasks.items()
                if not name.startswith("_") and isinstance(st, dict)
                and st.get("_prio", 0) < SPECIAL_JOB_PRIO]
        prios = [st.get("_prio", 0) for st in main]
        if not prios or min(prios) < min_priority \
                or not sum(st.get("MatchingIdle", 0) for st in main):
            continue
        try:
            with open(os.path.join(basedir, req, "detail.json")) as f:
                detail = json.load(f)
        except (OSError, ValueError):
            continue
        groups = {}
        for st_name, st in detail.get("subtasks", {}).items():
            if st_name.startswith("_") or not isinstance(st, dict):
                continue
            if st.get("_priority", {}).get("_min", 0) >= SPECIAL_JOB_PRIO:
                continue
            for c in st.get("_debug", {}).values():
                if not c.get("MatchingIdle"):
                    continue
                sites = tuple(sorted(x for x in (c.get("DesiredSites") or "")
                                     .split(",") if x))
                key = (st_name, c.get("Cpus"), c.get("Memory"),
                       c.get("WallTime"), sites)
                g = groups.setdefault(key, {
                    "request": req, "priority": int(min(prios)),
                    "subtask": st_name, "cores": c.get("Cpus"),
                    "memory_mb": c.get("Memory"),
                    "walltime_min": c.get("WallTime"), "sites": list(sites),
                    "schedds": {}, "idle_jobs": 0, "running_jobs": 0})
                g["schedds"][c.get("Schedd")] = (
                    g["schedds"].get(c.get("Schedd"), 0) + c["MatchingIdle"])
                g["idle_jobs"] += c["MatchingIdle"]
                g["running_jobs"] += c.get("Running", 0)
        out.extend(groups.values())
    out.sort(key=lambda g: -g["idle_jobs"])
    return out


def job_params(job):
    """What a job ad asks for, as plain values."""
    def num(attr, default=0):
        v = classad_to_python(job.eval(attr)) if attr in job else None
        return int(v) if isinstance(v, (int, float)) and not isinstance(v, bool) \
            else default
    return {"cores": num("RequestCpus", 1), "memory_mb": num("RequestMemory"),
            "disk_kb": num("RequestDisk"), "walltime_min": num("MaxWallTimeMins"),
            "sites": job_sites(job.get("DESIRED_Sites"))}


def job_sites(value):
    """A job's site list as the collector groups configurations: its
    normalisation (state._parse_desired_sites), sorted."""
    return sorted(_parse_desired_sites(classad_to_python(value)))


# --- What the pool has ---

def slot_record(ad):
    """The plain values the attribute checks need, and the ad itself."""
    def v(attr):
        return classad_to_python(ad.get(attr))
    todie, mct = v("GLIDEIN_ToDie"), v("MyCurrentTime")
    return {"name": v("Name"), "site": v("GLIDEIN_CMSSite"),
            "type": v("SlotType"), "state": v("State"),
            "cpus": v("Cpus"), "memory": v("Memory"), "disk": v("Disk"),
            "todie_left": (todie - mct if _num(todie) and _num(mct)
                           else None),
            "retire": v("GLIDEIN_ToRetire"),
            "draining": v("SiteWMS_WN_Draining"),
            "total_cpus": v("TotalSlotCpus"),
            "total_memory": v("TotalSlotMemory"),
            "total_disk": v("TotalSlotDisk"), "ad": ad}


def _num(x):
    return isinstance(x, (int, float)) and not isinstance(x, bool)


def _pilot_checks(slot, p, now):
    """Checks that do not depend on what runs on the slot now."""
    failed = []
    left = slot["todie_left"]
    if left is None or p["walltime_min"] * 60 >= left:
        failed.append("walltime")  # must end before the pilot does
    if _num(slot["retire"]) and now >= slot["retire"]:
        failed.append("retiring")
    if slot["draining"] is not False:
        failed.append("draining")
    return failed


def pilot_failed_checks(pilot, p, now):
    """What rules a pilot (a partitionable or static slot) out for good,
    whatever runs on it now: its total cores, memory and disk, and the
    checks that do not depend on its use."""
    failed = []
    for k, total, need in (("cores", "total_cpus", "cores"),
                           ("memory", "total_memory", "memory_mb"),
                           ("disk", "total_disk", "disk_kb")):
        if not _num(pilot[total]) or pilot[total] < p[need]:
            failed.append(k)
    return failed + _pilot_checks(pilot, p, now)


def failed_checks(slot, p, now):
    """The attribute checks a slot fails for job parameters p. These
    are the conditions of WMAgent jobs' Requirements and of the CMS
    pilots' START that depend on the slot (spec G4)."""
    failed = []
    cpus = slot["cpus"]   # integers usually, but a real is a valid value
    if not _num(cpus) or (cpus != p["cores"] if slot["type"] == "Dynamic"
                          else cpus < p["cores"]):
        failed.append("cores")    # a dynamic slot takes only its own size
    if not _num(slot["memory"]) or slot["memory"] < p["memory_mb"]:
        failed.append("memory")
    if not _num(slot["disk"]) or slot["disk"] < p["disk_kb"]:
        failed.append("disk")
    return failed + _pilot_checks(slot, p, now)


def analyse(p, slots_by_site, now, running_sites=(), match=None):
    """Slots that fit job parameters p, and what rules the others out.

    match(slot) is HTCondor's own verdict for the slots that pass the
    attribute checks: True, False, or None when it cannot be checked
    (counted as fitting, and as unchecked)."""
    at_sites = pilots = pilots_fit = 0
    ruled = dict.fromkeys(CHECKS, 0)
    pilot_ruled = dict.fromkeys(CHECKS, 0)
    fit_by_site = {}
    refused = unchecked = 0
    for site in p["sites"]:
        for s in slots_by_site.get(site, ()):
            at_sites += 1
            if s["type"] in PILOT_TYPES:
                pilots += 1
                pf = pilot_failed_checks(s, p, now)
                for k in pf:
                    pilot_ruled[k] += 1
                pilots_fit += not pf
            failed = failed_checks(s, p, now)
            for k in failed:
                ruled[k] += 1
            if failed:
                continue
            verdict = match(s) if match else True
            if verdict is False:   # the pilot's START or the job's Requirements
                refused += 1
                continue
            if verdict is None:
                unchecked += 1
            f = fit_by_site.setdefault(site, [0, 0])
            f[0] += 1
            f[1] += s["state"] == "Unclaimed"
    no_slots = [s for s in p["sites"] if not slots_by_site.get(s)]
    out = {
        "slots_at_sites": at_sites,
        "ruled_out_at_sites": ruled,
        "pilots_at_sites": pilots,
        "pilots_ruled_out": pilot_ruled,
        "pilots_could_fit": pilots_fit,
        "rejected_by_matching": refused,
        "slots_fit": sum(f[0] for f in fit_by_site.values()),
        "slots_fit_free": sum(f[1] for f in fit_by_site.values()),
        "fit_by_site": dict(sorted(fit_by_site.items(),
                                   key=lambda kv: -kv[1][0])),
        "sites_without_slots": [s for s in no_slots
                                if s not in running_sites],
        "sites_not_visible": [s for s in no_slots if s in running_sites],
    }
    if unchecked:
        out["unchecked"] = unchecked
    return out


def parent_name(name):
    """A dynamic slot's partitionable slot: same START (spec G4)."""
    return _DYNAMIC_RE.sub(r"\1@", name or "")


class Pool:
    """The slots of the pools gwmsmon can read at a set of sites, with
    the pilots' START cached per slot."""

    def __init__(self, htcondor, classad, collectors, cache_file):
        self.htcondor = htcondor
        self.classad = classad
        self.collectors = collectors
        self.cache_file = cache_file
        try:
            with open(cache_file) as f:
                self.cache = json.load(f)
        except (OSError, ValueError):
            self.cache = {}
        for k in ("exprs", "refs", "jobrefs", "slots", "sites"):
            self.cache.setdefault(k, [] if k == "exprs" else {})
        self._parsed = {}

    def _query(self, constraint, projection):
        for host in self.collectors:
            yield from self.htcondor.Collector(host).query(
                self.htcondor.AdTypes.Startd, constraint=constraint,
                projection=list(projection))

    @staticmethod
    def _batches(sites):
        sites = sorted(s for s in sites if s and re.match(r"^[A-Za-z0-9_-]+$", s))
        for i in range(0, len(sites), SITE_BATCH):
            batch = sites[i:i + SITE_BATCH]
            yield batch, f'stringListMember(GLIDEIN_CMSSite, "{",".join(batch)}")'

    def _read_exprs(self, constraint):
        """Read START (and the other cached expressions) of the slots
        the constraint selects into the cache."""
        c = self.cache
        index = {e: i for i, e in enumerate(c["exprs"])}
        for ad in self._query(constraint, ("Name",) + EXPR_ATTRS):
            entry = []
            for k in EXPR_ATTRS:
                if k not in ad:
                    entry.append(-1)
                    continue
                e = str(ad.lookup(k))
                if e not in index:
                    index[e] = len(c["exprs"])
                    c["exprs"].append(e)
                entry.append(index[e])
            c["slots"][ad.get("Name")] = entry

    def refresh_exprs(self, sites, now):
        """Read START and Requirements of the non-dynamic slots at the
        sites: of pilots started since the last run, or of all once a
        day per site."""
        c = self.cache
        n_exprs = len(c["exprs"])
        n_full = n_incr = 0
        for batch, where in self._batches(sites):
            states = [c["sites"].get(s) for s in batch]
            full = any(st is None or now - st["full"] > FULL_REFRESH
                       for st in states)
            constraint = f'SlotType =!= "Dynamic" && {where}'
            if not full:
                since = min(st["since"] for st in states)
                constraint += f" && DaemonStartTime >= {int(since) - SINCE_MARGIN}"
            self._read_exprs(constraint)
            for s, st in zip(batch, states):
                c["sites"][s] = {"full": now if full else st["full"],
                                 "since": now}
            n_full += full
            n_incr += not full
        self._complete_refs()
        log.info("START cache: %d slots, %d expressions; %d site batches "
                 "read in full, %d since the last run; %d new expressions",
                 len(c["slots"]), len(c["exprs"]), n_full, n_incr,
                 len(c["exprs"]) - n_exprs)

    def _complete_refs(self):
        """The attributes each expression uses, nested ones too: the
        slot's (internal) and the job's (external), from one full ad of a
        slot that has it. An expression whose slot is gone by then is
        tried again at the next run; a few per run at most."""
        c = self.cache
        need = [i for i in range(len(c["exprs"])) if str(i) not in c["refs"]]
        if not need:
            return
        example = {}
        for name, entry in c["slots"].items():
            for i in entry:
                if i in need and i not in example and _SLOT_NAME_RE.match(
                        name or ""):
                    example[i] = name
        for i in need[:MAX_REF_LOOKUPS]:
            if i not in example:
                continue
            for fad in self._query(f'Name == "{example[i]}"', ()):
                refs, jobrefs = set(), set()
                for k in REF_ATTRS:
                    if k in fad:
                        refs |= {r.split(".")[-1]
                                 for r in fad.internalRefs(fad.lookup(k))}
                        jobrefs |= {r.split(".")[-1]
                                    for r in fad.externalRefs(fad.lookup(k))}
                c["refs"][str(i)] = sorted(refs)
                c["jobrefs"][str(i)] = sorted(jobrefs)
                break

    def repair(self, slots):
        """Pilots the cache misses (not there at the daily read, or a
        collector came back): read their START now, a batch of names at
        a time, instead of leaving them unchecked for a day."""
        missing = sorted({s["name"] for s in slots
                          if s["type"] in PILOT_TYPES
                          and s["name"] not in self.cache["slots"]
                          and _SLOT_NAME_RE.match(s["name"] or "")})
        missing = missing[:REPAIR_MAX]
        for i in range(0, len(missing), NAME_BATCH):
            names = ",".join(missing[i:i + NAME_BATCH])
            self._read_exprs(f'stringListMember(Name, "{names}")')
        if missing:
            self._complete_refs()
            log.info("START cache: read %d pilots it missed", len(missing))
        return len(missing)

    def slots(self, sites, extra_attrs=(), keep=None):
        """The slots at the sites. Each keeps its ad only if keep(slot):
        only slots that pass some attribute checks need HTCondor's."""
        refs = set(BASE_ATTRS) | set(extra_attrs)
        for r in self.cache["refs"].values():
            refs |= set(r)
        # attribute names are case-insensitive: "Start" is START
        cached = {a.lower() for a in EXPR_ATTRS}
        refs = {r for r in refs if r.lower() not in cached}
        seen = set()
        out = []
        for _batch, where in self._batches(sites):
            for ad in self._query(where, sorted(refs)):
                rec = slot_record(ad)
                if rec["name"] in seen:
                    continue
                seen.add(rec["name"])
                if keep is not None and not keep(rec):
                    rec["ad"] = None
                out.append(rec)
        # forget the slots that are gone, and the sites not asked for
        self.cache["slots"] = {n: e for n, e in self.cache["slots"].items()
                               if n in seen}
        self.cache["sites"] = {s: v for s, v in self.cache["sites"].items()
                               if s in sites}
        return out

    def match(self, slot, job):
        """HTCondor's verdict: the job's Requirements and the pilot's
        START, both ways. None if the pilot's START is not known."""
        ad = slot["ad"]
        if ad is None:
            return None
        if not slot.get("exprs"):
            entry = self.cache["slots"].get(parent_name(slot["name"]))
            if entry is None:
                return None
            for k, i in zip(EXPR_ATTRS, entry):
                if i >= 0:
                    if i not in self._parsed:
                        self._parsed[i] = self.classad.ExprTree(
                            self.cache["exprs"][i])
                    ad[k] = self._parsed[i]
            slot["exprs"] = True
        return bool(ad.symmetricMatch(job))

    def save(self):
        """Write the cache, without expressions no slot uses any more."""
        c = self.cache
        used = sorted({i for e in c["slots"].values() for i in e if i >= 0})
        remap = {old: new for new, old in enumerate(used)}
        c["exprs"] = [c["exprs"][i] for i in used]
        # an expression without refs yet keeps none: tried again
        c["refs"] = {str(remap[i]): c["refs"][str(i)] for i in used
                     if str(i) in c["refs"]}
        c["jobrefs"] = {str(remap[i]): c["jobrefs"][str(i)] for i in used
                        if str(i) in c["jobrefs"]}
        c["slots"] = {n: [remap.get(i, -1) for i in e]
                      for n, e in c["slots"].items()}
        self._parsed = {}
        _atomic_json(self.cache_file, c)


# --- One idle job per configuration ---

def config_constraint(g):
    """The configuration exactly: gwmsmon groups by these attributes."""
    c = (f'WMAgent_RequestName == "{g["request"]}" && '
         f'WMAgent_SubTaskName == "{g["subtask"]}" && '
         f'JobStatus == 1 && RequestCpus == {int(g["cores"])} && '
         f'JobPrio < {SPECIAL_JOB_PRIO}')
    for attr, key in (("OriginalMemory", "memory_mb"),
                      ("OriginalMaxWallTimeMins", "walltime_min")):
        if g[key]:
            c += f" && {attr} == {int(g[key])}"
    return c


def _schedd_jobs(name, collectors, tasks):
    """In a worker process, since a schedd may never answer (the HTCondor
    bindings set no timeouts): for each (index, constraint, sites), one
    idle job of that configuration, as ClassAd text."""
    import htcondor
    ad = None
    for host in collectors:   # the collector finds schedds in all of them
        try:
            ad = htcondor.Collector(host).locate(
                htcondor.DaemonTypes.Schedd, name)
            break
        except Exception:
            continue
    if ad is None:
        return {"error": f"not found in {', '.join(collectors)}"}
    try:
        sd = htcondor.Schedd(ad)
        found, missing = {}, []
        for idx, constraint, sites in tasks:
            # ids and site lists, many; then the one full ad
            pick = next((j for j in sd.query(
                constraint=constraint,
                projection=["ClusterId", "ProcId", "DESIRED_Sites"],
                limit=500) if job_sites(j.get("DESIRED_Sites")) == sites),
                None)
            full = sd.query(
                constraint=f"ClusterId == {int(pick['ClusterId'])} && "
                           f"ProcId == {int(pick['ProcId'])}",
                limit=1) if pick is not None else []
            if full:
                found[idx] = str(full[0])
            else:
                missing.append(idx)
        return {"found": found, "missing": missing}
    except Exception as e:
        return {"error": str(e)}


def find_jobs(configs, collectors, deadline=JOBS_DEADLINE):
    """One idle job per configuration, from its schedds, the most idle
    first and the next if one fails; a failed schedd is not asked again.
    Workers that miss the deadline are killed. Returns ({index: (schedd,
    job text)}, {index: why not}, errors)."""
    import multiprocessing as mp
    from concurrent.futures import FIRST_COMPLETED, ProcessPoolExecutor, wait

    order, tasks, skipped = {}, {}, {}
    for i, g in enumerate(configs):
        if not (_NAME_RE.match(g["request"]) and _NAME_RE.match(g["subtask"])):
            skipped[i] = "its name cannot be put in a query"
            continue
        order[i] = sorted(g["schedds"], key=lambda n: -g["schedds"][n])
        tasks[i] = (config_constraint(g), g["sites"])
    found, failed, errors, stuck = {}, set(), [], []
    futures = {}
    t_end = time.monotonic() + deadline
    pool = ProcessPoolExecutor(max_workers=JOB_WORKERS,
                               mp_context=mp.get_context("fork"))

    def submit(idxs):
        """Each configuration to its first schedd not failed; one task per
        schedd."""
        by_schedd = {}
        for i in idxs:
            names = [n for n in order[i] if n not in failed]
            if names:
                by_schedd.setdefault(names[0], []).append(i)
            else:
                skipped[i] = ("its schedds could not be read: "
                              + ", ".join(order[i]))
        for n, group in by_schedd.items():
            futures[pool.submit(_schedd_jobs, n, collectors,
                                [(i,) + tasks[i] for i in group])] = (n, group)

    try:
        submit(sorted(tasks))
        # each answer as it comes: a slow schedd holds only its own
        # configurations, and a failed one's go to their next schedd
        while futures:
            remaining = t_end - time.monotonic()
            if remaining <= 0:
                break
            done, _ = wait(futures, timeout=remaining,
                           return_when=FIRST_COMPLETED)
            retry = []
            for f in done:
                n, group = futures.pop(f)
                try:
                    res = f.result()
                except Exception as e:
                    res = {"error": str(e)}
                if res.get("error"):
                    errors.append(f"{n}: {res['error']}")
                    failed.add(n)
                    retry += group
                    continue
                for i, text in res["found"].items():
                    found[i] = (n, text)
                for i in res["missing"]:
                    skipped[i] = "no idle job of this configuration on its schedd"
            if retry:
                submit(retry)
        for n, group in futures.values():
            stuck.append(n)
            errors.append(f"{n}: no answer within {deadline} s")
            for i in group:
                skipped[i] = f"schedd {n} did not answer within {deadline} s"
    finally:
        if stuck:
            log.error("job lookups: no answer within %ds from %s; killing "
                      "workers", deadline, ", ".join(sorted(set(stuck))))
            for p in list(pool._processes.values()):   # a blocked call
                p.kill()
        pool.shutdown(wait=True, cancel_futures=True)
    return found, skipped, errors


# --- A run ---

def run(cfg, cache_file=CACHE_FILE):
    import classad
    import htcondor

    basedir = cfg.get("prodview", "basedir")
    pool_addr = cfg.get("htcondor", "pool")
    collectors = [h.strip() for h in cfg.get(
        "htcondor", "negotiator_collectors", fallback="").split(",")
        if h.strip()]
    t0 = time.time()
    now = int(t0)
    configs = idle_configs(basedir)
    errors = []

    # one idle job per configuration, from its schedds, which the
    # collector finds in all of these collectors
    found, skipped_idx, errors = find_jobs(configs[:MAX_CONFIGS],
                                           [pool_addr] + collectors)
    jobs = []
    for i in sorted(found):
        name, text = found[i]
        job = classad.ClassAd(text)
        configs[i]["job"] = f"{name} {job.get('ClusterId')}.{job.get('ProcId')}"
        jobs.append((configs[i], job))
    skipped = {}
    for i, why in sorted(skipped_idx.items()):
        skipped.setdefault(configs[i]["request"], why)
    for g in configs[MAX_CONFIGS:]:
        skipped.setdefault(g["request"],
                           f"beyond the {MAX_CONFIGS} most idle configurations")
    t_jobs = time.time()

    params = [job_params(job) for _g, job in jobs]
    sites = {s for p in params for s in p["sites"]}
    pool = Pool(htcondor, classad, collectors, cache_file)
    pool.refresh_exprs(sites, now)
    job_refs = set()
    for _g, job in jobs:
        if "Requirements" in job:
            job_refs |= {r.split(".")[-1] for r in
                         job.externalRefs(job.lookup("Requirements"))}

    def keep(slot):
        return any(slot["site"] in p["sites"] and not failed_checks(slot, p, now)
                   for p in params)

    slots = pool.slots(sites, job_refs, keep)
    if sites and not slots:
        raise RuntimeError("no slot ads from " + ", ".join(collectors))
    pool.repair(slots)
    t_slots = time.time()
    by_site = {}
    for s in slots:
        by_site.setdefault(s["site"], []).append(s)
    try:
        with open(os.path.join(basedir, "site_summary.json")) as f:
            running_sites = {k for k, v in json.load(f).items()
                             if v.get("Running")}
    except (OSError, ValueError):
        running_sites = set()

    # Jobs that agree on everything the slots' expressions and their
    # own Requirements read get the same answer: evaluated once
    start_job_attrs = sorted({a for r in pool.cache.get("jobrefs", {}).values()
                              for a in r})
    requests = {}
    done = {}
    for (g, job), p in zip(jobs, params):
        req = job.lookup("Requirements") if "Requirements" in job else None
        own = sorted(job.internalRefs(req)) if req is not None else []
        key = (json.dumps(p, sort_keys=True), str(req),
               tuple(str(job.get(a)) for a in start_job_attrs),
               tuple(str(job.get(a)) for a in own))
        if key not in done:
            done[key] = analyse(p, by_site, now, running_sites,
                                match=lambda s, job=job: pool.match(s, job))
        prefix = "/" + g["request"] + "/"
        item = {
            "subtask": (g["subtask"][len(prefix):]
                        if g["subtask"].startswith(prefix) else g["subtask"]),
            "cores": p["cores"], "memory_mb": p["memory_mb"],
            "disk_kb": p["disk_kb"], "walltime_min": p["walltime_min"],
            "sites": p["sites"], "schedds": sorted(g["schedds"]),
            "idle_jobs": g["idle_jobs"], "running_jobs": g["running_jobs"],
            "job": g["job"],
        }
        item.update(done[key])
        r = requests.setdefault(g["request"], {"priority": g["priority"],
                                               "configurations": []})
        r["configurations"].append(item)
    pool.save()
    out = {
        "updated": now,
        "min_priority": MIN_PRIORITY,
        "collectors": collectors,
        "slots_read": len(slots),
        "configurations": sum(len(r["configurations"])
                              for r in requests.values()),
        "configurations_not_read": max(0, len(configs) - MAX_CONFIGS),
        "requests": requests,
        # requests with idle main jobs not analysed, and why (the MCP's
        # not_analysed says it)
        "skipped": {r: why for r, why in skipped.items()
                    if r not in requests},
        "errors": sorted(set(errors)),
        "seconds": {"jobs": round(t_jobs - t0, 1),
                    "slots": round(t_slots - t_jobs, 1),
                    "match": round(time.time() - t_slots, 1)},
    }
    _atomic_json(os.path.join(basedir, OUTPUT), out)
    log.info("why_idle: %d configurations of %d requests, %d slots (%d "
             "kept), %d skipped, %s, max RSS %d MB", out["configurations"],
             len(requests), len(slots),
             sum(1 for s in slots if s["ad"] is not None), len(out["skipped"]),
             out["seconds"],
             resource.getrusage(resource.RUSAGE_SELF).ru_maxrss // 1024)
    return out


def main():
    parser = argparse.ArgumentParser(
        description="gwmsmon: why high-priority idle jobs do not start")
    parser.add_argument("--config", default="/etc/gwmsmon.conf")
    parser.add_argument("--cache", default=CACHE_FILE)
    args = parser.parse_args()
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(name)s %(levelname)s %(message)s")
    run(config.load(args.config), args.cache)


if __name__ == "__main__":
    main()
