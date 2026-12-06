"""What gwmsmon asks of the pool, and how busy the pool's daemons are
(spec-gwmsmon-mcp.md, M13).

Every query to a collector or a schedd is recorded: what it asked, how
long it took, how many ads came back and about how many bytes (the
records' size as JSON, from a sample). The collector writes them each
cycle to poolview/query_load.json, with the cycles of the last day and
the daemons' own busy signals: each collector's pending and dropped
queries (its Collector ad) and each schedd's duty cycle (its Schedd ad,
read anyway). Heavy queries back off from busy daemons: history reads
of a schedd at SCHEDD_BUSY_DUTY, collector slot reads while it drops
queries, and the why-idle run.
"""

import json
import os
import time

from gwmsmon.convert import classad_to_python

LOAD_FILE = "query_load.json"           # in poolview's basedir
DAY = 86400
SAMPLE_EVERY = 100                      # records sized for the estimate
SCHEDD_BUSY_DUTY = 0.95                 # RecentDaemonCoreDutyCycle
HISTORY_MAX_SKIPS = 6                   # cycles in a row, then read anyway
TOP_QUERIES = 300                       # kept in full from the last cycle
COLLECTOR_ATTRS = ("Name", "PendingQueries", "PendingQueriesPeak",
                   "DroppedQueries", "RecentDroppedQueries",
                   "ActiveQueryWorkers", "ActiveQueryWorkersPeak",
                   "RecentDaemonCoreDutyCycle", "UpdatesTotal")


def estimate_bytes(records):
    """About how many bytes came back: every SAMPLE_EVERY-th record's
    size as JSON, scaled to all."""
    n = len(records)
    if not n:
        return 0
    sample = records[::SAMPLE_EVERY]
    size = sum(len(json.dumps(r, default=str)) for r in sample)
    return int(size * n / len(sample))


def estimate_ad_bytes(ads, attrs):
    """The same for raw ads, as plain values of the attributes asked."""
    n = len(ads)
    if not n:
        return 0
    sample = ads[::SAMPLE_EVERY]
    size = sum(len(json.dumps({a: classad_to_python(ad.get(a)) for a in attrs},
                              default=str)) for ad in sample)
    return int(size * n / len(sample))


class QueryLog:
    """The queries of one cycle (or one why-idle run)."""

    def __init__(self):
        self.reset()

    def reset(self):
        self.queries = []
        self.skipped = []
        self.collectors = {}     # collector_state() of this cycle
        self.started = time.time()

    def add(self, kind, target, seconds, ads=0, nbytes=0, failed=False):
        q = {"kind": kind, "target": target, "seconds": round(seconds, 3),
             "ads": ads, "bytes": nbytes}
        if failed:
            q["failed"] = True
        self.queries.append(q)

    def skip(self, kind, target, why):
        self.skipped.append({"kind": kind, "target": target, "why": why})


LOG = QueryLog()   # this process's; the collector resets it each cycle


def by_kind(queries):
    out = {}
    for q in queries:
        k = out.setdefault(q["kind"], {"queries": 0, "seconds": 0.0,
                                       "ads": 0, "bytes": 0, "failed": 0})
        k["queries"] += 1
        k["seconds"] += q["seconds"]
        k["ads"] += q["ads"]
        k["bytes"] += q["bytes"]
        k["failed"] += bool(q.get("failed"))
    for k in out.values():
        k["seconds"] = round(k["seconds"], 1)
    return dict(sorted(out.items()))


def _num(x):
    return x if isinstance(x, (int, float)) and not isinstance(x, bool) \
        else 0


def collector_state(htcondor, hosts, log=LOG):
    """Each collector's own busy signals: one small query each. A host
    can answer for a helper collector too; the one with the most
    updates is the collector."""
    out = {}
    for host in hosts:
        t0 = time.time()
        try:
            ads = htcondor.Collector(host).query(
                htcondor.AdTypes.Collector, projection=list(COLLECTOR_ATTRS))
        except Exception as e:
            log.add("collector_ad", host, time.time() - t0, failed=True)
            out[host] = {"error": str(e)[:200]}
            continue
        log.add("collector_ad", host, time.time() - t0, len(ads),
                estimate_ad_bytes(ads, list(COLLECTOR_ATTRS)))
        if not ads:
            out[host] = {}
            continue
        ad = max(ads, key=lambda a: _num(classad_to_python(
            a.get("UpdatesTotal"))))
        out[host] = {k: classad_to_python(ad.get(k))
                     for k in COLLECTOR_ATTRS if k != "UpdatesTotal"}
    return out


def dropping(collectors):
    """The collectors that dropped queries recently."""
    return sorted(h for h, s in collectors.items()
                  if _num(s.get("RecentDroppedQueries")) > 0)


def busy_schedds(schedd_info):
    """{schedd: duty cycle} of the schedds at SCHEDD_BUSY_DUTY or more,
    from the ads gwmsmon reads each cycle."""
    out = {}
    for _ad, name, _stype, health in schedd_info:
        duty = _num(health.get("RecentDaemonCoreDutyCycle"))
        if duty >= SCHEDD_BUSY_DUTY:
            out[name] = round(duty, 3)
    return out


def history_skips(busy, skips_in_a_row):
    """The busy schedds whose history is not read this cycle: each at
    most HISTORY_MAX_SKIPS cycles in a row (the watermark keeps their
    place, but a long gap reads more at once). Updates skips_in_a_row."""
    skip = set()
    for name in busy:
        if skips_in_a_row.get(name, 0) < HISTORY_MAX_SKIPS:
            skip.add(name)
    for name in list(skips_in_a_row):
        if name not in skip:
            del skips_in_a_row[name]
    for name in skip:
        skips_in_a_row[name] = skips_in_a_row.get(name, 0) + 1
    return skip


def write(basedir, log, now, cycle_seconds, collectors, busy):
    """poolview/query_load.json: the last cycle in full, and each cycle
    of the last day by kind of query."""
    path = os.path.join(basedir, LOAD_FILE)
    try:
        with open(path) as f:
            old = json.load(f)
    except (OSError, ValueError):
        old = {}
    kinds = by_kind(log.queries)
    cycles = [c for c in old.get("cycles", []) if c.get("t", 0) > now - DAY]
    # t: when the cycle started; seconds: from then to its last query
    # (the cycle goes on writing files: gwmsmon()'s cycle_time is all of it)
    cycles.append({"t": int(log.started or now),
                   "seconds": round(cycle_seconds, 1),
                   "by_kind": kinds, "skipped": len(log.skipped)})
    queries = sorted(log.queries, key=lambda q: -q["seconds"])
    # every query that failed, with since when it fails cycle after cycle
    # (vocms0823 failed every cycle for days, seen only in the journal)
    before = {(q["kind"], q["target"]): q.get("failing_since")
              for q in old.get("last_cycle", {}).get("failed", [])}
    failed = [dict(q, failing_since=before.get((q["kind"], q["target"]))
                   or int(log.started or now))
              for q in log.queries if q.get("failed")]
    out = {
        "updated": int(now),
        "last_cycle": {
            "started": int(log.started),
            "seconds": round(cycle_seconds, 1),
            "by_kind": kinds,
            "queries": queries[:TOP_QUERIES],
            "queries_not_listed": max(0, len(queries) - TOP_QUERIES),
            "failed": failed,
            "skipped": log.skipped,
            "collectors": collectors,
            "busy_schedds": busy,
        },
        "cycles": cycles,
    }
    tmp = path + ".tmp"
    with open(tmp, "w") as f:
        json.dump(out, f)
    os.replace(tmp, path)
    return out
