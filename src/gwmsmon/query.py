"""HTCondor query layer.

Three query types that together collect everything all views need
in a single collection round:

  4a. Job-level queries — parallel schedd queries for individual jobs
  4b. Summary ad queries — collector queries for pool-wide data
  4c. Factory XML feeds — HTTP fetch of factory status

All classad values are converted to plain Python at the boundary.
"""

import gc
import logging
import multiprocessing as mp
import time
from concurrent.futures import (
    ProcessPoolExecutor,
    TimeoutError as FuturesTimeoutError,
    as_completed,
)
from urllib.request import urlopen
from urllib.error import URLError
from xml.etree import ElementTree

import classad
import htcondor

from gwmsmon import load, trends
from gwmsmon.convert import classad_to_python, convert_ad
from gwmsmon.forking import frozen_heap

log = logging.getLogger(__name__)

# Union of all attributes needed across all views (SPEC 4.4)
JOB_PROJECTION = [
    "JobStatus",
    "JobUniverse",
    "RequestCpus",
    "RequestMemory",
    "DESIRED_Sites",
    "MATCH_GLIDEIN_CMSSite",
    "Owner",
    "AccountingGroup",
    "AcctGroup",
    "WMAgent_RequestName",
    "WMAgent_SubTaskName",
    "JobPrio",
    # a schedd's queue order after JobPrio; WMCore sets them to minus the
    # job's number of sites and minus the agent's task id
    "PostJobPrio1",
    "PostJobPrio2",
    "CRAB_UserHN",
    "CRAB_ReqName",
    "CONDORA_RequestName",
    "CONDORA_Round",
    "DAGManJobId",
    "SubmitFile",
    "CMS_JobType",
    "CMS_RequestType",
    "CMS_CampaignName",
    "CMS_Type",
    "CMSSW_Versions",
    "OriginalMaxWallTimeMins",
    "OriginalMemory",
    "RequestDisk",
    "Environment",
    "Iwd",
    "CMS_SubmissionTool",
    "CMS_WMTool",
    # Service-job / DAGMan / hold/idle detail for /poolview/schedd/<n>
    "ClusterId",
    "ProcId",
    "QDate",
    "HoldReasonCode",
    "HoldReason",           # held jobs only (M7)
    "NumJobStarts",         # restarted jobs (M7)
    "ResidentSetSize",      # the most memory used, KiB (M4), rounded up
    "ResidentSetSize_RAW",  # the same, exact (the schedd rounds the other
                            # up by up to 25%)
    "DAG_NodesTotal",
    "DAG_NodesDone",
    "DAG_NodesQueued",
    "DAG_NodesReady",
    "DAG_NodesFailed",
    "DAG_NodesUnready",
    "DAG_NodesPrerun",
    "DAG_NodesPostrun",
    "DAG_InRecovery",
    "DAG_Status",
]

# Projection for history queries (exit code collection, SPEC 4.5)
HISTORY_PROJECTION = [
    "JobUniverse",
    "ExitCode",
    "ExitBySignal",
    "Chirp_WMCore_cmsRun_ExitCode",
    "Chirp_CRAB3_Job_ExitCode",
    "CompletionDate",
    "MATCH_GLIDEIN_CMSSite",
    "WMAgent_RequestName",
    "WMAgent_SubTaskName",
    "WMAgent_JobID",
    "NumJobStarts",
    "CRAB_UserHN",
    "CRAB_ReqName",
    "CONDORA_RequestName",
    "CONDORA_Round",
    "Owner",
    "DAGManJobId",
    "SubmitFile",
    # Diagnostics and efficiency metrics
    "RemoteUserCpu",
    "RemoteSysCpu",
    "CommittedSlotTime",
    "RequestCpus",
    "RemoteWallClockTime",
    "ResidentSetSize",
    "ResidentSetSize_RAW",
    "DiskUsage",
    "RequestMemory",
    "RequestDisk",
    "CpusProvisioned",
    "LastRemoteHost",
    "ChirpCMSSWElapsed",
    "ChirpCMSSWEvents",
    "ChirpCMSSWDone",
    # Job-id history watermark (see query_history_parallel)
    "ClusterId",
    "ProcId",
]

# Upper bound on history records read per schedd per cycle. A job-id
# watermark normally stops the scan after a few hundred records; the
# cap only matters if that record is gone (history wiped), when the
# scan would otherwise read the schedd's entire history.
HISTORY_MATCH_CAP = 200000

# Deadline for all history and completed-job queries of one cycle
# (normally 5-20s). A schedd call can block forever (the bindings set no
# timeout): twice the cycle hung until the systemd watchdog killed the
# collector an hour later (2026-11-04, 2026-11-19).
HISTORY_PHASE_TIMEOUT = 300


def get_schedds(pool, extra_collectors=None):
    """Query collector(s) for schedd ads.

    Returns a list of (schedd_ad, schedd_name, schedd_type, health) tuples.
    health is a dict with TotalRunningJobs, TotalIdleJobs, TotalHeldJobs,
    MaxJobsRunning from the schedd ad itself.
    """
    projection = [
        "Name", "MyAddress", "CMSGWMS_Type",
        "ScheddIpAddr", "Machine",
        # Job counts
        "TotalRunningJobs", "TotalIdleJobs", "TotalHeldJobs",
        "MaxJobsRunning",
        "TotalSubmitters", "TotalOwners",
        # Schedd-process health
        "RecentDaemonCoreDutyCycle", "ShadowsRunning",
        "MonitorSelfAge", "MonitorSelfImageSize", "MonitorSelfCPUUsage",
        "MonitorSelfResidentSetSize",
        # Throughput
        "RecentJobsStarted", "RecentJobsCompleted",
        "RecentJobsExited", "JobsStarted", "JobsCompleted",
        # File transfer queue
        "TransferQueueNumWaitingToUpload",
        "TransferQueueNumWaitingToDownload",
        # Build info / liveness
        "CondorVersion", "CondorPlatform",
    ]
    all_ads = {}
    for coll_addr in [pool] + (extra_collectors or []):
        t0 = time.perf_counter()
        try:
            collector = htcondor.Collector(coll_addr)
            ads = collector.query(htcondor.AdTypes.Schedd,
                                  projection=projection)
            load.LOG.add("schedd_ads", coll_addr, time.perf_counter() - t0,
                         len(ads), load.estimate_ad_bytes(ads, projection))
            for ad in ads:
                name = classad_to_python(ad.get("Name", "unknown"))
                if name not in all_ads:
                    all_ads[name] = ad
        except Exception:
            load.LOG.add("schedd_ads", coll_addr, time.perf_counter() - t0,
                         failed=True)
            log.warning("failed to query collector %s for schedds",
                        coll_addr, exc_info=True)
    result = []
    fields = (
        "TotalRunningJobs", "TotalIdleJobs", "TotalHeldJobs",
        "MaxJobsRunning", "TotalSubmitters", "TotalOwners",
        "RecentDaemonCoreDutyCycle", "ShadowsRunning",
        "MonitorSelfAge", "MonitorSelfImageSize", "MonitorSelfCPUUsage",
        "MonitorSelfResidentSetSize",
        "RecentJobsStarted", "RecentJobsCompleted",
        "RecentJobsExited", "JobsStarted", "JobsCompleted",
        "TransferQueueNumWaitingToUpload",
        "TransferQueueNumWaitingToDownload",
        "CondorVersion", "CondorPlatform",
    )
    for name, ad in all_ads.items():
        stype = classad_to_python(ad.get("CMSGWMS_Type", "unknown"))
        health = {f: classad_to_python(ad.get(f, 0)) or 0 for f in fields}
        result.append((ad, name, stype, health))
    return result


def query_schedd(schedd_ad, projection=None):
    """Query a single schedd for all jobs. No constraint — fetch all
    jobs regardless of status. Each view filters in aggregation.

    Returns (jobs, t_query, t_convert) where t_query is the wall time
    of schedd.query() and t_convert is the wall time of the
    classad→dict conversion loop.

    Critical: classad objects pin C++ memory. Convert all ads to plain
    Python immediately and delete the raw result before returning.
    """
    if projection is None:
        projection = JOB_PROJECTION
    schedd = htcondor.Schedd(schedd_ad)
    t0 = time.perf_counter()
    raw = schedd.query(projection=projection)
    t1 = time.perf_counter()
    jobs = []
    for ad in raw:
        jobs.append(convert_ad(ad, projection))
    t2 = time.perf_counter()
    del raw
    gc.collect()
    return jobs, (t1 - t0), (t2 - t1)


_libc = None


def _reset_worker_signals():
    """Reset SIGTERM/SIGINT to SIG_DFL in a forked subprocess.

    Workers inherit parent's signal handlers; that handler logs but does
    not interrupt their blocking C-level reads (incident 2026-05-11:
    8-worker pool stuck for 22h after SIGTERM). Default handlers let
    the kernel kill the worker cleanly.
    """
    import signal
    try:
        signal.signal(signal.SIGTERM, signal.SIG_DFL)
        signal.signal(signal.SIGINT, signal.SIG_DFL)
    except (ValueError, OSError):
        pass


def _worker_malloc_trim():
    """Call malloc_trim(0) in the worker to release freed pages back
    to the OS. Reduces worker RSS between successive schedd queries
    in the same long-lived ProcessPoolExecutor worker."""
    global _libc
    if _libc is None:
        try:
            import ctypes
            _libc = ctypes.CDLL("libc.so.6", use_errno=True)
            _libc.malloc_trim.argtypes = [ctypes.c_size_t]
            _libc.malloc_trim.restype = ctypes.c_int
        except Exception:
            _libc = False
    if _libc:
        try:
            _libc.malloc_trim(0)
        except Exception:
            pass


def _worker_query_schedd(name, my_address, stype, projection):
    """Run in subprocess: build a synthetic schedd ad from name +
    MyAddress, query it, convert all jobs to plain dicts, and return.

    The htcondor binding accumulates C++ memory across successive
    schedd.query() calls in a single process. malloc_trim releases
    glibc-held free pages back to the OS so worker RSS doesn't grow
    monotonically across the cycle's tasks.
    """
    _reset_worker_signals()
    ad = classad.ClassAd()
    ad["MyAddress"] = my_address
    ad["Name"] = name
    schedd = htcondor.Schedd(ad)
    t0 = time.perf_counter()
    try:
        raw = schedd.query(projection=projection)
    except Exception as exc:
        raise QueryFailed(f"{type(exc).__name__}: {exc}",
                          time.perf_counter() - t0) from None
    t1 = time.perf_counter()
    jobs = []
    for a in raw:
        d = convert_ad(a, projection)
        d["_schedd"] = name
        d["_schedd_type"] = stype
        jobs.append(d)
    t2 = time.perf_counter()
    del raw
    gc.collect()
    _worker_malloc_trim()
    return jobs, (t1 - t0), (t2 - t1), name


def query_schedds_parallel(schedd_info, projection=None, max_workers=8):
    """Query all schedds in parallel processes for job classads.

    schedd_info: list of (schedd_ad, schedd_name, schedd_type, health)
                 from get_schedds()

    Returns a list of plain Python dicts, each tagged with _schedd
    (name) and _schedd_type.

    Empty schedds (zero advertised jobs) are skipped — they can hang
    for ~90s with no data to return. Failed queries are warned and
    skipped; one bad schedd never blocks the cycle.
    """
    if projection is None:
        projection = JOB_PROJECTION

    all_jobs = []
    failed = []
    per_schedd = []
    n_skipped_empty = 0
    t_phase_start = time.perf_counter()

    ctx = mp.get_context("fork")
    with frozen_heap(), ProcessPoolExecutor(max_workers=max_workers,
                                            mp_context=ctx) as pool:
        futures = {}
        for ad, name, stype, health in schedd_info:
            total = (health.get("TotalRunningJobs", 0)
                     + health.get("TotalIdleJobs", 0)
                     + health.get("TotalHeldJobs", 0))
            if total == 0:
                n_skipped_empty += 1
                continue
            my_addr = classad_to_python(ad.get("MyAddress", ""))
            if not my_addr:
                log.warning("schedd %s has no MyAddress, skipping", name)
                failed.append(name)
                continue
            f = pool.submit(_worker_query_schedd,
                            name, my_addr, stype, projection)
            futures[f] = name

        for f in as_completed(futures):
            name = futures[f]
            try:
                jobs, t_q, t_c, _name = f.result()
                load.LOG.add("jobs", name, t_q, len(jobs),
                             load.estimate_bytes(jobs))
                all_jobs.extend(jobs)
                per_schedd.append((name, t_q, t_c, len(jobs)))
                del jobs
            except Exception as exc:
                load.LOG.add("jobs", name, _failed_seconds(exc), failed=True)
                log.warning("failed to query schedd %s, skipping", name,
                            exc_info=True)
                failed.append(name)

    gc.collect()

    t_phase = time.perf_counter() - t_phase_start
    t_query_sum = sum(p[1] for p in per_schedd)
    t_convert_sum = sum(p[2] for p in per_schedd)
    log.info(
        "schedd phase: %d schedds (%d empty skipped), %d jobs, "
        "wall=%.1fs, sum_query=%.1fs, sum_convert=%.1fs, procs=%d",
        len(per_schedd), n_skipped_empty, len(all_jobs), t_phase,
        t_query_sum, t_convert_sum, max_workers,
    )

    top = sorted(per_schedd,
                 key=lambda p: -(p[1] + p[2]))[:10]
    for name, t_q, t_c, n in top:
        log.info(
            "  slow schedd %s: query=%.1fs convert=%.1fs jobs=%d",
            name, t_q, t_c, n,
        )

    if failed:
        log.warning("skipped %d failed schedds: %s", len(failed),
                    ", ".join(failed))
    return all_jobs


# --- 4a-hist. Exit code collection via schedd.history() ---

def query_schedd_history(schedd_ad, since_time, projection=None):
    """Query a single schedd for recently completed jobs.

    Uses the since parameter as a stop condition — history is scanned
    most-recent-first and stops when CompletionDate drops below
    since_time.
    """
    if projection is None:
        projection = HISTORY_PROJECTION
    schedd = htcondor.Schedd(schedd_ad)
    since_expr = "CompletionDate < {}".format(int(since_time))
    jobs = []
    for ad in schedd.history(
        constraint="true",
        projection=projection,
        match=-1,
        since=since_expr,
    ):
        jobs.append(convert_ad(ad, projection))
    gc.collect()
    return jobs


def _history_since(watermark):
    """(since, match) arguments for schedd.history() from a watermark.

    A "cluster.proc" string is the newest record read last cycle:
    history returns exactly the records written after it, whatever
    their CompletionDate. A number is a timestamp (bootstrap, or a
    watermark saved before job-id watermarks): stop at the first record
    with an older CompletionDate.
    """
    if isinstance(watermark, str):
        return watermark, HISTORY_MATCH_CAP
    return "CompletionDate < {}".format(int(watermark)), -1


def _next_watermark(watermark, newest, now):
    """Watermark for the next cycle after a successful history read.

    newest: job id of the newest record read this cycle, or None.
    """
    if newest:
        return newest
    if isinstance(watermark, str):
        return watermark  # nothing written since that record
    return now


# Completed jobs still in the queue are read from the newest completion
# read before, with this much overlap (a job's CompletionDate is set when
# it completes; the schedd may publish it a little later). They used to
# be read for the whole 7-day window every cycle: about 101,000 jobs,
# 19 million ads a day (review 2026-12-06). The key in the watermarks:
COMPLETED_KEY = "completed:"
COMPLETED_OVERLAP = 900


def _worker_query_history(name, my_address, stype, watermark, projection):
    """Run in subprocess: schedd.history() query, convert to dicts, tag.

    Same pattern as _worker_query_schedd. Builds a synthetic schedd ad
    from name + MyAddress, queries history back to the watermark (see
    _history_since), converts every ad to a plain Python dict, tags with
    schedd/_schedd_type, and returns them with the job id of the newest
    record (None if there were none). malloc_trim releases freed pages
    so worker RSS doesn't accumulate across the cycle's tasks.
    """
    _reset_worker_signals()
    ad = classad.ClassAd()
    ad["MyAddress"] = my_address
    ad["Name"] = name
    schedd = htcondor.Schedd(ad)
    since, match = _history_since(watermark)
    jobs = []
    for a in schedd.history(
        constraint="true",
        projection=projection,
        match=match,
        since=since,
    ):
        d = convert_ad(a, projection)
        d["_schedd"] = name
        d["_schedd_type"] = stype
        jobs.append(d)
    newest = None
    if jobs and "ClusterId" in jobs[0] and "ProcId" in jobs[0]:
        newest = "{}.{}".format(jobs[0]["ClusterId"], jobs[0]["ProcId"])
    elif not isinstance(watermark, str):
        # Timestamp bootstrap that read nothing: on a CRAB schedd the
        # newest record is already older than the timestamp, so the
        # scan stops at once and would never yield a job id to switch
        # to. Take the newest record's id directly.
        for a in schedd.history(constraint="true",
                                projection=["ClusterId", "ProcId"],
                                match=1):
            newest = "{}.{}".format(int(a["ClusterId"]), int(a["ProcId"]))
    gc.collect()
    _worker_malloc_trim()
    return jobs, name, newest


def _worker_query_completed(name, my_address, stype, projection, since):
    """Run in subprocess: completed jobs (JobStatus 4) still in the queue.

    A job reaches history only when it leaves the queue. CRAB schedds
    keep completed jobs ~1-2h, Tier-0 schedds 10 days (LeaveJobInQueue),
    so history alone counts them late or, past the 7d window, never.
    Returns (jobs completed at or after `since`, name), tagged like
    history records.
    """
    _reset_worker_signals()
    ad = classad.ClassAd()
    ad["MyAddress"] = my_address
    ad["Name"] = name
    schedd = htcondor.Schedd(ad)
    jobs = []
    for a in schedd.query(
        constraint="JobStatus == 4 && CompletionDate >= {}".format(
            int(since)),
        projection=projection,
    ):
        d = convert_ad(a, projection)
        d["_schedd"] = name
        d["_schedd_type"] = stype
        jobs.append(d)
    gc.collect()
    _worker_malloc_trim()
    return jobs, name


class QueryFailed(Exception):
    """A query that failed after `seconds`: the load log counts the time
    a failed query took, not 0 (picklable: it crosses processes)."""

    def __init__(self, message, seconds):
        super().__init__(message, seconds)
        self.seconds = seconds


def _failed_seconds(exc):
    return getattr(exc, "seconds", 0)


def _timed(fn, *args):
    """Run in subprocess: fn(*args), and how long it took (M13)."""
    t0 = time.perf_counter()
    try:
        res = fn(*args)
    except Exception as exc:
        raise QueryFailed(f"{type(exc).__name__}: {exc}",
                          time.perf_counter() - t0) from None
    return res, time.perf_counter() - t0


def query_history_parallel(schedd_info, watermarks, default_since=300,
                           projection=None, max_workers=8,
                           completed_since=None,
                           timeout=HISTORY_PHASE_TIMEOUT, skip=()):
    """Query all schedds history in parallel processes.

    schedd_info: list of (schedd_ad, schedd_name, schedd_type, health)
    watermarks: dict of {schedd_name: newest job id read ("cluster.proc")
        or a timestamp}
    default_since: seconds back from now for schedds with no watermark

    completed_since: if set, also read completed jobs still in each
        schedd's queue (see _worker_query_completed) that completed at
        or after this time, or, for a schedd read before, since its
        newest completion read then (watermarks[COMPLETED_KEY + name],
        less COMPLETED_OVERLAP). Skipped for schedds with no running,
        idle or held jobs, as in the queue query.

    timeout: seconds for all queries together. Schedds that have not
        answered by then are skipped like failed ones and their worker
        processes killed.

    skip: schedds not read this cycle (busy, see load.history_skips):
        they keep their watermark, and the next read catches up.

    Returns (history_jobs, completed_jobs, new_watermarks).
    Failed schedd queries keep their old watermark.

    The watermark is the newest history record read, not a time.
    History is stored in the order jobs leave the queue, and CRAB jobs
    leave it ~1h after CompletionDate. A CompletionDate stop condition
    therefore ended the scan at the first late record: 32 of 3262
    completions in an hour on crab3@vocms0121 (2026-10-06).
    """
    if projection is None:
        projection = HISTORY_PROJECTION

    now = time.time()
    all_jobs = []
    completed_jobs = []
    failed = []
    failed_completed = []
    new_watermarks = {}

    def collect(f, kind, name, watermark):
        if kind == "completed":
            try:
                (jobs, _name), secs = f.result()
                load.LOG.add("completed", name, secs, len(jobs),
                             load.estimate_bytes(jobs))
                completed_jobs.extend(jobs)
                newest = max((j.get("CompletionDate") or 0 for j in jobs),
                             default=0)
                new_watermarks[COMPLETED_KEY + name] = max(
                    watermark or 0, newest) or now
            except Exception as exc:
                load.LOG.add("completed", name, _failed_seconds(exc),
                             failed=True)
                log.warning("failed to query completed jobs on schedd %s, "
                            "skipping", name, exc_info=True)
                failed_completed.append(name)
                if watermark is not None:
                    new_watermarks[COMPLETED_KEY + name] = watermark
            return
        try:
            (jobs, _name, newest), secs = f.result()
            load.LOG.add("history", name, secs, len(jobs),
                         load.estimate_bytes(jobs))
            if isinstance(watermark, str) and len(jobs) >= HISTORY_MATCH_CAP:
                log.warning("history watermark %s not found on %s: read "
                            "capped at %d records, some may be counted "
                            "twice", watermark, name, HISTORY_MATCH_CAP)
            all_jobs.extend(jobs)
            new_watermarks[name] = _next_watermark(watermark, newest, now)
        except Exception as exc:
            load.LOG.add("history", name, _failed_seconds(exc), failed=True)
            log.warning("failed to query history for schedd %s, skipping",
                        name, exc_info=True)
            failed.append(name)
            if name in watermarks:
                new_watermarks[name] = watermarks[name]

    ctx = mp.get_context("fork")
    stuck = []
    with frozen_heap():
        pool = ProcessPoolExecutor(max_workers=max_workers, mp_context=ctx)
        try:
            futures = {}  # future -> (kind, schedd name, watermark)
            for ad, name, stype, health in schedd_info:
                if name in skip:
                    load.LOG.skip("history", name, "schedd busy")
                    for k in (name, COMPLETED_KEY + name):
                        if k in watermarks:
                            new_watermarks[k] = watermarks[k]
                    continue
                my_addr = classad_to_python(ad.get("MyAddress", ""))
                if not my_addr:
                    log.warning("schedd %s has no MyAddress, skipping "
                                "history", name)
                    failed.append(name)
                    continue
                watermark = watermarks.get(name, now - default_since)
                f = pool.submit(_timed, _worker_query_history,
                                name, my_addr, stype, watermark, projection)
                futures[f] = ("history", name, watermark)
                active = (health.get("TotalRunningJobs", 0)
                          + health.get("TotalIdleJobs", 0)
                          + health.get("TotalHeldJobs", 0))
                cw = watermarks.get(COMPLETED_KEY + name)
                if completed_since is not None and active:
                    since = (max(completed_since, cw - COMPLETED_OVERLAP)
                             if isinstance(cw, (int, float)) else
                             completed_since)
                    f = pool.submit(_timed, _worker_query_completed, name,
                                    my_addr, stype, projection, since)
                    futures[f] = ("completed", name, cw)
                elif cw is not None:
                    new_watermarks[COMPLETED_KEY + name] = cw

            done = set()
            try:
                for f in as_completed(futures, timeout=timeout):
                    done.add(f)
                    collect(f, *futures[f])
            except FuturesTimeoutError:
                for f, (kind, name, watermark) in futures.items():
                    if f in done:
                        continue
                    if f.done():
                        collect(f, kind, name, watermark)
                        continue
                    stuck.append(f"{kind} {name}")
                    load.LOG.add(kind, name, timeout, failed=True)
                    if kind == "completed":
                        failed_completed.append(name)
                        if watermark is not None:
                            new_watermarks[COMPLETED_KEY + name] = watermark
                    else:
                        failed.append(name)
                        if name in watermarks:
                            new_watermarks[name] = watermarks[name]
        finally:
            if stuck:
                log.error("history phase: no answer within %ds from %s; "
                          "killing workers", timeout, ", ".join(stuck))
                # shutdown() would wait forever for a blocked call
                for p in list(pool._processes.values()):
                    p.kill()
            pool.shutdown(wait=True, cancel_futures=True)

    gc.collect()

    if failed:
        log.warning("skipped %d failed history queries: %s",
                    len(failed), ", ".join(failed))
    if failed_completed:
        log.warning("skipped %d failed completed-job queries: %s",
                    len(failed_completed), ", ".join(failed_completed))

    return all_jobs, completed_jobs, new_watermarks


# --- 4b. Summary ad queries ---

def query_schedd_summary_ads(pool):
    """Query collector for schedd summary ads (Submitter type).

    Returns a list of plain Python dicts with per-schedd totals.
    """
    collector = htcondor.Collector(pool)
    projection = ["Name", "ScheddName", "RunningJobs", "IdleJobs",
                   "HeldJobs", "CMSGWMS_Type"]
    t0 = time.perf_counter()
    ads = collector.query(htcondor.AdTypes.Submitter, projection=projection)
    load.LOG.add("submitter_ads", pool, time.perf_counter() - t0, len(ads),
                 load.estimate_ad_bytes(ads, projection))
    return [convert_ad(ad, projection) for ad in ads]


def query_slot_ads(pool):
    """Query collector for pilot/slot ads.

    Returns a list of plain Python dicts with slot-level information.
    """
    collector = htcondor.Collector(pool)
    projection = ["Name", "Machine", "SlotType", "Cpus", "Memory",
                   "GLIDEIN_CMSSite", "GLIDEIN_ToRetire", "State",
                   "Activity", "TotalSlotCpus", "TotalSlotMemory"]
    t0 = time.perf_counter()
    ads = collector.query(htcondor.AdTypes.Startd, projection=projection)
    load.LOG.add("slot_ads", pool, time.perf_counter() - t0, len(ads),
                 load.estimate_ad_bytes(ads, projection))
    return [convert_ad(ad, projection) for ad in ads]


def query_negotiator_ads(pool):
    """Query collector for negotiator ads.

    Returns a list of plain Python dicts with negotiation metrics.
    """
    collector = htcondor.Collector(pool)
    projection = ["Name", "LastNegotiationCycleDuration0"]
    t0 = time.perf_counter()
    ads = collector.query(htcondor.AdTypes.Negotiator, projection=projection)
    load.LOG.add("negotiator_ads", pool, time.perf_counter() - t0, len(ads),
                 load.estimate_ad_bytes(ads, projection))
    return [convert_ad(ad, projection) for ad in ads]


# --- 4b-2. Negotiator accounting ads ---

# Map negotiator Name prefix → site tier label
_NEGOTIATOR_TIERS = {
    "vocms0824": "CERN",
    "NEGOTIATORT1": "T1",
    "NEGOTIATORUS": "US_T2",
}


def negotiator_tier(neg_name):
    """Map a NegotiatorName to a site tier label."""
    for prefix, tier in _NEGOTIATOR_TIERS.items():
        if neg_name.startswith(prefix):
            return tier
    return "nonUS_T2_T3"


def site_to_tier(site):
    """Map a CMS site name (GLIDEIN_CMSSite) to a tier label that
    matches negotiator_tier() so the two can be reconciled."""
    if not isinstance(site, str) or not site:
        return "unknown"
    if site.startswith("T2_CH_CERN"):
        return "CERN"
    if site.startswith("T1_"):
        return "T1"
    if site.startswith("T2_US_"):
        return "US_T2"
    if site.startswith(("T2_", "T3_")):
        return "nonUS_T2_T3"
    return "unknown"


def query_unclaimed_by_tier(negotiator_collectors, skip=(), by_site=None,
                            missing=None):
    """Per-tier count of unclaimed (idle) slots.

    Queries each negotiator collector for State=="Unclaimed" startds,
    bins them by GLIDEIN_CMSSite -> tier. Used by /globalview/tier/<T>
    to split the "unaccounted" residual into real idle capacity vs
    measurement noise.

    Each negotiator collector typically knows about a subset of slots
    (the ones it negotiates for); querying all listed collectors and
    deduplicating by slot Name avoids double-counting in setups where
    the same slot ad appears in multiple collectors.

    skip: collectors that drop queries (load.dropping): not asked.

    by_site: if given, filled with each site's free cores by slot shape
        (cores, memory, minutes left), I/O slots apart (trends, M1).

    missing: if given, filled with the collectors not read this cycle
        (skipped or failed), so the free cores can say they are partial.
    """
    hosts = [h.strip() for h in negotiator_collectors.split(",")
             if h.strip()]
    seen_names = set()
    by_tier = {}
    projection = ["Name", "Cpus", "GLIDEIN_CMSSite", "Memory",
                  "GLIDEIN_ToDie", "MyCurrentTime", "SlotTypeID",
                  "GLIDEIN_ToRetire"]
    for host in hosts:
        if host in skip:
            load.LOG.skip("unclaimed_slots", host, "collector drops queries")
            if missing is not None:
                missing.append({"collector": host,
                                "why": "skipped: it drops queries"})
            continue
        t0 = time.perf_counter()
        try:
            collector = htcondor.Collector(host)
            ads = collector.query(
                htcondor.AdTypes.Startd,
                constraint='State == "Unclaimed"',
                projection=projection)
        except Exception:
            load.LOG.add("unclaimed_slots", host, time.perf_counter() - t0,
                         failed=True)
            log.warning("failed to query unclaimed slots from %s",
                        host, exc_info=True)
            if missing is not None:
                missing.append({"collector": host, "why": "query failed"})
            continue
        load.LOG.add("unclaimed_slots", host, time.perf_counter() - t0,
                     len(ads), load.estimate_ad_bytes(ads, projection))
        n_added = 0
        for ad in ads:
            name = classad_to_python(ad.get("Name"))
            if not name or name in seen_names:
                continue
            seen_names.add(name)
            site = classad_to_python(ad.get("GLIDEIN_CMSSite"))
            tier = site_to_tier(site)
            cpus = classad_to_python(ad.get("Cpus", 0)) or 0
            if not isinstance(cpus, (int, float)):
                cpus = 0
            entry = by_tier.setdefault(
                tier, {"cores": 0, "slots": 0})
            entry["cores"] += int(cpus)
            entry["slots"] += 1
            n_added += 1
            if by_site is not None:
                values = {k: classad_to_python(ad.get(k))
                          for k in projection[1:]}
                trends.add_free_slot(by_site, site,
                                     trends.free_shape(values, time.time()))
        log.info("unclaimed slots from %s: +%d new", host, n_added)
    return by_tier


def query_accounting_ads(negotiator_collectors):
    """Query Accounting ads from negotiator collector hosts.

    Args:
        negotiator_collectors: comma-separated collector hostnames

    Returns list of plain Python dicts with accounting attributes.
    """
    hosts = [h.strip() for h in negotiator_collectors.split(",") if h.strip()]
    all_ads = []
    for host in hosts:
        t0 = time.perf_counter()
        try:
            collector = htcondor.Collector(host)
            ads = collector.query(htcondor.AdTypes.Accounting)
            converted = [convert_ad(ad) for ad in ads]
            load.LOG.add("accounting_ads", host, time.perf_counter() - t0,
                         len(ads), load.estimate_bytes(converted))
            all_ads.extend(converted)
            log.info("accounting ads from %s: %d", host, len(ads))
        except Exception:
            load.LOG.add("accounting_ads", host, time.perf_counter() - t0,
                         failed=True)
            log.warning("failed to query accounting ads from %s", host,
                        exc_info=True)
    return all_ads


# The negotiators' own reports of their last cycles (NEGOTIATOR_NUM_CYCLE_STATS
# keeps 3 at least): when each ran, its matches, and the submitters it stopped
# at their fair-share limit while they still had idle jobs that fit a slot
# (matchmaker.cpp: rejected for the submitter limit, or MM_RESUME)
NEGOTIATOR_CYCLES = 3
_CYCLE_ATTRS = ("Time", "Duration", "Matches", "SubmittersShareLimit")


def query_negotiator_cycles(negotiator_collectors):
    """Each tier's negotiator's last cycles, newest first:
    {tier: {"negotiator", "cycles": [{"time", "duration", "matches",
    "share_limited": [submitter, ...]}]}}."""
    hosts = [h.strip() for h in negotiator_collectors.split(",") if h.strip()]
    projection = ["Name"] + ["LastNegotiationCycle%s%d" % (a, i)
                             for a in _CYCLE_ATTRS
                             for i in range(NEGOTIATOR_CYCLES)]
    out = {}
    for host in hosts:
        t0 = time.perf_counter()
        try:
            ads = htcondor.Collector(host).query(
                htcondor.AdTypes.Negotiator, projection=projection)
            load.LOG.add("negotiator_cycles", host, time.perf_counter() - t0,
                         len(ads), load.estimate_ad_bytes(ads, projection))
        except Exception:
            load.LOG.add("negotiator_cycles", host, time.perf_counter() - t0,
                         failed=True)
            log.warning("failed to query negotiator ads from %s", host,
                        exc_info=True)
            continue
        for ad in ads:
            name = str(ad.get("Name", ""))
            cycles = []
            for i in range(NEGOTIATOR_CYCLES):
                when = ad.get("LastNegotiationCycleTime%d" % i)
                if not when:
                    continue
                limited = str(ad.get(
                    "LastNegotiationCycleSubmittersShareLimit%d" % i, ""))
                cycles.append({
                    "time": int(when),
                    "duration": int(ad.get(
                        "LastNegotiationCycleDuration%d" % i, 0)),
                    "matches": int(ad.get(
                        "LastNegotiationCycleMatches%d" % i, 0)),
                    "share_limited": sorted(
                        x.strip() for x in limited.split(",") if x.strip()),
                })
            out[negotiator_tier(name)] = {"negotiator": name,
                                          "cycles": cycles}
    return out


# --- 4c. Factory XML feeds ---

def _parse_factory_urls(factory_urls_str):
    """Parse 'NAME=URL,NAME=URL' into list of (name, url) tuples."""
    result = []
    for part in factory_urls_str.split(","):
        part = part.strip()
        if not part:
            continue
        if "=" in part:
            name, url = part.split("=", 1)
            result.append((name.strip(), url.strip()))
        else:
            result.append((part, part))
    return result


def _fetch_xml(url, timeout=30):
    """Fetch and parse an XML document from a URL.

    Note: xml.etree.ElementTree does not expand external entities,
    so it is safe against XXE by default (unlike lxml).
    """
    import ssl
    ctx = ssl.create_default_context() if url.startswith("https") else None
    resp = urlopen(url, timeout=timeout, context=ctx)
    return ElementTree.parse(resp)


def _parse_descript_xml(tree):
    """Parse descript.xml into {entry_name: config_dict}.

    Attributes are XML attributes on the <attributes> child element
    (e.g., GLIDEIN_CMSSite="T1_DE_KIT"). Limits come from the
    <descript> child element (PerEntryMaxHeld, PerEntryMaxIdle, etc.).
    """
    entries = {}
    for entry_el in tree.iter("entry"):
        name = entry_el.get("name")
        if not name:
            continue
        cfg = {}
        # <attributes GLIDEIN_CMSSite="..." GLIDEIN_CPUS="..." .../>
        attrs_el = entry_el.find("attributes")
        if attrs_el is not None:
            cfg.update(attrs_el.attrib)
        # <descript PerEntryMaxHeld="80" PerEntryMaxIdle="80" .../>
        descript_el = entry_el.find("descript")
        if descript_el is not None:
            cfg.update(descript_el.attrib)
        entries[name] = cfg
    return entries


def _parse_status_xml(tree):
    """Parse rrd_Status_Attributes.xml into per-entry status.

    Returns {entry_name: {running, idle, held}} using the period=7200
    bucket and summing across frontends containing 'cmspilot'.
    Status values are XML attributes on <period> elements
    (e.g., StatusRunning="1.35", StatusIdle="9.97").
    """
    entries = {}
    for entry_el in tree.iter("entry"):
        name = entry_el.get("name")
        if not name:
            continue
        running = 0.0
        idle = 0.0
        held = 0.0
        for frontend_el in entry_el.iter("frontend"):
            fname = frontend_el.get("name", "")
            if "cmspilot" not in fname:
                continue
            for period_el in frontend_el.iter("period"):
                if period_el.get("name") != "7200":
                    continue
                running += float(period_el.get("StatusRunning", "0"))
                idle += float(period_el.get("StatusIdle", "0"))
                held += float(period_el.get("StatusHeld", "0"))
        entries[name] = {
            "running": int(round(running)),
            "idle": int(round(idle)),
            "held": int(round(held)),
        }
    return entries


def fetch_factory_xml(factory_urls_str, timeout=30):
    """Fetch factory XML status feeds.

    factory_urls_str: 'NAME=URL,NAME=URL' format
    timeout: per-URL fetch timeout in seconds

    Returns {site: {entry: {factory: {running, idle, held, ...}}}}.
    Dead URLs produce warnings but don't block.
    """
    urls = _parse_factory_urls(factory_urls_str)
    if not urls:
        return {}

    result = {}  # {site: {entry: {factory: {...}}}}
    errors = []

    for factory_name, base_url in urls:
        base_url = base_url.rstrip("/")
        t0 = time.perf_counter()
        try:
            descript_tree = _fetch_xml(
                base_url + "/descript.xml", timeout)
            status_tree = _fetch_xml(
                base_url + "/rrd_Status_Attributes.xml", timeout)
            load.LOG.add("factory_xml", factory_name,
                         time.perf_counter() - t0, 2)
        except (URLError, ElementTree.ParseError, OSError) as exc:
            load.LOG.add("factory_xml", factory_name,
                         time.perf_counter() - t0, failed=True)
            log.warning("factory %s fetch failed: %s", factory_name, exc)
            errors.append({"factory": factory_name, "error": str(exc)})
            continue

        descript = _parse_descript_xml(descript_tree)
        status = _parse_status_xml(status_tree)

        for entry_name, cfg in descript.items():
            site = cfg.get("GLIDEIN_CMSSite", "Unknown")
            entry_status = status.get(entry_name, {})

            entry_data = {
                "running": entry_status.get("running", 0),
                "idle": entry_status.get("idle", 0),
                "held": entry_status.get("held", 0),
                "maxIdle": _int_or(cfg.get("PerEntryMaxIdle"), 0),
                "maxHeld": _int_or(cfg.get("PerEntryMaxHeld"), 0),
                "maxMem": _int_or(cfg.get("GLIDEIN_MaxMemMBs"), 0),
                "maxWalltime": _int_or(cfg.get("GLIDEIN_Max_Walltime"), 0),
                "maxCpus": _int_or(cfg.get("GLIDEIN_CPUS"), 0),
            }

            site_entries = result.setdefault(site, {})
            entry_factories = site_entries.setdefault(entry_name, {})
            entry_factories[factory_name] = entry_data

        log.info("factory %s: %d entries parsed", factory_name,
                 len(descript))

    # the factories read: not every factory serving CMS (pages and the MCP
    # name them)
    return {"sites": result, "errors": errors,
            "factories": [n for n, _ in urls]}


def _int_or(val, default=0):
    """Convert to int, return default on failure."""
    try:
        return int(val)
    except (TypeError, ValueError):
        return default


# --- Orchestration ---

def query_all(cfg):
    """Execute all query types for a single collection round.

    Returns (jobs, summary_ads, factory_data, schedd_info).
    """
    pool = cfg.get("htcondor", "pool")

    t0 = time.time()
    load.LOG.reset()

    # 4a: job-level queries
    neg_hosts = cfg.get("htcondor", "negotiator_collectors", fallback="")
    extra = [h.strip() for h in neg_hosts.split(",") if h.strip()]
    # the collectors' own busy signals first: heavy queries back off (M13)
    load.LOG.collectors = load.collector_state(htcondor, [pool] + extra)
    schedd_info = get_schedds(pool, extra_collectors=extra)
    log.info("found %d schedds", len(schedd_info))
    jobs = query_schedds_parallel(schedd_info)
    log.info("collected %d jobs in %.1fs", len(jobs), time.time() - t0)

    # 4b: summary ads (can overlap with job queries in the future)
    t1 = time.time()
    summary_ads = {
        "submitters": query_schedd_summary_ads(pool),
        "slots": query_slot_ads(pool),
        "negotiator": query_negotiator_ads(pool),
        "schedd_health": {
            name: {**health, "CMSGWMS_Type": stype}
            for (_, name, stype, health) in schedd_info
        },
    }
    log.info("collected summary ads in %.1fs", time.time() - t1)

    # 4c: factory XML
    fetch_timeout = int(cfg.get("factoryview", "fetch_timeout",
                                fallback="30"))
    factory_data = fetch_factory_xml(
        cfg.get("factoryview", "factory_urls", fallback=""),
        timeout=fetch_timeout,
    )

    return jobs, summary_ads, factory_data, schedd_info
