# gwmsmon — Design Specification

## 1. Purpose

gwmsmon monitors the CMS global HTCondor pool — the distributed computing
infrastructure that runs CMS production and analysis workloads.

### Users

The **primary users are production operators**. They need to see what
production is running right now, and they need the full picture of the
pool: production workflows, but also analysis/user load, site health,
and pilot inventory — because everything competes for the same resources.

**Site and factory operators** are the second-tier audience. They check
specific sites: are pilots arriving, what's the utilization, are factory
entries in error state.

**Analysis users** are the third tier. The system can be used by
individual analyzers, but it's primarily used by operators to detect
abnormalities in user workloads.

### Core Design Principles

1. **Responsiveness**: Primary views must load in sub-second time. All
   data and graphs for the main pages must be pre-computed. It is not
   acceptable for primary information to have any loading delay.

2. **Visual stability**: No dynamic resizing or layout shifts as data
   loads. All containers have predetermined dimensions. Data fills
   space — it never reshapes it. Layout shifts interfere with cognitive
   analysis and are pure noise.

3. **Adaptive pre-rendering**: Start with on-demand graph generation.
   Track request frequency. Pre-render the most accessed graphs. Serve
   everything else on demand. The system learns what matters.

4. **Data freshness**: Every view must show how old its data is. A clear
   indicator ("12s ago") that turns to a warning when data is stale.

5. **Minimal pool load**: Use tiered polling (background vs active) and
   investigate HTCondor push/callback mechanisms. Only query aggressively
   for what's being watched.

---

## 2. Architecture Overview

```
┌─────────────────────┐     ┌───────────────────────┐
│   HTCondor Pool      │     │   GlideinWMS Factories │
│  (collectors/schedds)│     │  (XML status feeds)    │
└────────┬────────────┘     └──────────┬────────────┘
         │  htcondor API                │  HTTP/XML
         │  (parallel schedd queries)   │
         ▼                              ▼
┌─────────────────────────────────────────────────────┐
│         Long-Running Collection Process               │
│                                                       │
│  Continuous collection with adaptive pacing.          │
│  Two polling tiers:                                   │
│    Background — slow baseline for all views           │
│    Active — fast for views with active users           │
│                                                       │
│  HTCondor push/callbacks (to be investigated)         │
│                                                       │
│  Classad → Python conversion at the query boundary.   │
│  No classad objects in application data structures.    │
│  In-memory time-series rolling buffers.               │
└────────┬───────────────────────────┬─────────────────┘
         │                           │
         ▼                           ▼
   ┌───────────┐            ┌──────────────┐
   │ JSON files │            │ Time-series   │
   │ (pre-       │            │ JSON files    │
   │  computed   │            │ (periodic     │
   │  snapshots) │            │  flush from   │
   └─────┬─────┘            │  memory)      │
         │                   └──────┬───────┘
         │                          │
         ▼                          ▼
┌─────────────────────────────────────────────────────┐
│             Flask Web Application                     │
│                                                       │
│  JSON endpoints — serve pre-computed files            │
│  Graph endpoints — Matplotlib (adaptive pre-render)   │
│  HTML endpoints — Jinja2 templates                    │
│                                                       │
│  Graph popularity tracking for pre-render decisions   │
└────────────────────────┬────────────────────────────┘
                         │  HTTPS
                         ▼
                    Web Browser
              (server-rendered HTML,
               minimal JS for refresh,
               fixed-geometry layout)
```

---

## 3. Monitoring Views

Five views, each with its own data directory and URL namespace. All
views are equal peers in navigation — operators switch freely between
them.

| View         | URL prefix        | Content                                           |
|--------------|-------------------|---------------------------------------------------|
| Production   | `/prodview`       | WMAgent production workflows by request/subtask   |
| Analysis     | `/analysisview`   | CRAB analysis workflows (CMS production service)  |
| Global       | `/globalview`     | All schedds — per-user/task breakdown, site utilization, pilot inventory |
| Pool         | `/poolview`       | Scheduler health, negotiation times               |
| Factory      | `/factoryview`    | Glidein factory entries, pilot delivery status     |

### Changes from gwmsmon

**New globalview** replaces totalview, cmsconnectview, and
institutionalview. It queries **all schedds** regardless of type and
shows per-user, per-task information across the entire pool. This
eliminates the problem where schedds with unknown or changed
`CMSGWMS_Type` were invisible. Since we already query all schedds
across the other views, globalview reuses the same data with a
different aggregation (by user/task instead of by workflow).

**Kept separate**: analysisview stays its own view. CRAB is a CMS
production service with different characteristics than ad-hoc user
submissions.

**Dropped**: ElasticSearch history integration (exit codes, runtime
distributions). Exit codes now collected directly from HTCondor via
`schedd.history()` (see section 4.5).

### URL Routing

Explicit path prefixes for all entity types — no ambiguous routing:

```
/{view}/                          — overview page
/{view}/request/{name}            — request/workflow detail
/{view}/request/{name}/{subtask}  — subtask detail
/{view}/site/{name}               — site detail
/{view}/json/...                  — JSON data endpoints
/{view}/graphs/...                — graph endpoints
```

---

## 4. Data Collection

### 4.1 Collection Types

Three distinct collection patterns:

**Job-level collectors** (prodview, analysisview, globalview):
Query individual job classads from each schedd, aggregate into
summaries. Globalview queries **all schedds** — the same ones
prodview and analysisview query, plus any others (cmsconnect,
institutional, tier0, unknown types). Since we're hitting all
schedds anyway, globalview adds no extra pool load — it just
aggregates the data differently (by user/task).

**Summary collectors** (globalview, poolview):
Query schedd/pilot/factory summary ads for pool-wide metrics.
Globalview subsumes the old totalview role: site utilization,
pilot inventory, fairshare, and scheduler-universe jobs for
UserSummary.

**Post-processors** (utilization):
Derive rolling statistics from existing time-series data.

### 4.2 Collection Mechanism

**Adaptive pacing, not fixed cron intervals.** Each collector runs
continuously:
1. Query collector for schedd ads (one lightweight query)
2. Query each schedd in **parallel** for job classads
3. Aggregate and write output
4. Wait for cooldown, then repeat

The cooldown is the tuning parameter — run as fast as the pool allows.

**Tiered polling:**
- Views with active users get fast polling (short cooldown)
- Views with no active users get background polling (longer cooldown)
- The web layer signals which views are active

**HTCondor push/callbacks:** Investigate whether HTCondor supports
notification or streaming interfaces that could replace polling. To be
sorted out with HTCondor team. (TODO)

### 4.3 Classad Conversion

**All classad values are converted to plain Python types at the query
boundary.** This is a hard rule. The conversion layer:

- `classad.ExprTree` → evaluate via `.eval()`, then convert
- `classad.Value.Undefined` → `None`
- Numeric types (`int`, `long`, `float`) → Python native
- Lists → recursively convert elements
- Everything else → `str()`

No classad objects are ever stored in application data structures or
serialized to JSON.

### 4.4 Per-View Job Attributes

Attributes are categorized by role:

#### Production (prodview)

Grouping keys:
```
WMAgent_RequestName, WMAgent_SubTaskName, DESIRED_Sites, JobPrio
```

Status/metric fields:
```
JobStatus, RequestCpus, RequestMemory, EnteredCurrentStatus
```

Metadata (displayed, not aggregated):
```
MATCH_GLIDEIN_CMSSite, time()
```

Special features: Priority blocks (B0–B7) derived from JobPrio thresholds.

#### Analysis (analysisview)

Grouping keys:
```
CRAB_UserHN, CRAB_ReqName, DESIRED_Sites
```

Status/metric fields:
```
JobStatus, RequestCpus, RequestMemory
```

Metadata:
```
MATCH_GLIDEIN_CMSSite, QDate, CRAB_UserWebDir, DAG node counts
```

Queries schedds with `CMSGWMS_Type == "crabschedd"`.

#### Global (globalview)

Queries **all schedds** regardless of `CMSGWMS_Type`. Two roles:

**Per-user/task aggregation** (like old cmsconnect/institutional views):

Grouping keys:
```
AccountingGroup (or user identity), task identifier, DESIRED_Sites
```

Status/metric fields:
```
JobStatus, RequestCpus, RequestMemory
```

Metadata:
```
MATCH_GLIDEIN_CMSSite, QDate,
schedd origin (CMSGWMS_Type of the schedd)
```

Task identifier fallback chain: CRAB_ReqName → WMAgent_RequestName →
Dashboard_TaskId → BLTaskID → SubmitFile.

**Pool-wide summary** (like old totalview):
- Schedd summary ads (all schedds)
- CRAB scheduler-universe jobs (JobUniverse == 7) for UserSummary
- Pilot slot inventory (GLIDEIN_CMSSite, SlotType, CPU/memory/retirement)
- Factory XML feeds (descript.xml, rrd_Status_Attributes.xml)
- Collector claimed-slot counts
- Negotiator cycle duration
- Fairshare breakdown (production vs analysis vs other)

### 4.5 Exit Code Collection

Job-level views (prodview, analysisview, globalview) collect exit codes
from recently completed jobs using `schedd.history()` with the `since`
parameter.

**Why `since` matters:** HTCondor stores history most-recent-first.
Without `since`, `schedd.history()` scans the entire history file
(~15-17s per schedd regardless of result count). The `since` parameter
is a *stop condition* — the scan stops as soon as it hits a job older
than the cutoff. This makes incremental queries fast:

| Query type              | Time (busiest schedd) | Time (all 24 prod schedds, sequential) |
|-------------------------|-----------------------|----------------------------------------|
| Full history scan       | ~15s                  | ~6-7 min                               |
| Since 3 min ago         | ~0.6s                 | ~3s                                    |
| Since 1 min ago         | ~0.3s                 | <1s                                    |

**Collection pattern:**

1. Track a watermark per schedd: the job id (`"cluster.proc"`) of the
   newest history record read
2. Each cycle, query `schedd.history()` with `since=<that job id>`,
   which returns exactly the records written after it
   (`match=HISTORY_MATCH_CAP` bounds the read if the record is gone)
3. Projection: `ExitCode`, `ExitBySignal`, `Chirp_WMCore_cmsRun_ExitCode`,
   `Chirp_CRAB3_Job_ExitCode`, workflow/task identifiers, `CompletionDate`,
   `ClusterId`, `ProcId`
4. Aggregate into rolling exit code counters per workflow/task
   (bucketed by `CompletionDate`)
5. Update the watermark to the newest record's job id

The watermark must not be a time. History is written in the order jobs
leave the queue, not the order they complete, and CRAB jobs leave the
queue ~1h after `CompletionDate`. A `since=CompletionDate <
last_query_time` stop condition ends the scan at the first late record.
On crab3@vocms0121 that caught 32 of the 3262 completions in an hour
(2026-10-06), so analysis showed ~1% of its completions. Production
schedds were barely affected (10882 of 10893). A schedd with no
watermark, or a timestamp saved by an older collector, bootstraps with
the `CompletionDate` form once.

This runs alongside the live job queries in the same collection cycle,
adding ~3s sequential (~1s parallel) — negligible overhead.

**Exit code selection per view:**

CMS jobs publish full WMCore-range exit codes via Chirp classad attributes.
These carry much more information than the raw HTCondor `ExitCode` (0-255):

| View          | Primary code                        | Fallback     |
|---------------|-------------------------------------|--------------|
| prodview      | WMAgent rule (below)                | —            |
| analysisview  | `Chirp_CRAB3_Job_ExitCode`          | `ExitCode`   |
| globalview    | WMAgent rule for WMAgent jobs; else best Chirp → `SIG:N` → `ExitCode` | — |

**WMAgent rule** (`exitcodes.wmagent_exit_code`):
1. `ExitCode` == 0 → success.
2. `ExitCode` ≠ 0 and `Chirp_WMCore_cmsRun_ExitCode` non-zero → the
   Chirp code (CMSSW's full exit code, e.g. 8028).
3. `ExitCode` ≠ 0 and the Chirp code 0 or missing → a failure outside
   cmsRun, e.g. a WMAgent watchdog kill. HTCondor keeps only the low 8
   bits of the wrapper's exit status (50660 → 228), so the code is the
   WMCore code with that low byte when exactly one known code has it,
   else the raw `ExitCode`.

The Chirp code is CMSSW's exit code only. Preferring it whenever it
was set recorded watchdog kills as successes: at T1_ES_PIC, 42 of 443
production jobs in an hour had Chirp 0 and `ExitCode` 228 (MONIT:
50660). `describe()` labels a raw 1–255 code that is not in the table
with the WMCore code(s) sharing its low byte.

For **globalview** non-WMAgent jobs, the fallback chain is:
1. `Chirp_CRAB3_Job_ExitCode` (or `Chirp_WMCore_cmsRun_ExitCode`)
2. If `ExitBySignal` is true: store as `SIG:<ExitCode>` (e.g., `SIG:9`)
3. Otherwise: raw `ExitCode`

**Exit code descriptions:**

Exit codes are mapped to human-readable descriptions using the
`WM_JOB_ERROR_CODES` dictionary from
[WMCore/WMExceptions.py](https://github.com/dmwm/WMCore/blob/master/src/python/WMCore/WMExceptions.py),
stored locally in `gwmsmon/exitcodes.py`. The `describe()` function
handles three formats:

- `"SIG:<N>"` → "Killed by SIGKILL" (or signal name from POSIX table)
- `"<integer>"` → WMCore description if known, empty string if not
- Anything else → empty string

The web layer annotates each exit code with its description before
rendering templates. Unknown codes display a blank description column.

**Aggregation:**

Exit codes are accumulated into rolling time windows:

```python
exit_codes = {
    "<request_name>": {
        "<exit_code>": count,  # rolling window (e.g., last hour)
    }
}
```

Flushed to JSON per view: `exit_codes.json` (overall) and
`{request}/exit_codes.json` (per-workflow).

**Display:** Overview pages show a summary of non-zero exit codes
(failure rate, top exit codes with descriptions). Request detail pages
show the full exit code distribution with descriptions for that workflow.

**Window filter:** `/<view>/exitcode/<code>` and `/<view>/completed`
accept `?hours=N`, which restricts the workflow/site/user breakdown
tables to that window. Only the windows the collector pre-aggregates
are available (`EXIT_CODE_WINDOWS`: 1h, 24h, 7d); any other `N` snaps
up to the smallest window covering it, and the page labels the window
it actually used. The Window table's rows link to these views.

`7d` is served by each detail file's flat top-level aggregate — bucket
retention *is* 7d, so they are the same set. Only 1h and 24h get their
own `window_detail` block; emitting a 7d block too would double every
file for no new information.

The 1h + 24h blocks measured ~+26% on `_exitcodes/` (5.4 MB → 6.8 MB
across the three views). The cost is driven by dict *keys*, not job
counts — a workflow key costs the same whether its count is 5 or 5000,
and prodview's 24h block carries 530 of 2003 workflow keys.

Both the numerator and the denominator of the Failure % column are
windowed together (`window_detail[w].wf_totals`). Windowing only the
numerator would divide windowed failures by a 7d total and understate
failure rates.

**Overview window filter:** `/<view>/` accepts the same `?hours=N`,
retargeting the Workflows and Sites tables' Done/Fail/Fail%/CPU Eff/
Proc Eff columns. Sources: `wf_completion[wf].windows[w]` (per-window
totals *and* efficiency) and `site_exit_codes[site][w]` /
`[site].efficiency[w]`. The prodview Workflows table's CPU Eff / Proc
Eff previously showed *lifetime* efficiency; they now follow the
selected window, consistent with the Done/Fail columns beside them.

The overview stats table is not filtered — it carries a fixed row per
window (1h / 24h / 7d), each with its own mean from
`summary.json:averages[w]`.

`completion_cross_reference.json` entries are three fixed 6-wide
blocks, `[done, fail, cpu, wall_cpus, slot_ok, slot_all]` for 1h, 24h,
then 7d. The frontend indexes a window by offset (1h=0, 24h=6, 7d=12)
to re-weight efficiency over a filtered subset, so the block width and
order are a contract — `tests/test_overview_window.py` pins both.

Note the sparsity consequence: under `?hours=1` a workflow with no
completions in the last hour correctly shows zeros. Windowed
efficiency is a ratio of sums weighted by wall-cpu time, so a window
holding few core-hours yields a noisy or empty figure rather than a
wrong one.

**Efficiency over time:** `completion_histogram.json` (view level),
`<request>/completion_histogram.json` (per workflow; per globalview
owner, the sum over the owner's tasks) and
`_sites/<site>_histogram.json` carry, alongside `success`/`failure`,
per-10-min-bucket weights `cpu`, `wall_cpus`, `slot_ok`, `slot_all`
(seconds, aligned to `timestamps`). The view-level arrays sum real
sites only, the same scope as the headline efficiency. The
per-workflow arrays are the workflow's own efficiency buckets, the
numbers the request page already shows. Subtask pages have no
efficiency chart: buckets are keyed by request and site, not subtask.
The `efficiency` chart (overview, request and site pages, next to the
completion histogram) bins them hourly and plots CPU Eff =
Σcpu/Σwall_cpus and Proc Eff = Σslot_ok/Σslot_all. Faint lines are 1h
bins, bold lines a trailing 6h ratio of sums. An hourly bin with fewer
than 10 completions, or a 6h window with fewer than 30, is left as a
gap. Range is 7d, which is bucket retention.

On the request page the completion and efficiency charts follow the
page's period, like the running and idle chart (`data-interval`: 24h,
7d, 30d). Completions are counted per 10 minutes, hour or 6 hours;
efficiency per hour (24h, 7d) or 6 hours (30d), with a trailing window
of 6h, 6h or 24h. For 30 days a production request's
`completion_histogram.json` also carries `hourly`: the same six arrays
by hour for the time before its 10-minute buckets. A bucket that leaves
the 7-day window is added to its hour (`State._roll_hourly`), kept 30
days and saved with the exit-code state.

`/prodview/sites` has Current / CPU Efficiency / Processing Efficiency
panels with a 7d/30d range (`#CPUEff-30d` etc.). These read the site
timeseries `CPUEff`/`ProcEff`: the trailing-1h value stored each cycle,
which becomes hourly means after 3.5d and is kept 30d. Bold lines are a
trailing mean over 6h (7d range) or 24h (30d range). The timeseries
holds no job counts, so these panels cannot mask sparse hours. A
stored 0 is the sparse store's gap marker and is dropped. Hourly
downsampling averages those markers in, which biases sparse hours low.
Only prodview stores these keys.

### 4.6 Job Status Mapping

| JobStatus | Name      | Tracked in job-level views? |
|-----------|-----------|-----------------------------|
| 1         | Idle      | Yes (MatchingIdle)          |
| 2         | Running   | Yes                         |
| 3         | Removed   | Skipped                     |
| 4         | Completed | Skipped                     |
| 5         | Held      | Skipped                     |

Exception: globalview UserSummary tracks all statuses including
Held/Completed/Removed for the per-user summary.

---

## 5. Data Model

### 5.1 Core Aggregation Structure

The job-level collectors build nested dictionaries:

```python
workflows = {
    "<request_name>": {
        "<subtask_name>": {
            "Summary": {
                "Running": N,
                "MatchingIdle": N,
                "CpusInUse": N,
                "CpusPending": N,
            },
            "<site_name>": {
                "Running": N,
                "MatchingIdle": N,
                "UniquePressure": N,  # idle targeting only this site
                "CpusInUse": N,
                "CpusPending": N,
            }
        }
    }
}
```

Note: The priority dimension exists in the current system but is only
meaningful for prodview (8 priority blocks). Other views hardcode it.
Decision on whether to keep it as a universal dimension is **open**.

### 5.2 Output JSON Files

Each job-level view produces:

| File                         | Content                                |
|------------------------------|----------------------------------------|
| `summary.json`               | Top-level totals + per-schedd summaries |
| `totals.json`                | Aggregate counts + per-request summary  |
| `site_summary.json`          | Per-site aggregate metrics              |
| `{request}/summary.json`     | Per-request subtask breakdown           |
| `{request}/totals.json`      | Per-request aggregate                   |
| `{request}/exit_codes.json`  | Exit code distribution for this request |
| `{site}/summary.json`        | Per-site request breakdown              |
| `exit_codes.json`            | Overall exit code summary (top codes, failure rate) |

Prodview also writes `site_priorities.json`: running cores at each site,
special jobs (`JobPrio` of 10,000,000 and more) and main jobs by request
priority, for the MCP server (6.4); and, every 30 minutes from
`gwmsmon-why-idle`, `why_idle.json`: for each configuration of the idle
main jobs of requests at or above 110000, the slots that fit and what
rules the others out.

Globalview additionally produces:
- `poolview/summary.json` — scheduler health + UserSummary
- `factoryview/fact_entries.json` — factory entry-to-site mapping
- Pilot inventory and fairshare data (previously in totalview)

Note: The current totalview `site_summary.json` is 24MB because it
includes per-pilot debug data. **Needs review** — may need to split
into a lightweight summary for overview pages and detailed data for
drill-down. (TODO)

All JSON writes are atomic (write to tmp file, then rename).

### 5.3 Time-Series Storage

**Sparse in-memory time-series with periodic JSON flush.** No RRD, no
database, no external daemon.

The collection process (long-running) maintains time-series in memory:
- A data point is appended **only when the entity has data** (jobs
  running, idle, etc.). Inactive workflows produce no data points —
  no padding, no gaps filled with zeros.
- Every N cycles, the series are flushed to disk as JSON
- On startup, series are restored from the JSON files
- If the process crashes, at most a few minutes of data are lost

**Sparse storage matters.** Production workflows can be active for
months (up to a year). But most have bursts of activity, not
continuous presence. Sparse storage means a workflow active for 2
months out of a 6-month lifetime stores 2 months of data, not 6.
Graph rendering handles gaps naturally — no data means no line.

**Retention:**
- **Full resolution** (collection-step intervals): kept for 3.5 days
- **Hourly downsample**: kept for 365 days (covers the full workflow
  lifecycle — workflows can run up to a year)
- Points older than 365 days are dropped

Downsampling (averaging full-res points into hourly buckets) runs as
part of the periodic flush.

**Cleanup:** Workflow/request directories are pruned 30 days after
last activity (no data points recorded). This prevents unbounded
accumulation of dead directories.

**File format:**
```json
{
  "updated": 1772820180,
  "series": {
    "Running":   [{"t": 1772820000, "v": 45231}, ...],
    "Idle":      [{"t": 1772820000, "v": 12044}, ...],
    "CpusInUse": [{"t": 1772820000, "v": 98332}, ...]
  }
}
```

Timestamps are explicit per data point — no fixed step assumed.
Plain JSON — easy to inspect with `cat`, `jq`, or load in a notebook.
Matplotlib reads these files directly to render graphs.

**Standard series per type:**

| Type       | Series                                                  |
|------------|---------------------------------------------------------|
| summary    | Running, Idle, UniquePressure, CpusUse, CpusPending    |
| site       | Running, MatchingIdle, MaxRunning, CpusUse, CpusPen    |
| request    | Running, Idle, HighPrioIdle, LowPrioRun, CpusUse, CpusPending |
| subtask    | Running, Idle, CpusUse, CpusPending                    |
| fairshare  | ProdCpusUse, AnalCpusUse, ProdRunning, AnalRunning     |
| utilization| Running, MaxWasRunning, CpusUse, MaxWasCpusUse         |
| pilot usage| PartCpusUse, PartCpusFree, StatCpusUse, StatCpusFree   |

---

## 6. Web Application

### 6.1 Pages

Three page types per view:

**Overview page** (`/{view}/`):
- Summary numbers: Running, Idle, CpusInUse, CpusPending, RequestCount
- Summary time-series graphs (hourly/daily/weekly)
- Sortable, filterable request/workflow table
- Exit code summary (failure rate, top non-zero exit codes)
- Site summary table
- Data freshness indicator

**Request detail page** (`/{view}/request/{name}`):
- Subtask breakdown table
- Site allocation table
- Time-series graphs (request-level + per-subtask)
- Exit code distribution (full breakdown for this workflow)
- Task configuration (memory, cpus, desired sites)

**Site detail page** (`/{view}/site/{name}`):
- Workflow list at this site
- Utilization graphs
- Fairshare breakdown (globalview)
- Pilot statistics (globalview)
- Factory entry status (factoryview)

### 6.2 Graph Rendering

**Matplotlib** generates all graphs server-side as PNG images. A custom
style is defined once (color palette, fonts, transparency, line weights,
grid style) and applied consistently across all views. Graphs should
look modern and clean — not like rrdtool output from the 1990s.

**Adaptive pre-rendering:**

1. All graph requests are logged with a hit counter
2. A background process periodically ranks graphs by frequency
3. The top N most-requested graphs are pre-rendered during each
   update cycle and served as static files
4. All other graphs are generated on demand
5. N is tuned based on pre-rendering time budget

Graphs that were popular but stop being requested naturally fall off
the pre-render list. No cleanup needed.

**Fixed dimensions:** All graph containers have predetermined pixel
sizes set in the HTML template. `<img>` tags have explicit `width` and
`height` attributes. Whether the graph is pre-rendered, on-demand, or
still loading, the space is reserved. No layout shifts.

### 6.3 Frontend

**Server-rendered HTML with minimal JavaScript.**

- **Templates**: Jinja2 (Flask built-in)
- **Graphs**: Server-rendered Matplotlib PNGs, delivered as `<img>` tags
- **JavaScript**: Minimal — vanilla JS or a small utility library for:
  - Auto-refresh (periodic reload of data and graph images)
  - Table sorting and filtering
  - Data freshness indicator (live-updating age display)
- **CSS**: Clean, modern styling. No heavy framework required.

No single-page app framework. No heavy charting library. The server
decides what the page looks like and delivers finished HTML + images.
JavaScript is glue, not architecture.

**Key principles:**
- Fixed layout geometry — all containers have known dimensions
- Data freshness shown on every view with age indicator
- Overview pages load fully from pre-computed data
- Detail pages may have on-demand elements with acceptable delay
- Light on client resources — no multi-megabyte JS bundles

### 6.4 MCP Server

`gwmsmon-mcp` (`src/gwmsmon/mcp.py`) serves read-only MCP tools over the
files of all five views at `https://cms-gwmsmon.cern.ch:8443/mcp`,
reachable from CERN only, for any agent or person. The tools follow
gwmsmon's entities, like the website: `overview`, `request`, `site`,
`schedd`, `user`, `list`, `history` and `gwmsmon`. They return facts, and
gwmsmon's readings with the rules and facts behind them; what counts as a
problem is for the clients to decide. Specification:
`spec-gwmsmon-mcp.md`. Operations: `docs/OPERATIONS.md`, MCP Server.

---

## 7. Technology Stack

| Layer              | Choice                | Rationale                                    |
|--------------------|-----------------------|----------------------------------------------|
| Language           | Python 3              | HTCondor bindings, team expertise             |
| Web framework      | Flask                 | Simple, fits a mostly-static-file app         |
| Template engine    | Jinja2                | Comes with Flask, well-documented             |
| Graph rendering    | Matplotlib            | Publication-quality server-side PNGs          |
| Time-series storage| In-memory + JSON flush| No external dependencies, easy to debug       |
| Snapshot storage   | JSON files            | Pre-computed, atomic writes, trivially inspectable |
| Frontend JS        | Vanilla / minimal     | Auto-refresh, table sort, freshness display   |
| Authentication     | CERN SSO (OpenID Connect) | Existing infrastructure                  |
| Process model      | Long-running collector + Flask app | Not cron — adaptive pacing        |

---

## 8. Configuration

INI format (`/etc/gwmsmon.conf`):

```ini
[prodview]
basedir = /var/www/prodview/

[analysisview]
basedir = /var/www/analysisview/

[globalview]
basedir = /var/www/globalview/

[poolview]
basedir = /var/www/poolview/

[factoryview]
basedir = /var/www/factoryview/

[htcondor]
pool = cmsgwms-collector-global.fnal.gov:9620
# pool1 = backup-collector:9620   (optional)

[utilization]
timespan = 31
```

---

## 9. Operational Requirements

### Security
- Run all components as an unprivileged service account. No root.
- CERN SSO (OpenID Connect) for web access.

### Reliability
- Atomic file writes (tmp + rename) for all JSON output
- Graceful handling of schedd query failures (skip and continue)
- Guard against overlapping collection runs
- Staleness detection — frontend shows data age, warns when stale

### Testing

Two test tiers:

**HTCondor interface tests**: Run against a real pool. Verify that
expected classad attributes exist and have expected types. These are
contract tests that catch schema changes in HTCondor or CMS job
infrastructure. Run on a schedule.

**Aggregation unit tests**: Feed mock Python dicts into the aggregation
logic, verify output. Pure Python, fast, no HTCondor dependency.

The boundary between the two is the classad-to-Python conversion layer.

---

## 10. Open Questions

| # | Topic | Notes |
|---|-------|-------|
| 1 | Consolidate update scripts into shared library vs single process | Shared library = independent failure domains. Single process = less overhead. Either way, common logic must be factored out. |
| 2 | Priority as universal dimension vs prodview-specific | Only prodview uses priority blocks meaningfully. Others hardcode it. |
| 3 | site_summary.json content | Currently 24MB with per-pilot debug data. May need summary vs detail split. |
| 4 | Containerization | Good for deployment, but need to sort out persistent state (JSON files, htcondor module access). |
| 5 | HTCondor push/callbacks | Can we subscribe to changes instead of polling? To be investigated with HTCondor team. |
| 6 | Parallel schedd queries — collector impact | Querying schedds in parallel should be safe (separate daemons on separate machines) but need to confirm no collector contention. |

---

## 11. Data Flow Summary

```
Continuous (adaptive pacing):

  Collector ──query schedd list──▶ list of schedd ads
       │
       ▼
  Parallel schedd queries ──job classads──▶ convert to Python dicts
       │
       ▼
  Aggregate:
    workflows[request][subtask][site] → {Running, Idle, CpusInUse, ...}
    taskInfo[user][task] → {metadata}
    gsites[site][request] → {Running, Idle, ...}
       │
       ├──▶ JSON files (atomic write)
       │
       └──▶ Time-series updates (sparse — only if entity has data)

  Adaptive pacing: if view has active users → short cooldown
                    if view has no users   → long cooldown

Periodic (hourly):
  Downsample full-res points older than 3.5 days → hourly
  Drop points older than 365 days
  Prune workflow dirs inactive for 30+ days
  Read time-series → compute daily max → write maxused.json

On HTTP request:
  JSON endpoints   → stream pre-computed file
  Graph endpoints  → serve pre-rendered (if popular) or generate on demand
  HTML endpoints   → render template

Background:
  Track graph request frequency → pre-render top N graphs each cycle
```

---

## Appendix A: Migration from gwmsmon

| gwmsmon                | gwmsmon              | Change                          |
|------------------------|-----------------------|---------------------------------|
| analysisview           | analysisview          | Kept separate (CRAB is a CMS production service) |
| cmsconnectview         | globalview            | Absorbed into globalview        |
| institutionalview      | globalview            | Absorbed into globalview        |
| totalview              | globalview            | Absorbed into globalview        |
| prodview               | prodview              | Same concept                    |
| poolview               | poolview              | Same concept                    |
| factoryview            | factoryview           | Same concept, update factory URLs |
| ElasticSearch history  | (dropped)             | Exit codes now come from schedd.history() directly |
| Walltime over-use plots| (dropped)             | Jobs are killed anyway, not actionable |
| Memory over-use plots  | (dropped)             | Not useful for operators        |
| Python 2.7             | Python 3              | Full rewrite                    |
| Cheetah templates      | Jinja2                | Flask built-in                  |
| mod_wsgi 3.4           | Flask                 | Modern, simple                  |
| jQuery + Google Charts | Minimal vanilla JS    | No heavy frameworks             |
| rrdtool graphs         | Matplotlib            | Modern, clean visuals           |
| RRD files + rrdcached  | Sparse in-memory + JSON flush | No external daemons, debuggable, 365-day retention |
| Fixed cron intervals   | Adaptive pacing       | Continuous collection           |
| Sequential schedd queries | Parallel            | Major speedup                   |
| On-demand graphs only  | Adaptive pre-rendering| Usage-driven                    |
| No freshness indicator | Age display + warning | Always visible                  |
| Running as root        | Unprivileged account  | Security                        |
| No tests               | Two-tier testing      | Interface + aggregation         |
