# gwmsmon MCP server

gwmsmon's MCP server answers questions about CMS's HTCondor global pool from the data gwmsmon collects. It gives the
same information as gwmsmon's website (cms-gwmsmon.cern.ch), organised by the same entities, to any agent or person.
This document specifies what it answers and how, and what gwmsmon computes behind the answers. Operations (services,
Apache, firewall) are in `docs/OPERATIONS.md`, "MCP Server"; gwmsmon's own design is in `docs/SPEC.md`.

How to read it:
- Design items are **decided** (by the owner, with the date), **built** (deployed, with the date) or **proposal**.
- Facts are **verified** (seen in gwmsmon's live data or in HTCondor, with the date) or **code** (read in the source).
- The computed facts are numbered M1 to M13 (section 6); the source refers to them by these numbers.

## 1. Purpose and principles

- **General purpose.** The server covers all five views (production, analysis, global, pool, factory). Its tools
  follow gwmsmon's own entities, like the website, rather than the needs of any one client. Clients adapt to the
  tools (decided 2026-12-05).
- **Facts, and readings that show their work.** Where gwmsmon reads the facts (the reason for idle jobs), it gives
  the rule that decided it, the numbers it compared and every fact it read, in the same answer. "We need to make sure
  that MCP enable agents to derive their own conclusions" (decided 2026-12-05).
- **No comparisons between requests drawn by gwmsmon.** It gives the facts a client needs to compare requests, such
  as a schedd's queue order (section 5.5), and draws no conclusion from them (decided 2026-12-06).
- **The same answers as the website.** The pages are built from the server's own functions.
- **Read-only.** The server reads gwmsmon's files. It asks nothing of HTCondor, keeps no state and changes nothing.
- **The VM works; the pool is spared.** "The vm is essentially idling. We can give it heavy work. The only thing that
  we should avoid overloading is the collectors, i.e. asking for a lot more data from them or schedds or doing it too
  frequently"; "We can query the pool for more information if we need it. It's not forbidden, just load should be
  followed closely" (decided 2026-12-05). Where the snapshot gwmsmon already fetches gives an answer, it is computed
  from that.
- **Information before action.** On memory: "we can see how memory is used and we can as for less memory with condor
  edit (potentially) - no need to ask anyone"; "Before we worry about who and how will do it, we need the information
  to decide if it's even worth it" (decided 2026-12-05).
- **Why high-priority work idles.** The pool rarely says why a request's jobs do not run. HTCondor matches jobs to
  slots as it is told to, so the cause is almost always in what it was told or in what the pool has:
  - no slot fits the jobs (sites, memory per core, cores, disk, a wall time longer than the pilots have left);
  - the slots that fit are busy, shared the way the pool is configured to share them;
  - the sites supply few slots;
  - the jobs were submitted minutes ago;
  - the work is not in the pool yet.

  gwmsmon gives aggregated facts that tell these apart. Finding faults in HTCondor's matchmaking is not a goal: "I
  trust that it works as expected. We still can get the information, i.e. analyze why higher priority work idles
  while lower priority work is running" (decided 2026-12-05).

## 2. Access and protocol

- **Endpoint (built 2026-12-05):** `https://cms-gwmsmon.cern.ch:8443/mcp`.
  - No sign-in, and reachable from inside CERN only: "I don't want MCP to be open to the world"; "let's use a new
    port and no SSO" (decided 2026-12-05).
  - Apache terminates TLS on 8443 and proxies `/mcp` to `gwmsmon-mcp` on 127.0.0.1:5001.
  - The website and its SSO stay on 443, which does not serve `/mcp`.
- **Protocol:** MCP over Streamable HTTP, stateless, JSON answers only (GET gives 405).
  - Protocol versions 2025-11-25, 2025-06-18, 2025-03-26 and 2024-11-05.
  - Methods: `initialize` (with instructions), `ping`, `tools/list`, `tools/call`.
  - The transport is written in the module: the MCP Python SDK needs Python 3.10, and the VM runs 3.9.
- **Annotations:** every tool is read-only, idempotent and closed-world.
- **Limits:**
  - `Content-Type: application/json` only (415).
  - An `Origin` header only from cms-gwmsmon.cern.ch, vocms860.cern.ch or localhost (403); MCP clients send none.
  - At most 10 messages in a batch, and bodies of at most 64 kB.
  - Four tool calls at a time; the rest wait 10 s, then are told to retry.
  - Names are checked against a safe pattern, and numbers must be finite.
- **Errors:** a call that cannot be answered is a tool error that says why, such as an entity gwmsmon does not know,
  or gwmsmon's data missing ("treat this as unknown").

## 3. Conventions

- **Views:**
  - production: WMAgent requests;
  - analysis: CRAB tasks by user;
  - global: every job by user and accounting group;
  - pool: the schedds;
  - factory: the pilots.
- **Names:**
  - a production request by its full name, as in WMStats;
  - an analysis task as `user/task`;
  - a site by its CMS name (`T1_US_FNAL`);
  - a schedd by its name (`vocms0255.cern.ch`);
  - users and accounting groups as HTCondor reports them.
- **Freshness:**
  - Every answer carries `data_as_of` and `data_age_seconds`. Data more than an hour old means gwmsmon stopped
    collecting; clients treat it as unknown, not as all-clear.
  - why-idle facts more than 90 minutes old are flagged as stale.
  - `gwmsmon()` gives each part's own time.
- **Main and special jobs (verified 2026-12-04).**
  - For a request's main (processing) jobs, `JobPrio` is the request's priority.
  - WMAgent gives its special jobs 10,000,000 times an offset more (1 for Cleanup, 2 for LogCollect, 4 for Merge),
    so they go ahead of every main job by design.
  - A request's priority is its main jobs'. Requests, reasons and per-priority counts keep special jobs apart. Totals,
    site counts and campaigns add the two and say so.
- **Priority blocks:**
  - B0 at 130000 and above, which holds every special job;
  - B1 110000, B2 90000, B3 85000, B4 80000, B5 70000, B6 63000, B7 below.
- **Units and times:** cores are CPU cores; memory is in MB, wall time in minutes, unless a field says otherwise;
  times are ISO 8601 in UTC.
- **Shape of an answer:**
  - A summary by default, with more sections through `include=`.
  - `notes` in every answer explain its fields; answers with reasons carry the reason rules.
  - `request` gives the reason and `why_idle` first and the history last.
- **Size:**
  - Default answers are a few thousand to about 18,000 characters; `include=all` can reach about 70,000.
  - `max_chars` (on `overview`, `request`, `site`, `list`) cuts an answer from its end, lists first, and names what
    went in `left_out`.

## 4. Tools

Built 2026-12-05, replacing the first version's tools (`waiting`, `workflow`, `pool` and per-item tools). What those
gave is in these.

| Tool | Answers |
|---|---|
| `overview(view="production", max_chars)` | A view as a whole: jobs and cores running and idle now and on average over 3 hours, 24 hours and 7 days, how jobs finished (failure rate, top codes), the largest requests or users, the sites running most. Production adds main and special jobs, cores by request priority, the high-priority requests waiting by reason (the bottleneck), free cores, week-by-week pressure, and what needs attention (drops, requests that left the pool, stuck work, held jobs). Pool: the schedds. Factory: the pilots |
| `request(name, view="production", include, max_chars)` | A production request or analysis task: jobs and cores by subtask and site, configurations, completions and failure codes, efficiency. Production adds the priority, `idle_since`, the reason and `finish`. `include=`: `why_idle` (section 5.4), `health` (held, restarts, memory), `configurations`, `sites` (all, with completions at each), `failures` (failed jobs with log links), `history`, or `all` |
| `site(name, view="production", include, max_chars)` | A site: running cores by request priority (special jobs apart) and by category, idle jobs that may run there or only there, the requests that run or wait there most, completions and efficiency. Production adds free cores and why, the factories' pilots, a drop below normal, and stuck work. `include=`: `requests`, `failures`, `pilots`, `free_cores`, `history`, or `all`. `view="factory"`: the site's factory entries |
| `schedd(name, include)` | A schedd: jobs running, idle and held by universe, `MaxJobsRunning` and how close it is, duty cycle, transfer queues, held jobs by hold code, service jobs, the tasks with most jobs, gwmsmon's queries to it. `include="queue"`: its idle production jobs in HTCondor's queue order (section 5.5) |
| `user(name, view="analysis")` | A user: CRAB tasks (analysis), all jobs by task and accounting group (global), jobs over all schedds (pool) |
| `list(what, view, state, sort, min_priority, campaign, site, code, hours, days, limit, min_hours, max_running_share, max_chars)` | Find and rank: `requests` (in the pool; `state="waiting"`: high-priority requests waiting, with the reason; `state="left"`: requests that left the pool, with how long they took), `sites`, `schedds`, `users`, `campaigns` and `releases` (with main jobs' memory used against asked), `exit_codes`, `failed_jobs` (at a site), `groups` (jobs by accounting group), `tiers` (each group's share of each tier against its quota) |
| `history(entity, view="production", hours=24, step)` | Any series: `pool`, `request:`, `site:`, `schedd:`, `priority:B0..B7`, `campaign:`, `fairshare:<group>`. 30 days at up to 5-minute resolution, as about 96 points; beyond that, or with `step=hour/day/week`, production's pool, sites, schedds, priority blocks and campaigns over years |
| `gwmsmon()` | The service: a guide to the tools, the freshness of each part, the collector's state, what is kept for how long, its load on the pool and its back-off |

`list` sorts:
- requests: `running`, `idle`, `priority`, `failures`, `completed`, `held`, `restarted`;
- sites: `running`, `idle`, `free`, `efficiency`, `only_here`, `failures`, `pilot_cores`;
- schedds: `running`, `idle`, `held`, `duty`, `limit`, `uploads`;
- users: `running`, `idle`, `held`;
- campaigns: `running`, `idle`, `requests`;
- releases: `requests`, `running`, `finished`, `over_asked`.

Waiting requests default to `min_priority` 110000, `max_running_share` 0.05 and `min_hours` 0.

## 5. What gwmsmon reads and computes

### 5.1 The pools (verified 2026-12-05)

- **The global pool** has two central managers with the same ads, `cmsgwms-collector-global.fnal.gov` (FNAL) and
  `vocms4100.cern.ch` (CERN), each with about 180,000 slots on port 9618. FNAL's port 9620 holds only the schedds.
- **The CERN pool** (`vocms0824.cern.ch`, T2_CH_CERN) has about 25,000 slots.
- **HEPCloud** (`cmst1mgr2.fnal.gov:9620`: T3_US_NERSC, TACC, PSC, SDSC, Anvil, Lancium, OSG) does not answer from
  the VM: "HEPCloud is not essential" (decided 2026-12-05).
- **What gwmsmon reads:** schedds from FNAL's port 9620; slots from `vocms4100` and `vocms0824`; the tiers'
  negotiators from both pools.

### 5.2 Each collector cycle (code)

Collector cycles start at least 300 s apart. The collector writes each view's files under `/var/www/<view>/`.

| Data | What gwmsmon keeps |
|---|---|
| Jobs | Every job in the queues, held ones included: `JobPrio`, `PostJobPrio1`, `PostJobPrio2`, cores, memory, disk, wall time, sites, `HoldReasonCode`, `HoldReason`, `NumJobStarts`, `ResidentSetSize_RAW` |
| Requests | `totals.json`: running and idle jobs and cores per request and subtask. Each request's `detail.json`: its sites, memory, wall time, disk, campaign and release, and its jobs by configuration (wall time, memory, cores, sites, schedd) |
| Series | Each request, site, schedd, priority block and accounting group: 5-minute points for 3.5 days, hourly for 30 days. Special jobs' cores apart since 2026-12-04 |
| Sites | Running cores of main jobs by request priority and of special jobs (`site_priorities.json`); idle jobs that may run there or only there |
| Finished jobs | `condor_history`, incrementally per schedd from a watermark: exit codes, efficiency, memory, `NumJobStarts`; 7 days of completions in 10-minute buckets, and each production request's completions and efficiency sums by hour for 30 days |
| Schedds | `poolview/summary.json`: running jobs, `MaxJobsRunning`, duty cycle, transfer queues |
| Pilots | `factoryview/totals.json`: the FNAL and CERN factories' pilots running, queued and held per entry and site |
| Unclaimed slots | Per tier, each cycle, from `vocms4100` and `vocms0824`: cores, memory, disk, time left (M1) |
| Accounting | The tiers' negotiators: each group's quota, request and allocation; each user's priority, share and use; the negotiators' last cycles, with the submitters stopped at their fair share (section 5.6) |

### 5.3 How a job matches a slot (verified 2026-12-05)

- **The job's side.** WMAgent jobs' `Requirements` test only architecture, OS, disk, memory, cores and file transfer.
- **The pilot's side.** The rest is in the pilots' `START`:
  - the site (`DESIRED_Sites`);
  - the wall time against the pilot's end (`MaxWallTimeMins * 60 < GLIDEIN_ToDie - MyCurrentTime`);
  - retirement (`CurrentTime < GLIDEIN_ToRetire`) and draining nodes;
  - the exact core count of a dynamic slot;
  - some pilots' own policy: overflow regions, Backfill exclusions, pilots reserved to a group.

  A dozen distinct `START` expressions cover the pool.
- **I/O slots.** Most pilots carry, beside their partitionable slot, small static slots (1 core, 3,000 MB,
  `SlotTypeID == 3`) whose `START` takes only jobs that ask for I/O slots. At T1_US_FNAL and T2_US_Nebraska, 617 of
  635 pilots have them. gwmsmon judges a pilot by its largest slot and counts I/O slots apart.

### 5.4 Why idle (built 2026-12-05)

**How it runs.** `gwmsmon-why-idle.timer` runs `src/gwmsmon/why_idle.py` every 30 minutes, apart from the collector,
and writes `prodview/why_idle.json`. It covers the idle main jobs of requests at or above 85000, by configuration
(subtask, cores, memory, wall time, disk, sites), the most idle 100 configurations first. For each configuration:
- It reads one idle job of exactly that configuration from its schedd. Lookups run in worker processes with a
  deadline, because the bindings set no timeouts.
- It matches the job against the slots at its sites, first with the attribute checks: site, cores (exact for dynamic
  slots), memory, disk, wall time before `GLIDEIN_ToDie`, retirement and draining. These checks also say what rules
  slots out.
- Then it applies HTCondor's own matching to the slots that pass: the job's `Requirements` and the pilot's `START`,
  both ways, with HTCondor's ClassAd library. The counts are HTCondor's.
- It makes the same checks on the pilots, by their total cores, memory and disk. These say what rules a pilot out
  whatever runs on it.

**What it reports, per configuration** (`request(include="why_idle")`):
- Slots and pilots:
  - the slots that fit, free and busy;
  - `free_jobs`, the jobs of its shape the free slots it fits would hold (a free 100-core pilot holds many);
  - the pilots at its sites that could take it, and what rules out the rest;
  - slots and pilots refused by HTCondor's matching;
  - sites whose slots gwmsmon cannot see.
- What runs at the sites with fitting slots: this request, the same priority, higher, lower, special jobs, analysis,
  Tier-0.
- Its schedds: their state, and its idle jobs on each.
- Its accounting group, and the tiers whose negotiator stopped the group at its fair share (section 5.6).
- Idle jobs of other requests at the same or a higher priority that find free slots at the same sites.
- The factories' pilots queued and running at its sites.
- What-ifs (M11), and the history while it waited (M2).
- `not_analysed` with why, for requests it does not cover.

**Its load on the pool:**
- It reads slots only at the sites the jobs ask for, in batches.
- It caches the pilots' `START` (1.1 kB each) per slot and reads it only for new pilots, and for all pilots once a
  day.
- It reads one job per configuration.
- A run takes about 2 minutes, mostly the collector's own pace, and about 3 GB of memory (verified 2026-12-06: 31
  configurations, 2.9 GB).

**Checked against HTCondor (verified 2026-12-05).** For one idle job of each configuration of three requests, the
job's `Requirements` and the pilots' `START` were evaluated against all 203,574 slots with HTCondor's ClassAd library.
This is what `condor_q -better-analyze` evaluates; the command adds no check of its own and is not installed on the
VM. The requests were `BTV-RunIII2024Summer24wmLHEGS-00034`, `...-00030` and `HIG-RunIISummer20UL16wmLHEGENAPV-14146`.
- The attribute checks missed no slot HTCondor matched: 33,207 for 00034 and 14,496 for 00030, against HTCondor's
  33,082 and 13,389.
- Their extra slots were all pilots at T2_CH_CERN reserved to a group, which HTCondor's matching then refuses.
- On 97,276 slots at 10 sites, the reduced slot ads gwmsmon reads gave the same answer as the full ads for every slot.

### 5.5 A schedd's queue order (built 2026-12-06)

`schedd(name, include="queue")` gives the schedd's idle production jobs by request and subtask in HTCondor's queue
order. Each request's `why_idle` gives its standing in each of its schedds.
- **The order:** `JobPrio`, then `PostJobPrio1`, then `PostJobPrio2`, higher first.
  - WMCore sets `JobPrio` from the request's priority, `PostJobPrio1` to minus the job's number of sites, and
    `PostJobPrio2` to minus the agent's task id, so an older task in that agent goes first.
  - The negotiator takes a schedd's jobs in this order for each submitter, and offers a job a slot only if it fits.
- **Per row:**
  - the idle and running jobs;
  - the idle jobs of the rows ranked ahead;
  - the oldest idle job's submission time.
- **Per request:**
  - on each of its schedds, the idle jobs of other requests ranked ahead of its main jobs;
  - of those, the jobs of the same shape;
  - the largest request ahead with jobs of the same shape.
- **Facts only.** gwmsmon draws no conclusion from the order (section 1).

### 5.6 Fair share (built 2026-12-06)

The tiers are negotiated independently. The global pool runs T1, US_T2 and nonUS_T2_T3, each with its own negotiator
on `vocms4100`; the CERN pool runs its own negotiator on `vocms0824`. HEPCloud and the volunteer pool are outside the
tiers.

Each negotiator publishes its last cycles (`LastNegotiationCycle*`), including the submitters it stopped at their
fair share (`LastNegotiationCycleSubmittersShareLimit`). gwmsmon reads the last three cycles of each.
- From that report gwmsmon gives each user at each tier one of three states:
  - stopped at its fair share;
  - allowed, but no free slot matched;
  - no idle jobs for the tier.
- `list(what="tiers")` gives each group's quota, request and use at each tier.
- The reason `fair_share_limited` (section 7) uses the same report.
- A user's limit (`SubmitterLimit`) is not given: it depends on every submitter with idle jobs in that cycle, and
  cannot be recomputed from one snapshot. HTCondor's matchmaker shares a tier among all submitters with idle jobs
  anywhere.

**Proposal:** the per-user states and each group's allocation at each tier (the negotiator's limit over its share)
are on the website's group page but not yet in the server. They belong in `user(view="global")` and in
`list(what="tiers")`.

## 6. Computed facts

All are computed on the VM. Each item gives what gwmsmon computes, where the server gives it, and its load on the
pool.

| | gwmsmon computes | In the server | Load on the pool |
|---|---|---|---|
| M1 | **Free cores by site, and why they stay free:** no idle production job may run there (`no_idle_job`); the jobs that may do not fit (`too_few_cores`, `too_little_memory`); or the pilots end too soon (`pilot_ends_too_soon`). I/O slots apart. Also idle cores against free cores, week by week | `overview()`, `site()` (`free_cores`), `list(what="sites", sort="free")` | Four attributes on the unclaimed-slot query of each cycle |
| M2 | **Each request's `why_idle`, kept** every 30 minutes while it is analysed, and 14 days after | `request(include="why_idle")`: `why_idle.history`, up to 48 points per configuration | None |
| M3 | **Stuck work:** idle production jobs, main and special, whose sites all run nothing now, by site list | `overview()`'s `attention`, `site()`'s `stuck_here` | None |
| M4 | **Memory used against memory asked**, by subtask and memory asked. It covers running jobs (`ResidentSetSize_RAW`), the most any running job used since gwmsmon first saw the request (kept across restarts), and finished jobs from `condor_history`. It gives the median and 95th percentile of used/asked, and the jobs that used more than they asked. Also grouped by campaign and CMSSW release (main jobs, a request under its first step's), so a new request's likely memory is known before its jobs run | `request(include="health")`, `list(what="campaigns")`, `list(what="releases")` | One attribute on the job query; finished jobs' memory read already |
| M5 | **Sudden drops** in running cores by site, schedd and request, against the normal for that hour of the week. A drop is under 50% of normal and at least 1,000 cores below it (500 for a request). The normal needs two weeks of history; until then the last 24 hours are used (6 for a request) | `overview()`'s `attention`, `site()`'s `drop` | None |
| M6 | **Requests that left the pool:** none of their jobs has been in the pool for 6 hours; kept in view for a day | `overview()`'s `attention`, `list(what="requests", state="left")` | None |
| M7 | **Held jobs** by hold code (with one job's hold reason), site and subtask; **restarted jobs** (idle and running jobs that started before) by earlier starts | `request(include="health")`, `list(what="requests", sort="held"/"restarted")` | `HoldReason` (held jobs only) and `NumJobStarts` on the job query |
| M8 | Dropped (decided 2026-12-05): running `condor_q -better-analyze` adds nothing to M10 | | |
| M9 | **When a request's jobs in the pool would finish:** its main jobs in the pool against those completed over 3 and 24 hours; the hours to finish at each pace and at the cores running now; the median time in the pool and core-hours of finished requests of the same campaign and type over 90 days. Work the agents have not submitted is not in the pool | `request()`'s `finish`, `list(what="requests", state="waiting")` | None: the finished jobs read already |
| M10 | **Exact matching:** each idle configuration's own job ad against the slots with HTCondor's library (section 5.4) | `request(include="why_idle")` | One job ad per configuration every 30 minutes |
| M11 | **What-ifs** per configuration, by the attribute checks against the same checks for the job as it is: less memory (the measured peak and 20%, and 2,000 MB per core), half the cores at the same memory per core, half the wall time. Also `more_sites`: the pilots at sites not in its list that could take it, and those with the room free now, from a pilot inventory of the whole pool | `request(include="why_idle")`'s `what_if`; the inventory in `site()`'s `pilot_inventory`, `overview()`'s `pilots_in_pool`, `list(what="sites", sort="pilot_cores")` | The inventory: partitionable and static slots, 15 attributes, at the sites why-idle does not read already, every 30 minutes |
| M12 | **Long history on disk:** 5-minute rows for 30 days and hourly ones for 5 years, for the pool, each site, schedd, campaign and priority block. Finished requests with their time in the pool, core-hours and largest running cores. Normals by hour of the week. Not per request: 5-minute points for 30 days in memory would cost the collector several GB | `history(..., step=)`, `list(what="requests", state="left")`, `list(what="campaigns")` | None: disk on the VM |
| M13 | **Its own load on the pool** (section 6.1) | `gwmsmon()`, `overview(view="pool")` | Reads of the collectors' own ads |

### 6.1 Load on the pool (M13, built 2026-12-05)

- **It records what it asks.** For every query of the collector cycle and of the why-idle run, it records the
  collector or schedd, the time taken, the ads, and the bytes estimated from a sample. It keeps the last cycle in full
  and totals over a day.
- **It reads the daemons' busy signals each cycle:**
  - the collectors' `PendingQueries`, `RecentDroppedQueries` and `ActiveQueryWorkers` (verified on HTCondor 25.0.16);
  - each schedd's duty cycle.
- **It backs off on its own:**
  - A busy schedd's history (95% duty cycle or more) is not read, for at most 6 cycles in a row. It reads only what is
    new since the last cycle, watermarked per schedd, so nothing is lost.
  - A collector that drops queries is not asked for its unclaimed slots, and the why-idle run is skipped.
  - Every skip is recorded and shown.
- **Failing queries** are shown with the time they started failing.
- **Every new query is measured** before and after it is added.

## 7. The reason for idle jobs (built 2026-12-05, reworked 2026-12-06)

The reason is decided in the server and the website, and is gwmsmon's reading of each configuration's why-idle facts.
- **The rules:** fixed rules decided on the slots, not on the request's own idle count, so requests that share slots
  read alike. The first rule that applies gives the reason.
- **Per request:** a request's reason is its largest configuration's.
- **The bottleneck:** `overview()` counts each configuration's idle cores under its own reason.
- **Which requests:** a reason is given only for requests with idle main jobs. `just_submitted` needs a known idle
  time.

The rules, in order:
- `just_submitted`: idle for under an hour.
- `starting`: its main running cores rose over 45 minutes by at least 400 and by half of what ran then. It is getting
  slots.
- `sites_not_visible`: production runs at its sites, but their slots are in pools gwmsmon does not read (HEPCloud's,
  the volunteer pool).
- `no_slots_at_sites`: none of its sites has slots gwmsmon can see. The sites are named when there are few.
- `no_pilot_fits`: no pilot at its sites could take it, even empty. This is decided by the attribute checks and by
  HTCondor's matching on the empty pilot (the cached `START`). The answer names what rules them out.
- `schedd_holds_jobs`: schedds holding half or more of its idle jobs are at a limit. A schedd is at a limit when it
  runs 95% of its `MaxJobsRunning`, its duty cycle is 95% or more, or it has 100 jobs waiting to send input.
- **With free capacity** (`free_jobs` > 0):
  - `fair_share_limited`: half or more of that capacity is at tiers whose negotiator stopped its accounting group at
    its fair share in its last cycle.
  - `competing_for_free_capacity`: idle jobs of other requests at the same or a higher priority, whose own matching
    finds free slots at the same sites, are at least as many as `free_jobs`. They compete: HTCondor orders jobs by
    priority only within one submitter on one schedd.
  - `free_capacity_not_used`: it fitted free capacity in the previous run too, and fewer compete. It is not matched,
    for reasons gwmsmon does not see.
  - Otherwise, the capacity freed since the previous run is turnover: a detail of the rules below.
- `refused_by_matching`: no slot fits now. On the slots that pass the attribute checks, the pilot's `START` or the
  job's `Requirements` refuse it.
- `no_slot_fits_now`: pilots could take it once free, but no slot fits it now.
- `fitting_slots_busy`: otherwise; slots of its shape are busy.
- `not_analysed`: why-idle does not cover it, with why: under 85000, not among the configurations read, or its schedd
  not readable.

Details, one point each:
- what runs at the sites with fitting slots (whole sites, by priority against the request's, special jobs, analysis,
  Tier-0);
- holes of its size are rare: the pilots fit it but most slots at its sites are too small now, because freed cores go
  to smaller jobs; with the what-if for half the cores;
- restricted: under half the pilots at its sites could take it, with HTCondor's refusals;
- pilots queued at its sites by the factories gwmsmon reads (at least 20% of those running, and 100);
- fair share where a tier's negotiator stopped its group;
- schedds at a limit with a small share of its jobs;
- sites not visible.

Each reason comes with:
- its `code` and `title`;
- a `summary`;
- the comparison that decided it with the numbers (`rule`, for example `competing_idle_jobs 36000 >= free_jobs 806`);
- one point per detail.

Every fact it read is in the same answer, the rules are in the answer's notes, and the tool descriptions say to judge
from the facts rather than the label alone.

## 8. Out of scope

- Faults in HTCondor's matchmaking (decided).
- Changes of any kind: priorities, site lists, memory requests, actions on schedds. gwmsmon gives the information to
  judge whether a change is worth making (M4, M11).
- Work the agents have not injected into the pool: WMStats has it.
- Analysis (CRAB) and Tier-0 jobs in the reasons, except as what runs at the sites that fit.
- Alarms. gwmsmon gives facts and readings; what counts as a problem is for its clients to decide.

## 9. Open questions

1. **The reason's thresholds**, to be tuned with use:
   - idle under 1 hour;
   - starting at 400 cores and half of what ran 45 minutes earlier;
   - schedds at 95% of their limit or duty cycle, or 100 transfers waiting, holding half of its idle jobs;
   - fair share at half the free capacity;
   - restricted under 50% of pilots;
   - pilots queued at 20% of running and 100.
2. **Why-idle's coverage:** requests at or above 85000, and at most 100 configurations a run. Is that enough?
3. **Unknown schedds:** neither collector knows some requests' schedds (`vocms267`, a TC_Backfill request at
   200000), so they are not analysed. Read another collector, or leave them?
4. **Fair-share states and allocations in the server** (proposal, section 5.6).

## 10. Checks

- **Why-idle agrees with HTCondor:** for the cases of section 5.4, on whether slots fit and on what rules them out.
  Done 2026-12-05.
- **A gwmsmon that stopped collecting shows as unknown:** answers carry their age, and the instructions say that data
  over an hour old is not an all-clear.
- **Load is measured:** M13's figures show what gwmsmon costs the collectors and schedds, before and after each new
  query.
