# gwmsmon — Operations Guide

## Services

| Service | Description | Port |
|---------|-------------|------|
| gwmsmon-collect | HTCondor pool data collector | — |
| gwmsmon-web | Flask web application | 5000 (localhost) |
| gwmsmon-mcp | MCP server, at `:8443/mcp` (CERN only) | 5001 (localhost) |
| gwmsmon-why-idle.timer | Why high-priority idle jobs do not start, every 30 min | — |
| httpd | Apache reverse proxy + SSO | 80, 443 |

```bash
sudo systemctl status gwmsmon-collect gwmsmon-web gwmsmon-mcp httpd
sudo journalctl -u gwmsmon-collect -f   # collector logs
sudo journalctl -u gwmsmon-web -f       # web logs
sudo journalctl -u gwmsmon-mcp -f       # MCP server logs, one line per tool call
systemctl list-timers gwmsmon-why-idle  # last and next why-idle run
sudo journalctl -u gwmsmon-why-idle     # why-idle runs
```

## Service Sandbox

The account the services run as, `gwmsmon`, also has a login and sudo, and its home holds its SSH
keys, login scripts and the Python packages installed with `pip --user` (Flask, matplotlib). So
the four units (audit 2026-12-05) keep the whole system read-only to the services
(`ProtectSystem=strict`) except where each writes: the collector `/data/www` (the target of the
`/var/www` symlink, which systemd does not follow) and its runtime directory; why-idle
`/data/www/prodview` and its state directory; the web app its cache directory; the MCP nothing.
`/var/lib/gwmsmon/.ssh` and the EOS keytab are inaccessible to all of them (only the kinit cron
job reads the keytab). No capabilities, no new privileges, kernel and namespace restrictions;
`tests/test_units.py` checks the essentials. `systemd-analyze security <unit>`: 3.3 to 3.5, from
7.7 to 7.8 before.

## Deployment

```bash
./deploy.sh            # sync source only
./deploy.sh --restart  # sync + restart services
```

The script rsyncs `src/gwmsmon/` and `systemd/` to the server, clears `__pycache__`, and optionally restarts services with health checks. The target host is configured in `deploy.sh`.

## Directory Layout

| Path | Contents |
|------|----------|
| `/opt/gwmsmon/src/gwmsmon/` | Application source code |
| `/opt/gwmsmon/systemd/` | Service unit files |
| `/var/www/{prodview,analysisview,globalview,poolview,factoryview}/` | Pre-computed JSON data |
| `/var/www/globalview/exit_code_state.pickle` | Persisted exit code and efficiency state for restart recovery (~350MB, pickle) |
| `/var/lib/gwmsmon/` | The service account's home and working directory; read-only to the services |
| `/run/gwmsmon-collect/` | Collector lock file (systemd RuntimeDirectory) |
| `/var/lib/gwmsmon-why-idle/` | Why-idle START cache (systemd StateDirectory) |
| `/var/cache/gwmsmon-web/` | matplotlib cache of the web app (systemd CacheDirectory) |

## Configuration

### Application config: `/etc/gwmsmon.conf`

Required INI file. The application has no hardcoded hostnames.

```ini
[htcondor]
pool = <collector_host>:<port>
negotiator_collectors = <host1>,<host2>

[factoryview]
factory_urls = <label>=<url>,<label>=<url>
```

### Apache: `/etc/httpd/conf.d/`

| File | Purpose |
|------|---------|
| `gwmsmon.conf` | Reverse proxy, static and JSON aliases (each with `ProxyPass ... !`, since `ProxyPass /` wins over an Alias), SSO Location directive, HTTP→HTTPS redirect, `ServerTokens Prod`, `TraceEnable Off` |
| `gwmsmon-mcp.conf` | Port 8443: TLS VirtualHost for the MCP server only, no SSO; `ProxyPassInherit Off` so the web application's proxy rules do not reach it |
| `oidc-gwmsmon.conf` | OIDC provider config (contains client secret, chmod 640) |
| `ssl.conf` | TLS VirtualHost (port 443), Let's Encrypt certificate; any host name but cms-gwmsmon.cern.ch redirects there; HSTS for 7 days |

### CERN SSO

- OIDC client ID: `cms-gwmsmon`
- Client registered at https://auth.cern.ch
- Uses mod_auth_openidc with CERN Keycloak
- TLS terminates in Apache on vocms860 (see TLS certificate below)
- Currently: `Require valid-user` (e-group restriction via roles pending)

### TLS certificate (Let's Encrypt)

Apache on vocms860 terminates TLS itself: `cms-gwmsmon.cern.ch` is a DNS
alias of vocms860 (no CERN proxy in front). Since 2026-12-04 the
certificate comes from Let's Encrypt; before, a manually installed CERN CA
certificate expired on 2026-11-25 because nothing renewed it.

| Item | Location |
|------|----------|
| Certificate, key | `/etc/letsencrypt/live/cms-gwmsmon.cern.ch/{fullchain,privkey}.pem` (used by `ssl.conf`) |
| Renewal settings | `/etc/letsencrypt/renewal/cms-gwmsmon.cern.ch.conf` (webroot `/var/www/acme`, ECDSA) |
| Renewal job | `certbot-renew.timer` (twice daily; renews 30 days before expiry, certificates last 90) |
| Reload after renewal | `/etc/letsencrypt/renewal-hooks/deploy/reload-httpd.sh` |
| Old CERN CA files | `/etc/pki/tls/{certs,private}/cms-gwmsmon*`, copies in `/root/tls-backup-20261204/` |

Validation is HTTP-01 on port 80, which needs:
- port 80 open to the internet in the CERN firewall (it was closed in March
  2026, when a first attempt timed out);
- `/.well-known/acme-challenge/` served by Apache from `/var/www/acme`, ahead
  of the SSO and the HTTPS redirect, and excluded from the Flask proxy
  (`ProxyPass /.well-known/acme-challenge/ !` in `gwmsmon.conf`; without it
  Flask answered 404).

```bash
sudo certbot certificates                 # expiry of the current certificate
systemctl list-timers certbot-renew.timer # next renewal attempt
sudo certbot renew --dry-run              # test renewal against the staging CA
sudo journalctl -u certbot-renew          # renewal runs
```

The certificate covers `cms-gwmsmon.cern.ch` and `vocms860.cern.ch`, so the
redirect from `https://vocms860.cern.ch` to `cms-gwmsmon.cern.ch` works
without a certificate warning.

## MCP Server

`gwmsmon-mcp` (`src/gwmsmon/mcp.py`) answers MCP clients at
`https://cms-gwmsmon.cern.ch:8443/mcp`, from CERN only and with no sign-in: CERN's perimeter
firewall opens 80 and 443 to vocms860, not 8443. The pages and their SSO stay on 443, which
does not serve `/mcp`. It reads the files of all five views, keeps nothing and writes nothing.
Its tools are by gwmsmon's own entities, for any agent or person; the Ops Console is the first
user (`spec-gwmsmon-mcp.md`).

The tools follow gwmsmon's own entities, over all five views (production, analysis, global,
pool, factory), like the website: a summary by default, more with `include=`. gwmsmon is not
made for one client: the Ops Console is its first agentic user (owner, 2026-12-05). The tools
of the first version (`waiting`, `workflow`, `pool`, and the per-item ones of that day) were
replaced on 2026-12-05; what they gave is in these.

| Tool | Answers |
|------|---------|
| `overview(view="production")` | A view as a whole: now, averages, how jobs finished, the largest requests or users, the busiest sites; production adds priorities, high-priority waiting by reason, free cores, weekly pressure, what needs attention; pool: schedds; factory: pilots |
| `request(name, view="production", include="")` | A production request or analysis task (user/task): jobs by subtask and site, configurations, completions and failure codes, efficiency, reason, finish. `include=why_idle,health,configurations,sites,failures,history` or `all` |
| `site(name, view="production", include="")` | A site: what runs and waits, by priority and category, completions and efficiency, free cores and why, pilots, drop, stuck work. `include=requests,failures,pilots,free_cores,history`; `view="factory"`: its entries |
| `schedd(name)` | A schedd: jobs by universe, limit and how close, duty cycle, transfer queues, held by hold code, service jobs, top tasks, gwmsmon's queries to it |
| `user(name, view="analysis")` | A user: CRAB tasks (analysis), all jobs by task and group (global), over all schedds (pool) |
| `list(what, view, state, sort, min_priority, campaign, site, code, hours, days, limit, min_hours, max_running_share)` | Find and rank: `requests` (`state="waiting"`: high-priority waiting with the reason; `state="left"`: left the pool), `sites`, `schedds`, `users`, `campaigns` and `releases` (with main jobs' memory used against asked), `exit_codes`, `failed_jobs` (at a site), `groups`, `tiers` |
| `history(entity, view="production", hours=24, step="")` | Any series: `pool`, `request:`, `site:`, `schedd:`, `priority:`, `campaign:`, `fairshare:`; 30 days from the in-memory series, longer (or per hour/day/week) from the long history |
| `gwmsmon()` | The service: a guide to the tools, freshness of each part, collector state, retention, its load on the pool and back-off |

Default answers are a few thousand to about 18,000 characters; `include=all` can reach 70,000
(a large request or site). `max_chars` (on `overview`, `request`, `site`, `list`) cuts an answer
from its end, lists first, and names what it left out (`left_out`). `request` keeps the reason and `why_idle` first and the history last,
and gives a site's idle counts only where they differ from the request's.

Main (processing) jobs and special jobs (Merge, Cleanup, LogCollect, `JobPrio` of 10,000,000
and more) are kept apart in requests, reasons and per-priority counts; overview totals, site
counts and campaigns add them together and say so. The transport is MCP's Streamable HTTP, stateless, JSON
answers only (GET gives 405). It is written out in the module because the MCP Python SDK needs
Python 3.10 and RHEL9 runs 3.9. Limits (audit 2026-12-05): `Content-Type: application/json`
only (415), an `Origin` header only from cms-gwmsmon.cern.ch, vocms860.cern.ch or localhost
(403; MCP clients send none), batches of at most 10 messages, 4 tool calls at a time (others
wait 10 s, then are told to retry), bodies of 64 kB, finite numbers only.

What the collector writes for it (since 2026-12-04):
- `prodview/site_priorities.json`: running cores at each site, special jobs and main jobs by
  request priority
- since 2026-12-05 (spec section 6): `prodview/health.json` (held jobs by hold code, restarted
  jobs, memory used against asked, peaks kept across restarts), `drops.json`, `left_pool.json`,
  `stuck.json`, `free_cores.json`, `prodview/history/` and `poolview/query_load.json` (below,
  "Pool Load and Trends")
- series `site_priority_<site>_Special`, and `SpecialCpusInUse` / `SpecialCpusPending` in each
  request's series. Before 2026-12-04 the request series count special jobs with main jobs.

Apache (`/etc/httpd/conf.d/gwmsmon-mcp.conf`, server-managed): `Listen 8443`, a TLS
VirtualHost with the Let's Encrypt certificate that denies everything but `/mcp`. Its
`ProxyPass` is inside `<Location /mcp>`, because a server-wide `ProxyPass` (the `ProxyPass /` to
the web application in `gwmsmon.conf`) is matched before a VirtualHost's own.

Firewall: the VM's nftables rules come from Puppet (hostgroup `vocms/gwmsmon`, class
`hg_vocms::gwmsmon::firewall` in `it-puppet-hostgroup-vocms`), which opens 80, 443 and, for the
MCP server, 8443 (`nftables::rule{'default_in-mcp'}`); 22 comes from the base configuration.
Ports opened by hand with `nft` are lost at the next Puppet change to the rules or a reboot.

```bash
curl -s -H 'Content-Type: application/json' \
  -d '{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"overview","arguments":{"view":"pool"}}}' \
  https://cms-gwmsmon.cern.ch:8443/mcp
# from outside CERN this must time out
```

## Why Idle (gwmsmon-why-idle)

`src/gwmsmon/why_idle.py`, run every 30 minutes by `gwmsmon-why-idle.timer` (a oneshot service,
apart from the collector: nothing here needs to be live). For each configuration of the idle
main jobs of each request at or above 85000, it reads one idle job's ad from its schedd and
matches it against the slots: first by attributes (site, cores, memory, disk, wall time before
the pilot's `GLIDEIN_ToDie`, retirement, draining), which also says what rules slots out; then
the slots that pass by HTCondor's own matching (the job's `Requirements` and the pilot's
`START`, with the bindings' ClassAd library), which makes the counts exact. The same checks
on the pilots, each by its largest slot (partitionable or static; CMS pilots also carry
1-core static I/O slots, `SlotTypeID == 3`, only for jobs with `RequestIOslots`, which are not
counted as pilots), by their total cores, memory and disk say what rules a pilot out whatever
runs on it; slots busy with jobs of another size are no restriction. Writes
`prodview/why_idle.json`; the MCP's `request` tool adds it as `why_idle`, with the production
cores running at the sites that fit by priority against the request's.

What the matching is (checked 2026-12-05, spec G4): WMAgent jobs' `Requirements` test only
architecture, OS, disk, memory, cores and file transfer; the site, the wall time against
`GLIDEIN_ToDie`, draining, and the exact core count of dynamic slots are in the pilots' `START`.
The attribute checks alone missed no slot that HTCondor matches over 203,574 slots, and
overcounted only at pilots reserved to a group.

Load on the pool, kept low:
- Slots from the collectors in `negotiator_collectors` (`vocms4100`, the global pool's CERN
  instance, and `vocms0824`, the CERN pool), only at the sites the jobs ask for, in batches
  of 8 sites. HEPCloud's collector (`cmst1mgr2.fnal.gov:9620`: NERSC, TACC, PSC, SDSC, ...)
  does not answer from vocms860: those sites show as `sites_not_visible` when production runs
  there.
- The pilots' `START` (1.1 kB each, a dozen distinct) is cached per slot in
  `/var/lib/gwmsmon-why-idle/why_idle_cache.json` and read only for pilots started since the last run,
  all of them once a day. `Requirements` and `WithinResourceLimits` are read per slot: a few
  dynamic slots differ from their partitionable slot.
- One job per configuration (at most 100 a run, the most idle first), from its schedds,
  located in `pool` and the negotiator collectors as the collector does. The lookups run in 4
  worker processes, one task per schedd, with a 300 s deadline: a schedd that fails is not
  asked again in the run (its configurations go to their next schedd), and workers stuck on
  one that never answers are killed (the bindings set no timeouts). Requests it could not read
  are listed with why in `why_idle.json` (`skipped`), which the MCP's `not_analysed` gives.
- Pilots the `START` cache misses are read by name in the same run (at most 2000).
- A run takes about 2.5 minutes, mostly the collector's own pace. Memory about 2.7 GB (logged
  as max RSS; `MemoryMax=4G`), `TimeoutStartSec=20min`.

The reason (`reason` in the MCP's `request` and `list(what="requests", state="waiting")`, and on the pages), for requests
with idle main jobs only, is gwmsmon's reading of these facts by fixed rules (`REASON_RULES`
and `_reason` in `mcp.py`, spec section 5), decided on the slots so that requests sharing
slots read alike, with the rule that decided it and the facts beside it: just submitted,
starting (running cores rising fast), its sites not visible (HEPCloud, the volunteer pool), no
slots at its sites, no pilot fits (attribute checks and HTCondor's matching on the empty pilot),
schedd holds jobs back (schedds with half its idle jobs at a limit), then with free capacity
(counted in jobs of its shape): fair share limited (the tiers' negotiators' own report), others
compete for it (same or higher priority, by their own matching), not matched (free in the
previous run too); then refused by HTCondor's matching, no slot fits now, or fitting slots busy.
Details: what runs at the sites with fitting slots (whole sites), holes of its size rare,
restriction, pilots queued at its sites (FNAL and CERN factories), fair share, sites not
visible. Why-idle facts per configuration (2026-12-07): `free_jobs`, `slots_fit_busy`,
`pilots_refused_by_matching`, `idle_by_schedd`, `accounting_group`; I/O slots are left out for
jobs that ask for none; a job without `MaxWallTimeMins` is checked at 16 hours, as `START` does;
`DynamicSlot` is fetched with the slots.

Also each run (spec M2, M11):
- `what_if` per configuration: the slots and pilots that would fit with less memory (its jobs'
  measured peak and 20%, from `health.json`, and 2,000 MB per core), half the cores (same memory
  per core) or half the wall time, by the attribute checks alone, against the same checks for
  the job as it is.
- `prodview/why_idle_history/<request>.jsonl`: each run's configurations for the request, one
  line per run, kept while it is analysed and 14 days after; `request(include="why_idle")` gives up to 48 points.
- `load` in `why_idle.json`: its own queries (M13). A run is skipped, the last answer kept and
  marked `run_skipped`, when a collector reports dropped queries.
- `prodview/pilots.json`: the pilot inventory of the whole pool (each pilot by its largest slot,
  I/O slots apart): the slots it reads at the jobs' sites, and one more query for the pilots
  elsewhere (`SlotType =!= "Dynamic"`, 15 attributes, about 7,500 ads: 3,700 pilots and as many
  I/O slots; `why_idle_pilots` in the
  load). It feeds the what-if `more_sites` (pilots at sites not in the job's list that could take
  it, and those with the room free now), `site()`, `overview()`, and the global view's page.

```bash
sudo systemctl start gwmsmon-why-idle     # run now
jq '{updated, slots_read, configurations, errors, seconds}' /var/www/prodview/why_idle.json
```

## Pool Load and Trends

What gwmsmon costs the pool (`src/gwmsmon/load.py`, spec M13): every query of a cycle (kind,
collector or schedd, seconds, ads, bytes estimated from a 1% sample of the records as JSON),
written after the history phase to `poolview/query_load.json` with each cycle of the last day,
each collector's own busy signals (its Collector ad: `PendingQueries`, `RecentDroppedQueries`,
`ActiveQueryWorkers`, duty cycle; one small query per collector and cycle) and the schedds at a
95% duty cycle or more. Back-off: a busy schedd's history is not read (at most 6 cycles in a
row; its watermark keeps its place), a collector that dropped queries is not asked for its
unclaimed slots, and the why-idle run is skipped. The MCP's `gwmsmon` tool shows it.

```bash
jq '.last_cycle | {seconds, by_kind, skipped, busy_schedds}' /var/www/poolview/query_load.json
```

What the collector works out from its snapshot each cycle (`src/gwmsmon/trends.py`), with no
query of its own beyond four attributes on the unclaimed-slot query (`Memory`,
`GLIDEIN_ToDie`, `MyCurrentTime`, `SlotTypeID`):
- `prodview/history/5min/<entity>.tsv` (30 days) and `hourly/<entity>.tsv` (5 years): the pool,
  each site, schedd, campaign and priority block, production running and idle cores (sites:
  all categories and free cores too). `history/normals.json`: each site's and schedd's hourly
  value at the same hour of the week, the last 4 weeks. The in-memory series behind the pages
  keep their 3.5 and 30 days.
- `drops.json` (M5): running production cores under 50% of normal and 1000 cores below it (500
  for a request); normal = median at the same hour of the week once two weeks are known, else
  of the last 24 hours (6 for a request).
- `history/request_life.json` and `history/finished_requests.jsonl` (M12): each request's first
  and last cycle in the pool, core-hours, largest running cores, campaign and type, written
  when its jobs all leave the pool; `left_pool.json` (M6) lists those of the last day not back.
- `stuck.json` (M3): idle production jobs whose sites all run nothing, by site list.
- `schedd_queue.json` (2026-12-07): each production schedd's jobs by request, subtask, queue
  keys (`JobPrio`, `PostJobPrio1`, `PostJobPrio2`, read with the jobs) and shape: idle and
  running jobs, the oldest idle job. The MCP gives a schedd's queue in HTCondor's order
  (`schedd(name, include="queue")`) and a request's standing on its schedds (`schedd_queue`):
  facts for agents to compare requests; gwmsmon draws no conclusion from them. The case:
  BTV-00034 at 110000 ran almost nothing on vocms0255 behind BTV-00036's jobs of the same
  priority and number of sites from an older agent task (`PostJobPrio2`).
- `free_cores.json` (M1): unclaimed cores by site (I/O slots apart) and why they stay free
  against the idle production jobs that may run there; a retiring pilot (past
  `GLIDEIN_ToRetire`) takes no new job; `collectors_not_read` when a negotiator collector was
  skipped or failed (the figures are partial then).
- `health.json` (M7, M4): from the job query, which also reads `HoldReason`, `NumJobStarts` and
  `ResidentSetSize_RAW` (exact; `ResidentSetSize` is rounded up by as much as 25%, sent only for
  jobs that have them). Finished jobs' memory and the
  per-subtask completions are saved with the exit-code state, so a restart counts no job twice
  and loses none.

A failure here is logged (`trends failed`) and never stops the cycle.

On the website (2026-12-05, a prototype for the owner's review): the production overview's
Attention tab, request pages' Finish and Job Health sections and what-ifs and history in Why Idle,
site pages' Pilots and Free Cores, the pool view's gwmsmon's Load on the Pool, the global view's
Pilots in the Pool, and `/prodview/campaigns`, `/prodview/releases`, `/prodview/finished`. They
call the MCP's functions, so the pages and the MCP give the same answers.

Production request pages (`/prodview/request/<name>`, 2026-12-07, template `request_prod.html`;
the analysis and global views keep `request.html`): the short name (the PrepID) and the state now
in cores and jobs; the running and idle history with its change over 24 hours (MCP `last_24h`);
why it does not run more: gwmsmon's reason, then the request's own facts (its place in its
schedds' queues from `schedd_queue.json`, free capacity, fair share, pilots), the slot details
folded; when it will finish, at the pace it runs now (the 24-hour pace scaled by the cores running
now against their 24-hour mean, MCP `hours_to_finish_at_running_now`) and the last 24 hours'; how
its jobs finish; sites in two views (now, finished); subtasks, memory, request details and sources
folded. Design: `design/evaluation-request-page.md`, `design/wireframes-request-page.html`.

Global view group pages (`/globalview/group/<group>`, 2026-12-06): all tiers, each tier
(`?tier=T1` or `#acct-T1`) and, when the group runs there, the sites outside the tiers' negotiators
(`?tier=outside`: HEPCloud and the volunteer site, from the running jobs), as tabs of the
Accounting users section (the rest of the page does not change). Each tier's tab says the
group's share there and why its fair share is what it is; no verdict words (1% off and 50%
off are not the same alarm: the numbers say it). Accounting users come from two files:
`globalview/accounting.json` (the negotiators' records per tier: cores used, priority, factor,
`SubmitterLimit` (null when the user did not negotiate) and `SubmitterShare`; and `cycles`, each
tier's negotiator's last 3 cycles from its own ad: time, matches, and
`LastNegotiationCycleSubmittersShareLimit`, the submitters it stopped at their fair-share limit
while they still had idle jobs that fit a free slot) and `globalview/accounting_users.json`
(every vanilla job by its `AccountingGroup`, CRAB or not: jobs and cores running, idle and held,
the idle cores by each tier the job's sites allow, the cores running outside the tiers by site).

A user's status at a tier: **stopped by fair share** (the tier's negotiator named it in its last
cycle), **allowed, no free slot matched** (idle jobs that may run there, not named), **no idle
jobs for the tier**, or no report from that negotiator. On the All tiers tab it marks the tier's
cores cell: a tint, a glyph (■ stopped, □ no slot matched, ? no report) and words hidden for
screen readers, so colour is never alone (design/accessibility-group-page-tier-states.md); the tier
tabs say it in words. **Allowed** per group and tier is the
negotiator's allocation in the last round the group negotiated: any of its users' limit / share.
Limits and "room" are not shown: the published limit is from the first pass of a round only, and
the cores a user gets depend on later passes and rounds (see the page's "How fair share works").
The negotiator ads are read once per collector cycle (one small query per negotiator collector);
CERN's negotiator cycles every ~36 s, so its 3 cycles cover about 2 minutes. A text or blank
cell sorts last in either direction in every sortable table.

## EOS Log Access

Failed job log tarballs are stored on EOS at:
```
/eos/cms/store/logs/prod/recent/PRODUCTION/{workflow}/{task}/{schedd}-{jobid}-{retry}-log.tar.gz
```

EOS is FUSE-mounted at `/eos/cms`. The web application checks file existence to show/hide log links.

### Kerberos Authentication

A Kerberos keytab for a service account with read access to the EOS logs path is required.

| Item | Value |
|------|-------|
| Keytab | `/etc/gwmsmon-eos.keytab` |
| Permissions | `640 root:gwmsmon` |

**Ticket renewal** is handled by a cron job in the gwmsmon user's crontab:
```
0 */12 * * * kinit -kt /etc/gwmsmon-eos.keytab <principal> > /dev/null 2>&1
```

To verify:
```bash
klist
ls /eos/cms/store/logs/prod/recent/PRODUCTION/ 2>&1 | head -3
```

To recreate the keytab:
```bash
cern-get-keytab --service gwmsmon -o /etc/gwmsmon-eos.keytab
sudo chmod 640 /etc/gwmsmon-eos.keytab
sudo chgrp gwmsmon /etc/gwmsmon-eos.keytab
```

## Collector Details

- A cycle starts every 300 s at least (about 100-250 s of work, then it sleeps)
- Records every query it makes and the daemons' busy signals; backs off busy schedds and
  collectors ("Pool Load and Trends")
- Queries all HTCondor schedds in the global pool for live jobs
- Queries schedd history for recently completed jobs (exit codes, efficiency), with a 300 s
  deadline for the whole phase, and the completed jobs still in each queue since the newest
  completion read before (15 minutes of overlap; the whole 7-day window only for a schedd not
  read before). Until 2026-12-07 the window was re-read every cycle: about 101,000 jobs, 19
  million ads a day.
- A query that fails is shown with since when it fails cycle after cycle (pool page, "Not
  answering"; `gwmsmon()` `last_cycle.failed`): its schedd's jobs are in no view meanwhile.
- Flushes time series every cycle (incremental), the exit-code state every 30 min
- Exclusive lock via flock at `/run/gwmsmon-collect/.collector.lock`
- Memory usage: 5-10GB RSS (holds all job data + 7-day exit code history); `MemoryMax=50G`
- Stop (SIGTERM): it stops at the next phase boundary and saves its state, within
  `TimeoutStopSec=420` (the longest phase is the history query's 300 s). Until 2026-12-05 it
  was killed after 30 s on every deploy, mid-write, leaving temp files (41.8 GB of them were
  deleted then).
- EOS log lookups: only a missing file means a missing log; any other error (ticket, mount)
  stops the pass and leaves the records as they were.

## Troubleshooting

### Collector not starting
```bash
sudo journalctl -u gwmsmon-collect -n 50 --no-pager
# Check for lock file issues
ls -la /run/gwmsmon-collect/.collector.lock
```

### No exit code / efficiency data after restart
State is restored from `/var/www/globalview/exit_code_state.pickle` (or, once, from the older
`exit_code_state.json`, which the first pickle save removes). It is saved every 30 min together
with the history watermarks, so a restart re-reads history since the last save and loses nothing.
If missing or corrupt, data rebuilds over 1h (1h window) to 7d (full history).

### Weekly collector restart
The collector exits by itself after a completed cycle once it has run for 7 days (`MAX_UPTIME` in
`collector.py`), after saving time-series and exit-code state; systemd restarts it
(`Restart=always`). A log line "exiting for the scheduled restart" marks it. This is expected.

### Memory diagnostics
tracemalloc is off by default; it slowed the collector several-fold (state.update loop 81s -> 12s
without it, 2026-10-29). To enable per-cycle allocation
snapshots, set `Environment=GWMSMON_TRACEMALLOC=1` in a drop-in for `gwmsmon-collect.service`.

### EOS log links not appearing
```bash
# Check Kerberos ticket
klist
# If expired, renew manually
kinit -kt /etc/gwmsmon-eos.keytab <principal>
# Verify EOS access
ls /eos/cms/store/logs/prod/recent/PRODUCTION/ 2>&1 | head -3
```

### SSO not working
```bash
# Check Apache config
sudo httpd -t
# Check OIDC debug logs
sudo tail -50 /var/log/httpd/error_log | grep auth_openidc
# Verify mod_auth_openidc is loaded
sudo httpd -M | grep openidc
```

### Apache changes
After modifying `/etc/httpd/conf.d/` files:
```bash
sudo httpd -t            # test config
sudo systemctl restart httpd
```
Note: Apache configuration files (`gwmsmon.conf`, `oidc-gwmsmon.conf`, `ssl.conf`) are managed directly on the server, not deployed from the repo.
