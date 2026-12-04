# gwmsmon — Operations Guide

## Services

| Service | Description | Port |
|---------|-------------|------|
| gwmsmon-collect | HTCondor pool data collector | — |
| gwmsmon-web | Flask web application | 5000 (localhost) |
| gwmsmon-mcp | MCP server, at `:8443/mcp` (CERN only) | 5001 (localhost) |
| httpd | Apache reverse proxy + SSO | 80, 443 |

```bash
sudo systemctl status gwmsmon-collect gwmsmon-web gwmsmon-mcp httpd
sudo journalctl -u gwmsmon-collect -f   # collector logs
sudo journalctl -u gwmsmon-web -f       # web logs
sudo journalctl -u gwmsmon-mcp -f       # MCP server logs, one line per tool call
```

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
| `/var/lib/gwmsmon/` | Working directory, collector lock file |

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
| `gwmsmon.conf` | Reverse proxy, static file aliases, SSO Location directive |
| `gwmsmon-mcp.conf` | Port 8443: TLS VirtualHost for the MCP server only, no SSO |
| `oidc-gwmsmon.conf` | OIDC provider config (contains client secret, chmod 640) |
| `ssl.conf` | TLS VirtualHost (port 443), Let's Encrypt certificate |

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
does not serve `/mcp`. It reads prodview's files, keeps nothing and writes nothing. Its tools
are for the Ops Console and for people in P&R and Computing Operations (`spec-gwmsmon-mcp.md`).

| Tool | Answers |
|------|---------|
| `held_back(min_priority=110000, max_running_share=0.05, min_hours=0, limit=30)` | High-priority requests with idle jobs and little running: since when, their sites, the lower-priority cores running there |
| `workflow(name, hours=24)` | One request: subtasks, sites, job configurations, history |
| `site(site)` | One site: running cores by priority and category, the requests that run or wait there |
| `pool(hours=24)` | Production as a whole: now, by priority, averages, history |

Main (processing) jobs and special jobs (Merge, Cleanup, LogCollect, `JobPrio` of 10,000,000
and more) are kept apart throughout. The transport is MCP's Streamable HTTP, stateless, JSON
answers only (GET gives 405). It is written out in the module because the MCP Python SDK needs
Python 3.10 and RHEL9 runs 3.9.

What the collector writes for it (since 2026-12-04):
- `prodview/site_priorities.json`: running cores at each site, special jobs and main jobs by
  request priority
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
  -d '{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"pool","arguments":{"hours":1}}}' \
  https://cms-gwmsmon.cern.ch:8443/mcp
# from outside CERN this must time out
```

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

- Cycles every ~60s (plus query time, typically 3-4min total)
- Queries all HTCondor schedds in the global pool for live jobs
- Queries schedd history for recently completed jobs (exit codes, efficiency)
- Flushes time-series and state every 5 cycles (~20min)
- Exclusive lock via flock at `/var/lib/gwmsmon/.collector.lock`
- Memory usage: 5-10GB RSS (holds all job data + 7-day exit code history)
- Memory limit: 20GB (systemd MemoryMax)

## Troubleshooting

### Collector not starting
```bash
sudo journalctl -u gwmsmon-collect -n 50 --no-pager
# Check for lock file issues
ls -la /var/lib/gwmsmon/.collector.lock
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
