# gwmsmon — Testing Guide

## Quick start

```bash
pip install -e ".[test]"   # one-time
pytest                     # ~2s, 59 tests
ruff check tests           # lint, ~1s
```

Tests live in `tests/`. They run on any Python ≥3.9 without HTCondor
installed — `tests/conftest.py` installs an in-process stub for the
`classad` module so imports work.

## Layers

| Layer | File | What it covers |
|---|---|---|
| Unit | `tests/test_convert.py` | `classad_to_python`, `convert_ad`: scalar fast path, ExprTree eval, list/dict recursion, projection filtering. |
| Unit | `tests/test_exitcodes.py` | `describe()` + signal table. |
| Unit | `tests/test_status_history.py` | Multi-tier binning, flush, prune, restore round-trip. |
| Integration | `tests/test_state_aggregate.py` | Feeds synthetic job dicts through `State.update` + `State.flush_snapshot`, asserts shape of every view's snapshot, tool detection (Kraken, CRAB), atomic JSON write, missing-basedir tolerance. |
| Smoke | `tests/test_web_smoke.py` | Flask test client GETs every overview/sites/status route against a tmpdir snapshot; checks 200 + security headers. |
| Integration | `tests/test_mcp.py` | MCP server: protocol (initialize, tools/list, errors) and each tool against a tmpdir snapshot from `State`; special jobs apart in the collector's files. |
| Integration | `tests/test_mcp_entities.py` | The MCP's entity tools (overview, request, site, schedd, user, list, history, gwmsmon) over all five views, from a snapshot with production and CRAB jobs, schedd health, factory pilots and finished jobs. |
| Integration | `tests/test_web_new_sections.py` | The website's sections for the newer figures: the overview's Attention tab, request pages' finish and job health, site pages' pilots and free cores, the pool view's load, the global view's pilots, the campaigns, releases and finished pages. |
| Static | `tests/test_units.py` | The services' systemd sandbox: read-only system, nothing writable under the account's home, SSH keys and the EOS keytab inaccessible. |
| Unit | `tests/test_why_idle.py` | Why-idle job: configurations of idle main jobs from the collector's files, the attribute checks against slots, counting with HTCondor's verdict given as a callable (no bindings in tests), each pilot counted once by its largest slot, what-ifs, per-request history, START cache compaction. |
| Unit | `tests/test_load.py` | What gwmsmon asks of the pool (M13): query records, the day of cycles in `query_load.json`, busy schedds' history skipped with their watermark kept. |
| Unit | `tests/test_jobs_health.py` | Held jobs, restarts and memory used against asked per request (M7, M4), peaks across a restart, `workflow`'s `jobs_health` and `finish`. |
| Unit | `tests/test_review_fixes.py` | Fixes from the independent review (2026-12-06): CRAB schedd names, list answers' data time, stuck work's priority, hourly means over every cycle, drops of vanished schedds, metadata from the first step's main jobs, one finished record per request, lifetime efficiency kept while completions continue. |
| Unit | `tests/test_trends.py` | The collector's trends (spec section 6): free cores and why, stuck work, history files and hourly normals, drops, requests that left the pool; the MCP tools that read them. |
| Static | `tests/test_projection.py` | AST scan: every field in `JOB_PROJECTION` (in `query.py`) must be read in `state.py`. Catches the failure mode "we fetch a field nobody uses" or "we use a field nobody fetches". |

## Pre-deploy validation

`./deploy.sh --restart` runs a fast post-restart health check —
every overview route + `/status` must return 200, otherwise the
deploy exits non-zero. That's the default; nothing else is gated on
deploy time so iteration stays fast (~10–15 s including stop/start).

For changes to the data pipeline (query/state/convert) where you
want a real-pool smoke run before flipping services, add `--canary`:

```bash
./deploy.sh --restart --canary
```

This runs `gwmsmon-collect --check` (no lock, no flushes — safe
alongside the live collector) on the new code BEFORE stopping
services. If it fails, services are left running on the old code.
Adds ~100 s to the deploy.

## CI

`.github/workflows/ci.yml` runs `ruff check tests` and `pytest` on
every push and PR to `main`, in an AlmaLinux 9 container with its own
Python 3.9, as on the production VM.

## Adding a test

- Tests must run without HTCondor. If you need a `classad.ExprTree`
  or `classad.Value`, the stub in `tests/conftest.py` mimics enough
  surface for the conversion code path. Extend it rather than
  importing the real binding.
- Use `tmp_path` (pytest fixture) for any disk I/O — never write
  outside of a tmpdir.
- For tests that touch wall-clock-sensitive code (`status_history`),
  use the `freeze_time` fixture in `tests/test_status_history.py` as
  a template.

## When to add what

| You changed… | Add to… |
|---|---|
| `JOB_PROJECTION` (added/removed a field) | `test_projection.py` will fail automatically if state.py doesn't read the new field. If trimming, also update `test_state_aggregate.py` if any test relied on the field. |
| `convert_ad` / `classad_to_python` | `test_convert.py` — every type branch must have a case. |
| `state.update` aggregation logic | `test_state_aggregate.py` — add a synthetic job covering the new code path. |
| `State.flush_snapshot` / new JSON file | `test_state_aggregate.py` — assert the new file is written. Also add a `_load_json` site in `test_web_smoke.py` if a route reads it. |
| New Flask route | `test_web_smoke.py` — at minimum a 200-status assertion against a tmpdir snapshot. |
| New persistent state in `State.__init__` | If it must survive restart, add a round-trip test mirroring `test_status_history.py::test_restore_round_trip`. |

## Not covered

- HTCondor binding behavior (real schedd queries, GIL release, fork
  safety). The canary in `deploy.sh` is the only check; relies on the
  real pool.
- ProcessPoolExecutor worker crashes / `BrokenProcessPool` recovery.
- Long-running RSS growth.
- Apache / mod_auth_openidc / SSL termination — out of process scope.
- `graphs.py` / `log_analyzer.py` — uncovered.

If you hit a regression in any of these, write a regression test
where it makes sense and document the gap if it doesn't.
