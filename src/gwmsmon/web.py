"""Flask web application for gwmsmon.

Serves pre-computed JSON data and renders HTML overview pages
with Jinja2 templates. Graphs are generated on-demand with
Matplotlib.
"""

import argparse
import json
import logging
import os
import re
import time

from flask import (Flask, abort, render_template, redirect, request,
                   send_from_directory, url_for)

from gwmsmon import config
from gwmsmon import mcp as tools
from gwmsmon.exitcodes import describe as _describe_exit_code
from gwmsmon.state import (EXIT_CODE_STATE_FILE, _prio_block, eos_log_dir,
                           zero_live_counts)

log = logging.getLogger(__name__)


def _safe_path(basedir, untrusted):
    """Resolve untrusted path and verify it stays within basedir.

    Returns the resolved path, or calls abort(404) on traversal.
    """
    resolved = os.path.realpath(os.path.join(basedir, untrusted))
    if not resolved.startswith(os.path.realpath(basedir) + os.sep) and \
       resolved != os.path.realpath(basedir):
        abort(404)
    return resolved

# HTCondor HoldReasonCode → human label. Used by the per-schedd
# Service Jobs panel to annotate held-job hold counts. Codes per the
# HTCondor docs (https://htcondor.readthedocs.io/) — leaving unknown
# codes as "unknown" rather than guessing.
_HOLD_REASON_NAMES = {
    1: "user request",
    3: "job policy expression",
    4: "exec failure",
    5: "unable to init job",
    6: "transient error",
    7: "stdout/stderr open failed",
    8: "input file transfer failed",
    9: "output file transfer failed",
    10: "execution exceeded limits",
    11: "exit code policy",
    12: "starter exception",
    13: "non-job resource limit",
    14: "memory exceeded",
    16: "system",
    17: "image-size limit",
    21: "submission ban",
    22: "input/output sandbox",
    26: "schedd activation",
    32: "post-script failed",
}

# View registry — all views share the same page structure,
# differing only in data and display options.
VIEWS = {
    "prodview": {
        "title": "Production",
        "entity_label": "Request",
        "show_priorities": True,
    },
    "analysisview": {
        "title": "Analysis",
        "entity_label": "User",
    },
    "globalview": {
        "title": "Global",
        "entity_label": "User",
        "show_pilots": True,
    },
    "poolview": {
        "title": "Pool",
        "entity_label": "Scheduler",
        "overview_only": True,
    },
    "factoryview": {
        "title": "Factory",
        "entity_label": "Entry",
        "overview_only": True,
    },
}


_REQUEST_SHORT_RE = re.compile(r"^(?:.*?_task_)?(.+?)(?:__v\d+_T_\d+_\d+_\d+)?$")


def request_short(name):
    """A request's short name: cmsunified_task_X__v1_T_261130_203245_9477
    is X (its PrepID), the name people use."""
    m = _REQUEST_SHORT_RE.match(name or "")
    return m.group(1) if m else name


def _load_json(basedir, filename):
    """Load a JSON file from basedir. Returns empty dict on error."""
    path = os.path.join(basedir, filename)
    try:
        with open(path) as f:
            return json.load(f)
    except (OSError, json.JSONDecodeError):
        return {}


# Window filter for exit-code pages: ?hours=N. Only the windows the
# collector pre-aggregates are available (see EXIT_CODE_WINDOWS), so an
# arbitrary N snaps up to the smallest window that covers it. The page
# always renders the label it actually used.
WINDOW_HOURS = [(3, "3h"), (24, "24h"), (168, "7d")]
WINDOW_LABEL_HOURS = {label: hours for hours, label in WINDOW_HOURS}


def _resolve_window(hours):
    """Map a requested hour count to a supported window label."""
    if not hours or hours <= 0:
        return "7d"
    for h, label in WINDOW_HOURS:
        if hours <= h:
            return label
    return "7d"


def _freshness(updated):
    """Return human-readable age string from a timestamp."""
    if not updated:
        return "unknown"
    age = time.time() - updated
    if age < 60:
        return "{}s ago".format(int(age))
    if age < 3600:
        return "{}m ago".format(int(age / 60))
    if age < 86400:
        return "{}h ago".format(int(age / 3600))
    return "{}d ago".format(int(age / 86400))


def _format_number(n):
    """Format a number with thousand separators."""
    if n is None:
        return "0"
    if isinstance(n, str):
        return n
    if isinstance(n, float):
        return "{:,.1f}".format(n)
    return "{:,}".format(n)


# The group page (globalview)
GROUP_TIERS = ["CERN", "T1", "US_T2", "nonUS_T2_T3"]
def _and(names):
    names = list(names)
    if len(names) < 2:
        return "".join(names)
    return ", ".join(names[:-1]) + " and " + names[-1]


def _wants_more(group):
    return group.get("Requested", 0) > group.get("EffectiveQuota", 0)


def _share_reason(tier_groups, name):
    """Why a group's fair share at a tier is what it is: the groups that
    ask for no more than their quotas leave the rest to those that want
    more, which share it by quota."""
    if name not in tier_groups:
        return ""
    if not _wants_more(tier_groups[name]):
        return ("{} asks for no more than its quota here, so fair share "
                "does not hold it back.".format(name))

    def quota(k):
        return tier_groups[k].get("ConfigQuota", 0)
    more = sorted((k for k, g in tier_groups.items()
                   if _wants_more(g) and quota(k) > 0), key=lambda k: -quota(k))
    less = sorted(k for k, g in tier_groups.items()
                  if not _wants_more(g) and quota(k) > 0)
    total = sum(quota(k) for k in more)
    if not total:
        return ""
    ask = "{} {} for no more than {} quota{}".format(
        _and(less), "asks" if len(less) == 1 else "ask",
        "its" if len(less) == 1 else "their", "" if len(less) == 1 else "s")
    if len(more) == 1:
        return "{}, so {} may use the rest.".format(ask, name) if less else ""
    if len(more) <= 4:
        split = " by their quotas, " + " to ".join(
            "{:.0f}".format(quota(k) / total * 100) for k in more)
    else:
        split = " by their quotas, {:.1f}% to {}".format(
            quota(name) / total * 100, name)
    if less:
        return "{}, so {} share the rest{}.".format(ask, _and(more), split)
    return "Every group here wants more than its quota, so they share the tier{}.".format(
        split)


# An accounting user's status at a tier, from its idle jobs and the tier's
# negotiator's last cycle
TIER_STATUS = {
    "fair_share": "Stopped by fair share",
    "no_match": "Allowed, no free slot matched",
    "none": "No idle jobs for {tier}",
    "unknown": "No report from the {tier} negotiator",
}


def _share_limited(cycles):
    """{tier: [labels stopped at their fair-share limit, per cycle, newest
    first]}: the negotiators name submitters label@domain."""
    return {tier: [{x.split("@", 1)[0] for x in c.get("share_limited", ())}
                   for c in v.get("cycles", ())]
            for tier, v in cycles.items()}


def _group_allocation(name, acct_users):
    """{tier: the cores the tier's negotiator allowed the group in the last
    round it negotiated}: any of its users' limit / share (one value for
    all of them, matchmaker.cpp: SubmitterLimit = share x the group's
    cores for the round); None when none of its users has a share."""
    out = {}
    for tier in GROUP_TIERS:
        seen = {}
        for u in acct_users.get(tier, []):
            share, limit = u.get("SubmitterShare"), u.get("SubmitterLimit")
            if u.get("group") == name and share and limit is not None:
                v = int(round(limit / share))
                seen[v] = seen.get(v, 0) + 1
        out[tier] = max(seen, key=seen.get) if seen else None
    return out


def _group_accounting_users(name, acct_users, acct_jobs, limited):
    """The group's accounting users (the jobs' AccountingGroup, group.user):
    the negotiators' figures per tier, and, from the jobs, the cores
    pending, the tiers its idle jobs may run at and the cores running
    outside the tiers. At each tier its status: stopped by fair share (the
    tier's negotiator named it in its last cycle), allowed but no free slot
    matched (idle jobs that may run there, not named), or no idle jobs
    for the tier."""
    prefix = name + "."
    people = {}

    def person(label):
        return people.setdefault(label, {
            "label": label,
            "user": label[len(prefix):] if label.startswith(prefix) else label,
            "tiers": {}, "pending": 0, "idle_tiers": {}, "outside": {},
            "running": 0, "idle": 0, "held": 0})
    for tier in GROUP_TIERS:
        for u in acct_users.get(tier, []):
            if u.get("group") != name:
                continue
            person(u.get("name", "").split("@", 1)[0])["tiers"][tier] = {
                "used": int(u.get("WeightedResourcesUsed", 0)),
                "priority": u.get("Priority"),
            }
    for label, j in acct_jobs.items():
        if label.split(".")[0] != name:
            continue
        p = person(label)
        p["pending"] = j.get("CpusPending", 0)
        p["idle_tiers"] = j.get("idle_by_tier", {})
        p["outside"] = j.get("outside", {})
        p["running"] = j.get("Running", 0)
        p["idle"] = j.get("MatchingIdle", 0)
        p["held"] = j.get("Held", 0)
    for p in people.values():
        p["outside_used"] = sum(p["outside"].values())
        p["used"] = (sum(r["used"] for r in p["tiers"].values())
                     + p["outside_used"])
        p["status"], p["stopped"] = {}, {}
        for tier in GROUP_TIERS:
            cycles = limited.get(tier, [])
            p["stopped"][tier] = sum(p["label"] in c for c in cycles)
            if not p["idle_tiers"].get(tier):
                p["status"][tier] = "none"
            elif not cycles:
                p["status"][tier] = "unknown"
            elif p["label"] in cycles[0]:
                p["status"][tier] = "fair_share"
            else:
                p["status"][tier] = "no_match"
    return sorted(people.values(), key=lambda p: (-p["used"], p["user"]))


def _annotate_exit_codes(exit_codes):
    """Add descriptions to exit code dicts.

    Transforms each {"code": count} dict (top-level and per-window)
    into a list of {"code": str, "count": int, "desc": str} sorted
    by count desc. Stored under "annotated" alongside the original
    "codes" so templates can pick whichever window they want.
    """
    if not exit_codes:
        return exit_codes

    def _annotate(codes_dict):
        out = [{"code": c, "count": n,
                "desc": _describe_exit_code(c)}
               for c, n in codes_dict.items()]
        out.sort(key=lambda x: -x["count"])
        return out

    if "codes" in exit_codes:
        exit_codes["annotated"] = _annotate(exit_codes["codes"])
    for wlabel, w in (exit_codes.get("windows") or {}).items():
        if isinstance(w, dict) and "codes" in w:
            w["annotated"] = _annotate(w["codes"])
    return exit_codes


def create_app(config_path="/etc/gwmsmon.conf"):
    app = Flask(
        __name__,
        template_folder=os.path.join(os.path.dirname(__file__), "templates"),
        static_folder=os.path.join(os.path.dirname(__file__), "static"),
    )
    cfg = config.load(config_path)
    app.config["gwmsmon_cfg"] = cfg

    app.jinja_env.filters["fmt"] = _format_number
    app.jinja_env.filters["request_short"] = request_short
    app.jinja_env.filters["utc"] = lambda t: time.strftime(
        "%Y-%m-%d %H:%M UTC" if time.time() - t > 86400 else "%H:%M UTC",
        time.gmtime(t))
    app.jinja_env.globals["views"] = VIEWS
    app.jinja_env.globals["reason_titles"] = tools.REASON_TITLES

    # The MCP's tools over prodview, for the why-idle sections on the
    # overview, request and site pages: what the MCP answers, shown.
    prod_tools = tools.Files(
        cfg.get("prodview", "basedir"),
        {v: cfg.get(v, "basedir") for v in tools.VIEW_DIRS.values()
         if v != "prodview"})

    def _tool(fn, *args, **kwargs):
        try:
            return fn(prod_tools, "", *args, **kwargs)
        except tools.ToolError:
            return None
        except Exception:
            log.exception("%s failed", fn.__name__)
            return None

    @app.after_request
    def _security_headers(resp):
        resp.headers.setdefault("X-Content-Type-Options", "nosniff")
        resp.headers.setdefault("X-Frame-Options", "DENY")
        resp.headers.setdefault("Referrer-Policy", "same-origin")
        resp.headers.setdefault(
            "Content-Security-Policy",
            "default-src 'self'; "
            "script-src 'self' 'unsafe-inline' https://cdn.jsdelivr.net; "
            "style-src 'self' 'unsafe-inline' https://cdn.jsdelivr.net; "
            "img-src 'self' data:; "
            "frame-ancestors 'none'"
        )
        return resp

    # --- Routes ---

    @app.route("/status")
    def status():
        basedir = cfg.get("prodview", "basedir")
        status_data = _load_json(basedir, "service_status.json")
        updated = status_data.get("updated", 0)
        state_path = os.path.join(
            cfg.get("globalview", "basedir"), EXIT_CODE_STATE_FILE)
        state_size = 0
        try:
            state_size = os.path.getsize(state_path)
        except OSError:
            pass
        return render_template(
            "status.html",
            view="prodview",
            view_cfg=VIEWS["prodview"],
            status=status_data,
            state_size_mb=round(state_size / 1024 / 1024, 1),
            updated=updated,
            freshness=_freshness(updated),
            updated_ts=updated,
        )

    @app.route("/status/history.json")
    def status_history():
        basedir = cfg.get("prodview", "basedir")
        data = _load_json(basedir, "status_history.json")
        from flask import jsonify
        resp = jsonify(data)
        resp.headers["Cache-Control"] = "max-age=60, public"
        return resp

    @app.route("/<view>/sites")
    def site_monitor(view):
        if view not in VIEWS or VIEWS[view].get("overview_only"):
            abort(404)
        basedir = cfg.get(view, "basedir")
        site_summary = _load_json(basedir, "site_summary.json")
        sites = site_summary.get("sites") or site_summary
        # Remove non-site keys
        site_names = sorted(
            [s for s in sites if not s.startswith("_")
             and isinstance(sites[s], dict)],
            key=lambda s: -sites[s].get("CpusInUse", 0))
        summary = _load_json(basedir, "summary.json")
        updated = summary.get("updated", 0)
        return render_template(
            "site_monitor.html",
            view=view,
            view_cfg=VIEWS[view],
            site_names=site_names,
            updated=updated,
            freshness=_freshness(updated),
            updated_ts=updated,
        )

    @app.route("/")
    def index():
        return redirect(url_for("overview", view="prodview"))

    @app.route("/<view>/")
    def overview(view):
        if view not in VIEWS:
            abort(404)

        if view == "poolview":
            return _poolview_overview(cfg, _tool(tools.gwmsmon_load))
        if view == "factoryview":
            return _factoryview_overview(cfg)

        view_cfg = VIEWS[view]
        basedir = cfg.get(view, "basedir")

        summary = _load_json(basedir, "summary.json")
        totals_data = _load_json(basedir, "totals.json")
        site_summary = _load_json(basedir, "site_summary.json")
        exit_codes = _annotate_exit_codes(
            _load_json(basedir, "exit_codes.json"))
        site_exit_codes = _load_json(basedir,
                                     "site_exit_codes.json").get("sites", {})
        wf_completion = _load_json(basedir,
                                   "wf_completion.json").get("workflows", {})

        # Sort workflows by running desc, then idle desc
        workflows = totals_data.get("workflows", {})

        # For analysisview, group by user (part before first '/')
        if view == "analysisview":
            # Per-user 7d CPU efficiency from the (user-keyed) completion
            # cross-reference: Σcpu7d / Σwall7d over the user's sites.
            # Indices 8,9 are cpu7d, wall_cpus7d (see completion_xref).
            user_xref = _load_json(basedir, "completion_cross_reference.json")
            users = {}
            for wf_name, subtasks in workflows.items():
                user = wf_name.split("/", 1)[0]
                if user not in users:
                    users[user] = {"Running": 0, "MatchingIdle": 0,
                                   "CpusInUse": 0, "CpusPending": 0}
                for st_data in subtasks.values():
                    for k in ("Running", "MatchingIdle",
                              "CpusInUse", "CpusPending"):
                        users[user][k] += st_data.get(k, 0)
            for user, u in users.items():
                cpu7d = wall7d = 0
                for site_vals in (user_xref.get(user) or {}).values():
                    if len(site_vals) >= 10:
                        cpu7d += site_vals[8]
                        wall7d += site_vals[9]
                u["CPUEff7d"] = round(cpu7d / wall7d, 4) if wall7d else None
            sorted_wf = sorted(
                users.items(),
                key=lambda x: (-x[1]["Running"], -x[1]["MatchingIdle"]),
            )
            entity_url_prefix = "user"
        elif view == "globalview":
            # Expand into (user, group) rows from _group_stats
            rows = []
            for user, data in workflows.items():
                group_stats = data.get("_group_stats", {})
                if group_stats:
                    for group, stats in group_stats.items():
                        if not any(stats.get(k, 0)
                                   for k in ("Running", "MatchingIdle")):
                            continue
                        row = dict(stats)
                        row["_group"] = group
                        rows.append((user, row))
                else:
                    row = {"Running": 0, "MatchingIdle": 0,
                           "CpusInUse": 0, "CpusPending": 0, "_group": ""}
                    for st, st_data in data.items():
                        if st.startswith("_") or not isinstance(st_data, dict):
                            continue
                        for k in ("Running", "MatchingIdle",
                                  "CpusInUse", "CpusPending"):
                            row[k] += st_data.get(k, 0)
                    if row["Running"] or row["MatchingIdle"]:
                        rows.append((user, row))
            sorted_wf = sorted(
                rows,
                key=lambda x: (-x[1].get("CpusInUse", 0),
                               -x[1].get("MatchingIdle", 0)),
            )
            entity_url_prefix = "request"
        else:
            sorted_wf = sorted(
                workflows.items(),
                key=lambda x: (
                    -_subtask_total(x[1], "Running"),
                    -_subtask_total(x[1], "MatchingIdle"),
                ),
            )
            entity_url_prefix = "request"

        # Sort sites by running desc
        sites = site_summary.get("sites") or site_summary
        sorted_sites = sorted(
            sites.items(),
            key=lambda x: -x[1].get("Running", 0),
        )

        updated = summary.get("updated", 0)

        priorities = summary.get("priorities", {}) if view == "prodview" else {}
        idle_hp = _idle_high_priority(request.args.get(
            "wprio", default=85000, type=int)) if view == "prodview" else None
        # what needs attention, free cores, pilots (spec section 6)
        attention = free = None
        if view == "prodview":
            attention = _tool(tools.signals)
            free = _tool(tools.free_cores)
        pilot_inv = (_load_json(cfg.get("prodview", "basedir"), "pilots.json")
                     if view in ("prodview", "globalview") else {})

        fairshare = {}
        fairshare_totals = {"Running": 0, "CpusInUse": 0}
        if view == "globalview":
            fairshare = _load_json(basedir, "fairshare.json").get(
                "categories", {})
            fairshare_totals = {
                "Running": sum(d.get("Running", 0)
                               for d in fairshare.values()),
                "CpusInUse": sum(d.get("CpusInUse", 0)
                                 for d in fairshare.values()),
            }

        # Window filter for the Workflows/Sites tables. Falls back to
        # "7d" when the collector hasn't written per-window data yet.
        window = _resolve_window(request.args.get("hours", type=int))
        averages = summary.get("averages", {})
        if not averages:
            averages = {"7d": summary.get("averages_7d", {})}

        return render_template(
            "overview.html",
            view=view,
            view_cfg=view_cfg,
            totals=summary.get("totals", {}),
            averages_7d=summary.get("averages_7d", {}),
            averages=averages,
            window=window,
            window_hours=WINDOW_LABEL_HOURS,
            workflows=sorted_wf,
            sites=sorted_sites,
            exit_codes=exit_codes,
            site_exit_codes=site_exit_codes,
            wf_completion=wf_completion,
            schedds=summary.get("schedds", {}),
            priorities=priorities,
            idle_hp=idle_hp,
            attention=attention,
            free=free,
            pilot_inv=pilot_inv,
            hpidle_details=request.cookies.get("hpidle_details") != "0",
            fairshare=fairshare,
            fairshare_totals=fairshare_totals,
            updated=updated,
            freshness=_freshness(updated),
            updated_ts=updated,
            entity_url_prefix=entity_url_prefix,
        )

    def _idle_high_priority(min_priority):
        """Requests at or above min_priority with idle main jobs, for the
        overview's high-priority idle tab: the MCP's waiting with any running
        share (since when idle, and the reason), marked where waiting (5%
        or less running, since when)."""
        idle = _tool(tools.waiting, min_priority=min_priority,
                     max_running_share=1.0, limit=2000)
        if idle is None:
            return None
        waiting = {r["request"]: r for r in (_tool(
            tools.waiting, min_priority=min_priority, limit=2000)
            or {}).get("requests", [])}
        rows = []
        for r in idle["requests"]:
            run, idle_c = r["running_cores"], r["idle_cores"]
            row = dict(r, running_share=(run / (run + idle_c)
                                         if run + idle_c else 0))
            w = waiting.get(r["request"])
            if w:
                row["waiting_hours_5pct"] = w["waiting_hours"]
            rows.append(row)
        return {"rows": rows, "min_priority": min_priority,
                "n_requests": idle["waiting_requests"],
                "why_age": idle.get("why_idle_age_seconds"),
                "idle_cores": idle["waiting_idle_cores"],
                "production": idle["production"],
                "by_reason": idle.get("by_reason", {}),
                "n_waiting": len(waiting),
                "data_as_of": idle.get("data_as_of")}

    @app.route("/globalview/group/<name>")
    def group_detail(name):
        """An accounting group: its share and fair share at each tier, and
        its accounting users, by tab: all tiers, each tier, and the sites
        outside the tiers' negotiators when it runs there (?tier= or
        #acct-<tier> opens one)."""
        basedir = cfg.get("globalview", "basedir")
        totals_data = _load_json(basedir, "totals.json")
        fairshare = _load_json(basedir, "fairshare.json").get(
            "categories", {})
        accounting = _load_json(basedir, "accounting.json")
        acct_jobs = _load_json(basedir, "accounting_users.json").get(
            "users", {})

        if name not in fairshare:
            abort(404)

        group_totals = fairshare[name]

        # Owners: per-group counts directly from _group_stats (summing all
        # of a user's tasks would lump every crabtw analysis job under
        # "other")
        workflows = totals_data.get("workflows", {})
        owners = []
        for user, data in workflows.items():
            group_stats = data.get("_group_stats") or {}
            if name in group_stats:
                owners.append((user, group_stats[name]))
        owners.sort(key=lambda x: -x[1].get("CpusInUse", 0))

        # Per-tier core usage for THIS group. CMS uses SLOT_WEIGHT=Cpus,
        # so WeightedResourcesUsed and EffectiveQuota are both in cores.
        acct_groups = accounting.get("groups", {})
        acct_users = accounting.get("users", {})
        tier_rows = []
        sum_used = sum_total = 0
        for tier in GROUP_TIERS:
            tier_groups = acct_groups.get(tier, {})
            used = sum(int(u.get("WeightedResourcesUsed", 0))
                       for u in acct_users.get(tier, [])
                       if u.get("group") == name)
            tier_total = sum(g.get("EffectiveQuota", 0)
                             for g in tier_groups.values())
            pct = (used / tier_total * 100) if tier_total else 0
            # Fair share under pure byquota at this tier: the group's
            # ConfigQuota over the sum of the demanding groups' (Requested
            # above EffectiveQuota). Only defined if THIS group is one.
            this_g = tier_groups.get(name, {})
            sum_demanding_cq = sum(
                gi.get("ConfigQuota", 0)
                for gi in tier_groups.values() if _wants_more(gi))
            if this_g and _wants_more(this_g) and sum_demanding_cq > 0:
                expected_pct = (this_g.get("ConfigQuota", 0)
                                / sum_demanding_cq) * 100
                fulfillment = (pct / expected_pct
                               if expected_pct > 0 else None)
            else:
                expected_pct = None
                fulfillment = None
            tier_rows.append({
                "tier": tier,
                "used": used,
                "tier_total": int(round(tier_total)),
                "pct": pct,
                "expected_pct": expected_pct,
                "fulfillment": fulfillment,
                "reason": _share_reason(tier_groups, name),
            })
            sum_used += used
            sum_total += int(round(tier_total))

        cycles = accounting.get("cycles", {})
        people = _group_accounting_users(name, acct_users, acct_jobs,
                                         _share_limited(cycles))
        allocation = _group_allocation(name, acct_users)
        outside = {}
        for p in people:
            for site, cores in p["outside"].items():
                outside[site] = outside.get(site, 0) + cores
        outside_used = sum(outside.values())

        tabs = ["all"] + GROUP_TIERS + (["outside"] if outside_used else [])
        tab = request.args.get("tier", "all")
        if tab not in tabs:
            tab = "all"

        # Each tier's accounting users: a negotiator record there or idle
        # jobs that may run there
        tier_people = {}
        for tier in GROUP_TIERS:
            rows = tier_people[tier] = []
            for p in people:
                rec = p["tiers"].get(tier)
                pending_here = p["idle_tiers"].get(tier, 0)
                if not rec and not pending_here:
                    continue
                rows.append({
                    "user": p["user"],
                    "used": rec["used"] if rec else 0,
                    "pending": pending_here,
                    "status": TIER_STATUS[p["status"][tier]].format(tier=tier),
                    "stopped": p["stopped"][tier],
                    "priority": rec["priority"] if rec else None,
                })
            rows.sort(key=lambda r: (-r["used"], r["user"]))
        # each tier's negotiator's last cycle, and how many it stopped
        last_cycle = {}
        for tier in GROUP_TIERS:
            cs = cycles.get(tier, {}).get("cycles", [])
            if cs:
                labels = {x.split("@", 1)[0] for x in cs[0]["share_limited"]}
                last_cycle[tier] = {
                    "time": cs[0]["time"], "matches": cs[0]["matches"],
                    "count": len(cs),
                    "stopped": len(labels),
                    "stopped_here": sum(p["label"] in labels for p in people),
                }
        # users with idle jobs (anywhere) and no record at a tier: its
        # negotiator still gives each a share, at the lowest priority, but
        # publishes none (their jobs may not even fit its sites)
        unrecorded = {t: [p["user"] for p in people
                          if p["pending"] and t not in p["tiers"]]
                      for t in GROUP_TIERS}

        summary = _load_json(basedir, "summary.json")
        updated = summary.get("updated", 0)

        return render_template(
            "group.html",
            view="globalview",
            view_cfg=VIEWS["globalview"],
            group_name=name,
            group_totals=group_totals,
            tiers=GROUP_TIERS,
            tabs=tabs,
            tab=tab,
            tier_rows=tier_rows,
            tier_total_row={
                "used": sum_used,
                "tier_total": sum_total,
                "pct": (sum_used / sum_total * 100) if sum_total else 0,
            },
            people=people,
            tier_people=tier_people,
            allocation=allocation,
            last_cycle=last_cycle,
            unrecorded=unrecorded,
            outside=sorted(outside.items(), key=lambda x: -x[1]),
            outside_used=outside_used,
            owners=owners,
            updated=updated,
            freshness=_freshness(updated),
            updated_ts=updated,
        )

    @app.route("/globalview/tier/<tier>")
    def tier_detail(tier):
        """Per-tier breakdown: every accounting group with configured
        share, cores currently used, and that group's share of the
        tier's total resources.

        Fulfillment column compares the actual share against the share
        pure byquota would predict — if a group is "demanding" (its
        Requested exceeds EffectiveQuota), its expected share is its
        ConfigQuota divided by the sum of demanding groups' ConfigQuotas.
        Fulfillment < 1 flags an underserved group regardless of cause
        (matchmaking failure, time-throttle, hidden constraint)."""
        basedir = cfg.get("globalview", "basedir")
        accounting = _load_json(basedir, "accounting.json")
        tier_groups = accounting.get("groups", {}).get(tier)
        if tier_groups is None:
            abort(404)
        tier_users = accounting.get("users", {}).get(tier, [])
        used_by_group = {}
        for u in tier_users:
            g = u.get("group", "")
            used_by_group[g] = (used_by_group.get(g, 0)
                                + int(u.get("WeightedResourcesUsed", 0)))
        tier_total = sum(g.get("EffectiveQuota", 0)
                         for g in tier_groups.values())

        # A group is "demanding surplus" if it wants more than its base
        # EffectiveQuota. Those groups split the byquota surplus pool
        # in proportion to their ConfigQuota.
        demanding = {
            gname for gname, ginfo in tier_groups.items()
            if ginfo.get("Requested", 0) > ginfo.get("EffectiveQuota", 0)
        }
        sum_demanding_cq = sum(
            tier_groups[g].get("ConfigQuota", 0) for g in demanding)

        rows = []
        for gname, ginfo in tier_groups.items():
            used = used_by_group.get(gname, 0)
            actual_share = (used / tier_total) if tier_total else 0
            if gname in demanding and sum_demanding_cq > 0:
                expected_share = (ginfo.get("ConfigQuota", 0)
                                  / sum_demanding_cq)
                fulfillment = (actual_share / expected_share
                               if expected_share > 0 else None)
            else:
                expected_share = None
                fulfillment = None
            rows.append({
                "group": gname,
                "ConfigQuota": ginfo.get("ConfigQuota", 0),
                "used": used,
                "pct": actual_share * 100,
                "expected_pct": (expected_share * 100
                                 if expected_share is not None else None),
                "fulfillment": fulfillment,
                "Requested": ginfo.get("Requested", 0),
                "SurplusPolicy": ginfo.get("SurplusPolicy", ""),
            })
        # Groups present in users[] but missing from groups[] (ungrouped
        # users, etc.) — show them so the table accounts for everyone.
        for gname, used in used_by_group.items():
            if gname not in tier_groups and used > 0:
                rows.append({
                    "group": f"(ungrouped: {gname or '<none>'})",
                    "ConfigQuota": None,
                    "used": used,
                    "pct": (used / tier_total * 100) if tier_total else 0,
                    "expected_pct": None,
                    "fulfillment": None,
                    "Requested": None,
                    "SurplusPolicy": "",
                })
        rows.sort(key=lambda r: -r["used"])
        total_used = sum(r["used"] for r in rows)
        # Gap = pool size − Σ cores used by groups. Split it into the
        # measured unclaimed count (real idle slots from condor_status)
        # vs whatever's left (timing skew, ungrouped, etc.).
        gap = int(round(tier_total)) - total_used
        unclaimed_info = accounting.get("unclaimed_by_tier", {}).get(tier)
        if unclaimed_info and gap > 0:
            unclaimed_cores = int(unclaimed_info.get("cores", 0))
            unclaimed_slots = int(unclaimed_info.get("slots", 0))
            # Don't claim more unclaimed than the gap itself — condor_status
            # snapshot may include slots the negotiator doesn't currently
            # account for. Clamp to gap.
            shown_unclaimed = min(unclaimed_cores, gap)
            rows.append({
                "group": (f"(unclaimed slots: {unclaimed_slots:,})"
                          if shown_unclaimed > 0 else
                          "(unclaimed slots)"),
                "ConfigQuota": None,
                "used": shown_unclaimed,
                "pct": ((shown_unclaimed / tier_total * 100)
                        if tier_total else 0),
                "expected_pct": None,
                "fulfillment": None,
                "Requested": None,
                "SurplusPolicy": "",
            })
            other = gap - shown_unclaimed
            if other > 0:
                rows.append({
                    "group": "(other: timing skew, ungrouped, …)",
                    "ConfigQuota": None,
                    "used": other,
                    "pct": (other / tier_total * 100) if tier_total else 0,
                    "expected_pct": None,
                    "fulfillment": None,
                    "Requested": None,
                    "SurplusPolicy": "",
                })
        elif gap > 0:
            # No condor_status data available — fall back to a single
            # (unaccounted) row, honestly labeled.
            rows.append({
                "group": "(unaccounted)",
                "ConfigQuota": None,
                "used": gap,
                "pct": (gap / tier_total * 100) if tier_total else 0,
                "expected_pct": None,
                "fulfillment": None,
                "Requested": None,
                "SurplusPolicy": "",
            })
        summary = _load_json(basedir, "summary.json")
        updated = summary.get("updated", 0)
        return render_template(
            "tier.html",
            view="globalview",
            view_cfg=VIEWS["globalview"],
            tier=tier,
            tier_total=int(round(tier_total)),
            total_used=int(round(total_used)),
            rows=rows,
            updated=updated,
            freshness=_freshness(updated),
            updated_ts=updated,
        )

    @app.route("/<view>/request/<path:name>/subtask/<path:subtask>")
    def subtask_detail(view, name, subtask):
        """Per-subtask detail page with schedd breakdown."""
        if view not in VIEWS or VIEWS[view].get("overview_only"):
            abort(404)
        basedir = cfg.get(view, "basedir")
        req_dir = _safe_path(basedir, name.replace("/", os.sep))
        detail = _load_json(req_dir, "detail.json")
        if not detail:
            abort(404)
        # Subtask keys are full paths like /{request}/{task}
        # Try the URL value as-is, then with /{name}/ prefix
        all_subtasks = detail.get("subtasks", {})
        if name not in _load_json(basedir, "totals.json").get(
                "workflows", {}):
            # Inactive workflow: counts are its last active cycle's
            all_subtasks = zero_live_counts(all_subtasks)
        st_data = all_subtasks.get(subtask)
        if not st_data:
            st_data = all_subtasks.get("/" + name + "/" + subtask)
        if not st_data:
            st_data = all_subtasks.get("/" + subtask)
        if not st_data:
            abort(404)
        debug_info = st_data.get("_debug", {})
        # Per-subtask summary + per-site breakdown directly from
        # detail.json (available in globalview/analysisview where the
        # subtask key holds these alongside _debug).
        st_summary = st_data.get("Summary", {})
        live_sites = {k: v for k, v in st_data.items()
                      if isinstance(v, dict)
                      and not k.startswith("_")
                      and k != "Summary"}

        # Per-subtask completion stats. For globalview the per-task
        # exit_codes.json sits at <basedir>/<name>/<subtask>/exit_codes.json
        # (written by flush_exit_codes for each <owner>/<task> key).
        # Falls back to None if not present (prodview's per-subtask
        # data isn't tracked separately, only per-workflow).
        sub_dir = _safe_path(basedir, os.path.join(
            name.replace("/", os.sep),
            subtask.replace("/", os.sep)))
        exit_codes = _annotate_exit_codes(
            _load_json(sub_dir, "exit_codes.json"))
        site_exit_codes = exit_codes.get("sites", {}) if exit_codes else {}

        # Merge: sites with currently running/idle jobs PLUS sites that
        # appear only in completion stats (recently finished, no live
        # jobs). The latter were previously hidden.
        all_site_names = set(live_sites) | set(site_exit_codes)
        st_sites = [
            (sname, live_sites.get(sname, {}))
            for sname in all_site_names
        ]
        # Sort: live activity first, then by 7d completed desc
        def _site_sort_key(item):
            sname, sdata = item
            sec7 = site_exit_codes.get(sname, {}).get("7d", {})
            return (-sdata.get("Running", 0),
                    -sec7.get("total", 0))
        st_sites.sort(key=_site_sort_key)

        summary = _load_json(basedir, "summary.json")
        updated = summary.get("updated", 0)
        return render_template(
            "subtask.html",
            view=view,
            view_cfg=VIEWS[view],
            name=name,
            subtask=subtask,
            debug_info=debug_info,
            st_summary=st_summary,
            st_sites=st_sites,
            exit_codes=exit_codes,
            site_exit_codes=site_exit_codes,
            updated=updated,
            freshness=_freshness(updated),
            updated_ts=updated,
        )

    @app.route("/<view>/request/<path:name>")
    @app.route("/<view>/<path:name>")
    def request_detail(view, name):
        if view not in VIEWS or VIEWS[view].get("overview_only"):
            abort(404)
        basedir = cfg.get(view, "basedir")

        totals_data = _load_json(basedir, "totals.json")
        workflows = totals_data.get("workflows", {})
        req_dir = _safe_path(basedir, name.replace("/", os.sep))

        detail = _load_json(req_dir, "detail.json")
        if name in workflows:
            subtasks = workflows[name]
        else:
            # Inactive workflow (no jobs in the queue): load it from
            # detail.json, whose counts may still be those of its last
            # active cycle. Live counts are 0.
            if not detail:
                abort(404)
            detail = {"subtasks": zero_live_counts(
                detail.get("subtasks", {})), "sites": {}}
            subtasks = detail["subtasks"]
        exit_codes = _annotate_exit_codes(
            _load_json(req_dir, "exit_codes.json"))
        site_exit_codes = exit_codes.get("sites", {}) if exit_codes else {}

        summary = _load_json(basedir, "summary.json")
        updated = summary.get("updated", 0)

        prio_info = subtasks.get("_priority", {})
        metadata = detail.get("subtasks", {}).get("_metadata", {})
        wf_info = (_tool(tools.workflow, name, hours=1)
                   if view == "prodview" and name in workflows else None)

        # Compute request-level totals from subtasks
        req_totals = {"Running": 0, "MatchingIdle": 0,
                      "CpusInUse": 0, "CpusPending": 0}
        for st_name, st_data in subtasks.items():
            if st_name.startswith("_"):
                continue
            for k in req_totals:
                req_totals[k] += st_data.get(k, 0)

        # Site breakdown: union of live sites (currently running/idle)
        # and sites that only show up in completion stats.
        live_sites = detail.get("sites", {}) or {}
        all_site_names = set(live_sites) | set(site_exit_codes)
        sorted_sites = [(s, live_sites.get(s, {}))
                        for s in all_site_names]
        sorted_sites.sort(
            key=lambda x: (
                -x[1].get("Running", 0),
                -site_exit_codes.get(x[0], {}).get("7d", {}).get("total", 0),
            ),
        )

        if view == "prodview":
            queue = (tools._request_queue(prod_tools, name,
                                          tools._request_schedds(prod_tools,
                                                                 name))
                     if wf_info and (wf_info.get("main_jobs") or {}).get(
                         "idle_jobs") else [])
            chart_range = request.args.get("range", "daily")
            if chart_range not in ("daily", "weekly", "monthly"):
                chart_range = "daily"
            return render_template(
                "request_prod.html",
                view=view,
                view_cfg=VIEWS[view],
                name=name,
                short_name=request_short(name),
                subtasks=subtasks,
                subtask_count=sum(1 for k in subtasks
                                  if not k.startswith("_")),
                main_subtask_count=sum(
                    1 for k, v in subtasks.items() if not k.startswith("_")
                    and isinstance(v, dict) and (v.get("_prio") or 0)
                    < tools.SPECIAL_JOB_PRIO),
                req_totals=req_totals,
                metadata=metadata,
                exit_codes=exit_codes,
                site_exit_codes=site_exit_codes,
                sites=sorted_sites,
                wf_info=wf_info,
                queue=queue,
                chart_range=chart_range,
                updated=updated,
                freshness=_freshness(updated),
                updated_ts=updated,
            )
        return render_template(
            "request.html",
            view=view,
            view_cfg=VIEWS[view],
            name=name,
            subtasks=subtasks,
            subtask_count=sum(1 for k in subtasks if not k.startswith("_")),
            req_totals=req_totals,
            prio_info=prio_info,
            metadata=metadata,
            exit_codes=exit_codes,
            site_exit_codes=site_exit_codes,
            sites=sorted_sites,
            wf_info=wf_info,
            updated=updated,
            freshness=_freshness(updated),
            updated_ts=updated,
        )

    @app.route("/<view>/user/<name>")
    def user_detail(view, name):
        if view != "analysisview":
            abort(404)
        basedir = cfg.get(view, "basedir")

        totals_data = _load_json(basedir, "totals.json")
        workflows = totals_data.get("workflows", {})

        # Filter workflows belonging to this user
        prefix = name + "/"
        user_wf = {k: v for k, v in workflows.items()
                   if k.startswith(prefix) or k == name}
        if not user_wf:
            abort(404)

        # Compute user-level totals
        req_totals = {"Running": 0, "MatchingIdle": 0,
                      "CpusInUse": 0, "CpusPending": 0}
        for subtasks in user_wf.values():
            for st_data in subtasks.values():
                for k in req_totals:
                    req_totals[k] += st_data.get(k, 0)

        summary = _load_json(basedir, "summary.json")
        updated = summary.get("updated", 0)

        return render_template(
            "user.html",
            view=view,
            view_cfg=VIEWS[view],
            name=name,
            workflows=user_wf,
            req_totals=req_totals,
            updated=updated,
            freshness=_freshness(updated),
            updated_ts=updated,
        )

    @app.route("/poolview/schedd/<name>")
    def schedd_detail(name):
        basedir = cfg.get("poolview", "basedir")
        summary = _load_json(basedir, "summary.json")
        schedds = summary.get("schedds", {})
        if name not in schedds:
            abort(404)
        schedd_data = schedds[name]
        # Per-task breakdown: sort by Running desc, then idle desc.
        tasks = sorted(
            schedd_data.get("_tasks", {}).items(),
            key=lambda kv: (-kv[1].get("Running", 0),
                            -kv[1].get("MatchingIdle", 0)),
        )
        # Service-job aux (DAGMan, scheduler-other, local, held by
        # reason, long idle). Each per-cycle, no historical data.
        aux = schedd_data.get("_aux", {})
        # Held-by-reason rows, sorted by count desc. Annotate with the
        # admin-readable name from HOLD_REASON_NAMES.
        held_rows = []
        for code, count in sorted(
                aux.get("held_by_reason", {}).items(),
                key=lambda kv: -kv[1]):
            held_rows.append({
                "code": code,
                "name": _HOLD_REASON_NAMES.get(int(code) if code.isdigit()
                                              else -1,
                                              "unknown"),
                "count": count,
            })
        # DAGMan instances, sorted by NodesFailed desc then NodesTotal desc.
        dagman_rows = sorted(
            aux.get("dagman", {}).values(),
            key=lambda d: (-(d.get("nodes_failed", 0)),
                           -(d.get("nodes_total", 0))))
        # Service-job summary counts.
        service_counts = {
            "dagman_count": aux.get("dagman_count", 0),
            "scheduler_other": aux.get("scheduler_other", 0),
            "local_universe": aux.get("local_universe", 0),
            "long_idle": aux.get("long_idle", 0),
        }
        updated = summary.get("updated", 0)
        return render_template(
            "schedd.html",
            view="poolview",
            view_cfg=VIEWS["poolview"],
            name=name,
            schedd_data=schedd_data,
            tasks=tasks,
            held_rows=held_rows,
            dagman_rows=dagman_rows,
            service_counts=service_counts,
            updated=updated,
            freshness=_freshness(updated),
            updated_ts=updated,
        )

    @app.route("/<view>/site/<name>")
    def site_detail(view, name):
        if view == "factoryview":
            return _factoryview_site_detail(cfg, name)
        if view not in VIEWS or VIEWS[view].get("overview_only"):
            abort(404)
        basedir = cfg.get(view, "basedir")

        site_summary = _load_json(basedir, "site_summary.json")
        sites = site_summary.get("sites") or site_summary
        if name not in sites:
            abort(404)

        # Per-site request breakdown
        safe_site = name.replace("/", "_")
        site_detail_data = _load_json(
            os.path.join(basedir, "_sites"), f"{safe_site}.json")
        site_requests = site_detail_data.get("requests", {})
        sorted_requests = sorted(
            site_requests.items(),
            key=lambda x: -x[1].get("CpusInUse", 0),
        )

        site_ec = _load_json(
            os.path.join(basedir, "_sites"),
            f"{safe_site}_exit_codes.json")
        site_req_ec = site_ec.get("requests", {})

        # Per-site completion summary (windowed stats + exit codes)
        all_site_ec = _load_json(basedir, "site_exit_codes.json")
        site_completion = all_site_ec.get("sites", {}).get(name, {})
        site_exit_codes = _annotate_exit_codes(
            {"codes": site_completion.pop("codes", {})})
        site_codes_7d = site_completion.pop("codes_7d", {})
        # Annotate 7d codes
        site_ec_7d = []
        for code, count in sorted(site_codes_7d.items(),
                                   key=lambda x: -x[1]):
            if code != "0":
                site_ec_7d.append({
                    "code": code, "count": count,
                    "desc": _describe_exit_code(code),
                })

        # Failed job records (for linking Fail count)
        failed_jobs_data = _load_json(
            os.path.join(basedir, "_sites"),
            f"{safe_site}_failed_jobs.json")
        failed_requests = set(failed_jobs_data.get("requests", {}).keys())

        summary = _load_json(basedir, "summary.json")
        updated = summary.get("updated", 0)

        site_info = req_prio = None
        if view == "prodview":
            site_info = _tool(tools.site_tool, name, include="free_cores")
            if site_info and site_info.get("running_cores_by_priority"):
                site_info["blocks_of"] = {
                    p: _prio_block(int(p)) for p in
                    site_info["running_cores_by_priority"]["main"]}
            try:
                req_prio = {r: v["priority"]
                            for r, v in prod_tools.requests()[1].items()}
            except Exception:   # unreadable data: the page without it
                req_prio = {}

        return render_template(
            "site.html",
            factory_names=tools.factories(prod_tools)[4:],
            view=view,
            view_cfg=VIEWS[view],
            name=name,
            site_data=sites[name],
            requests=sorted_requests,
            site_req_ec=site_req_ec,
            site_completion=site_completion,
            site_exit_codes=site_exit_codes,
            site_ec_7d=site_ec_7d,
            failed_requests=failed_requests,
            site_info=site_info,
            req_prio=req_prio,
            updated=updated,
            freshness=_freshness(updated),
            updated_ts=updated,
        )

    def _eos_tarball_path(request, task, schedd, jobid, retry):
        """Construct EOS FUSE path for a job log tarball."""
        task_short = task.rsplit("/", 1)[-1] if task else ""
        filename = f"{schedd}-{jobid}-{retry}-log.tar.gz"
        base = eos_log_dir(request)
        return (f"{base}/{request}/{task_short}/{filename}",
                task_short)

    @app.route("/<view>/failed")
    def failed_jobs_unified(view):
        """Unified failed jobs view with optional filters."""
        if view not in VIEWS or VIEWS[view].get("overview_only"):
            abort(404)
        from flask import request as req
        basedir = cfg.get(view, "basedir")
        data = _load_json(basedir, "failed_jobs.json")
        jobs = data.get("jobs", [])

        # Apply filters from query params
        f_request = req.args.get("request", "")
        f_site = req.args.get("site", "")
        f_code = req.args.get("code", "")
        f_host = req.args.get("host", "")
        f_has_log = req.args.get("has_log", "")
        f_hours = req.args.get("hours", "168")
        try:
            hours = int(f_hours)
        except (ValueError, TypeError):
            hours = 168
        cutoff = time.time() - hours * 3600
        jobs = [j for j in jobs if j.get("ts", 0) >= cutoff]
        if f_request:
            jobs = [j for j in jobs
                    if f_request.lower() in j.get("request", "").lower()]
        if f_site:
            jobs = [j for j in jobs
                    if f_site.lower() in j.get("site", "").lower()]
        if f_code:
            jobs = [j for j in jobs if j.get("code") == f_code]
        if f_host:
            jobs = [j for j in jobs
                    if f_host.lower() in j.get("host", "").lower()]
        if f_has_log == "1":
            jobs = [j for j in jobs if j.get("has_log")]

        # Add descriptions (has_log pre-computed by collector)
        for job in jobs:
            job["desc"] = _describe_exit_code(str(job.get("code", "")))

        # Aggregate by exit code
        by_code = {}
        for j in jobs:
            c = str(j.get("code", ""))
            e = by_code.setdefault(c, {"count": 0, "desc": j.get("desc", "")})
            e["count"] += 1
        code_list = sorted(by_code.items(), key=lambda x: -x[1]["count"])

        # Aggregate by site
        by_site = {}
        for j in jobs:
            s = j.get("site", "unknown")
            e = by_site.setdefault(s, {"count": 0, "codes": {}})
            e["count"] += 1
            c = str(j.get("code", ""))
            e["codes"][c] = e["codes"].get(c, 0) + 1
        site_list = sorted(by_site.items(), key=lambda x: -x[1]["count"])

        # Aggregate by request
        by_request = {}
        for j in jobs:
            r = j.get("request", "unknown")
            e = by_request.setdefault(r, {"count": 0, "codes": {}})
            e["count"] += 1
            c = str(j.get("code", ""))
            e["codes"][c] = e["codes"].get(c, 0) + 1
        request_list = sorted(by_request.items(), key=lambda x: -x[1]["count"])

        f_tab = req.args.get("tab", "summary")

        summary = _load_json(basedir, "summary.json")
        updated = summary.get("updated", 0)
        return render_template(
            "failed_jobs.html",
            view=view,
            view_cfg=VIEWS[view],
            site_name=f_site,
            request_name=f_request,
            filter_code=f_code,
            filter_host=f_host,
            filter_has_log=f_has_log,
            filter_hours=str(hours),
            active_tab=f_tab,
            code_list=code_list,
            site_list=site_list,
            request_list=request_list,
            jobs=jobs,
            unified=True,
            updated=updated,
            freshness=_freshness(updated),
            updated_ts=updated,
        )

    @app.route("/<view>/site/<site_name>/failed/<path:request>")
    def failed_jobs(view, site_name, request):
        if view not in VIEWS or VIEWS[view].get("overview_only"):
            abort(404)
        basedir = cfg.get(view, "basedir")
        safe_site = site_name.replace("/", "_")
        data = _load_json(
            os.path.join(basedir, "_sites"),
            f"{safe_site}_failed_jobs.json")
        jobs = data.get("requests", {}).get(request, [])
        for job in jobs:
            # has_log from combined file if available, else check EOS
            if "has_log" not in job:
                eos_path, _ = _eos_tarball_path(
                    request, job.get("task", ""),
                    job.get("schedd", ""), job.get("jobid", 0),
                    job.get("retry", 0))
                job["has_log"] = os.path.exists(eos_path)
            job["desc"] = _describe_exit_code(str(job.get("code", "")))

        summary = _load_json(basedir, "summary.json")
        updated = summary.get("updated", 0)
        return render_template(
            "failed_jobs.html",
            view=view,
            view_cfg=VIEWS[view],
            site_name=site_name,
            request_name=request,
            jobs=jobs,
            updated=updated,
            freshness=_freshness(updated),
            updated_ts=updated,
        )

    def _eos_log_path(request, task, schedd, jobid, retry):
        """Construct EOS FUSE path for a log tarball from URL components."""
        base = eos_log_dir(request)
        return (f"{base}/{request}/{task}/"
                f"{schedd}-{jobid}-{retry}-log.tar.gz")

    @app.route("/<view>/log/<path:request>/<task>/"
                "<schedd>/<int:jobid>/<int:retry>")
    def log_list(view, request, task, schedd, jobid, retry):
        """List files inside a job's log tarball."""
        if view not in VIEWS:
            abort(404)
        eos_path = _eos_log_path(request, task, schedd, jobid, retry)
        if not os.path.exists(eos_path):
            abort(404)
        import tarfile
        try:
            with tarfile.open(eos_path, "r:gz") as tar:
                members = []
                for m in tar.getmembers():
                    if m.isfile():
                        members.append({
                            "name": m.name,
                            "size": m.size,
                        })
        except (tarfile.TarError, OSError):
            abort(404)
        members.sort(key=lambda x: x["name"])
        basedir = cfg.get(view, "basedir")
        summary = _load_json(basedir, "summary.json")
        updated = summary.get("updated", 0)
        return render_template(
            "log_viewer.html",
            view=view,
            view_cfg=VIEWS[view],
            request_name=request,
            task=task,
            schedd=schedd,
            jobid=jobid,
            retry=retry,
            members=members,
            updated=updated,
            freshness=_freshness(updated),
            updated_ts=updated,
        )

    @app.route("/<view>/log/<path:request>/<task>/"
                "<schedd>/<int:jobid>/<int:retry>/download")
    def log_download(view, request, task, schedd, jobid, retry):
        """Download the raw log tarball."""
        if view not in VIEWS:
            abort(404)
        eos_path = _eos_log_path(request, task, schedd, jobid, retry)
        if not os.path.exists(eos_path):
            abort(404)
        from flask import send_file
        filename = f"{schedd}-{jobid}-{retry}-log.tar.gz"
        return send_file(eos_path, as_attachment=True,
                         download_name=filename)

    @app.route("/<view>/log/<path:request>/<task>/"
                "<schedd>/<int:jobid>/<int:retry>/<path:filepath>")
    def log_file(view, request, task, schedd, jobid, retry, filepath):
        """Serve a single file from a job's log tarball."""
        if view not in VIEWS:
            abort(404)
        if ".." in filepath:
            abort(400)
        eos_path = _eos_log_path(request, task, schedd, jobid, retry)
        if not os.path.exists(eos_path):
            abort(404)
        import tarfile
        from flask import Response
        try:
            with tarfile.open(eos_path, "r:gz") as tar:
                member = tar.getmember(filepath)
                if not member.isfile():
                    abort(404)
                if member.size > 50 * 1024 * 1024:  # 50MB limit
                    abort(413)
                f = tar.extractfile(member)
                content = f.read()
        except (tarfile.TarError, KeyError, OSError):
            abort(404)
        ext = filepath.rsplit(".", 1)[-1].lower() if "." in filepath else ""
        ct = {"xml": "text/xml", "html": "text/html",
              "json": "application/json"}.get(ext, "text/plain")
        return Response(content, mimetype=ct,
                        headers={"Content-Disposition": "inline"})

    @app.route("/<view>/completed")
    def completed_overview(view):
        """All completed jobs — same as exitcode detail with no filter."""
        return _exitcode_view(view, None)

    @app.route("/<view>/exitcode/<code>")
    def exitcode_detail(view, code):
        """Completed jobs filtered to a specific exit code."""
        return _exitcode_view(view, code)

    def _exitcode_view(view, code):
        if view not in VIEWS or VIEWS[view].get("overview_only"):
            abort(404)
        basedir = cfg.get(view, "basedir")
        ec_dir = os.path.join(basedir, "_exitcodes")

        if code is None:
            detail = _load_json(ec_dir, "_all.json")
            title = "Completed Jobs"
            desc = ""
        else:
            safe_code = code.replace(":", "_")
            _safe_path(ec_dir, "{}.json".format(safe_code))
            detail = _load_json(ec_dir, "{}.json".format(safe_code))
            title = "Exit Code {}".format(code)
            desc = _describe_exit_code(code)

        if not detail:
            abort(404)

        detail_windows = detail.get("windows", {})

        # Window filter. "7d" is served by the flat top-level aggregate
        # (bucket retention is 7d, so they are the same set); 3h/24h come
        # from the collector's window_detail. A missing window_detail
        # (JSON written by an older collector) falls back to the full
        # aggregate rather than rendering an empty page.
        window = _resolve_window(request.args.get("hours", type=int))
        wdetail = detail.get("window_detail", {}).get(window)
        if wdetail:
            src_workflows = wdetail.get("workflows", {})
            wf_totals = wdetail.get("wf_totals", {})
            wf_failures = wdetail.get("wf_failures", {})
            src_sites = wdetail.get("sites", {})
            src_users = wdetail.get("users", {})
        else:
            window = "7d"
            src_workflows = detail.get("workflows", {})
            wf_totals = detail.get("wf_totals", {})
            wf_failures = detail.get("wf_failures", {})
            src_sites = detail.get("sites", {})
            src_users = detail.get("users", {})

        workflows = []
        for wf, count in src_workflows.items():
            wf_total = wf_totals.get(wf, 0)
            wf_fail = wf_failures.get(wf, 0) if code is None else count
            workflows.append({
                "name": wf,
                "count": count,
                "total": wf_total,
                "failures": wf_fail,
                "rate": (round(wf_fail / wf_total * 100, 1)
                         if wf_total else 0),
            })
        workflows.sort(key=lambda x: -x["count"])

        sites = sorted(
            [{"name": k, "count": v} for k, v in src_sites.items()],
            key=lambda x: -x["count"],
        )
        users = sorted(
            [{"name": k, "count": v} for k, v in src_users.items()],
            key=lambda x: -x["count"],
        )

        # Headline counts follow the active window too.
        wsel = detail_windows.get(window)
        if isinstance(wsel, dict):
            total_count = wsel.get("total", 0)
            overall_failures = wsel.get("failures", 0)
        elif isinstance(wsel, (int, float)):
            total_count = wsel
            overall_failures = detail.get("failures", 0)
        else:
            total_count = detail.get("total", 0)
            overall_failures = detail.get("failures", 0)

        summary = _load_json(basedir, "summary.json")
        updated = summary.get("updated", 0)

        return render_template(
            "exitcode.html",
            view=view,
            view_cfg=VIEWS[view],
            code=code,
            title=title,
            desc=desc,
            total_count=total_count,
            total_failures=overall_failures,
            detail_windows=detail_windows,
            window=window,
            window_hours=WINDOW_LABEL_HOURS,
            workflows=workflows,
            sites=sites,
            users=users,
            updated=updated,
            freshness=_freshness(updated),
            updated_ts=updated,
        )

    # --- Production lists (spec section 6) ---

    @app.route("/prodview/campaigns")
    def campaigns():
        data = _tool(tools.list_tool, "campaigns",
                     days=request.args.get("days", default=30, type=int),
                     limit=500)
        return _list_page("campaigns.html", data)

    @app.route("/prodview/releases")
    def releases():
        data = _tool(tools.list_tool, "releases", limit=500)
        return _list_page("releases.html", data)

    @app.route("/prodview/finished")
    def finished():
        days = max(1, min(request.args.get("days", default=7, type=int),
                          1830))
        data = _tool(tools.finished_requests,
                     campaign=request.args.get("campaign", ""), days=days,
                     limit=1000)
        return _list_page("finished.html", data, days=days)

    def _list_page(template, data, **extra):
        summary = _load_json(cfg.get("prodview", "basedir"), "summary.json")
        updated = summary.get("updated", 0)
        return render_template(
            template, view="prodview", view_cfg=VIEWS["prodview"],
            data=data, updated=updated, freshness=_freshness(updated),
            updated_ts=updated, **extra)

    # --- Timeseries JSON endpoint ---

    @app.route("/<view>/tsdata/<path:entity>")
    def tsdata(view, entity):
        if view not in VIEWS:
            abort(404)
        basedir = cfg.get(view, "basedir")

        # Map URL path to timeseries filename
        parts = entity.strip("/").split("/", 1)
        kind = parts[0]
        if kind == "summary":
            filename = "_summary.json"
        elif kind == "priorities" and len(parts) == 1:
            # Combined endpoint: merge all priority block timeseries
            ts_dir = os.path.join(basedir, "timeseries")
            blocks = ["B0", "B1", "B2", "B3", "B4", "B5", "B6", "B7"]
            combined = {}
            for block in blocks:
                fname = f"priority_{block}.json"
                data = _load_json(ts_dir, fname)
                if data.get("series"):
                    combined[block] = data["series"]
            from flask import jsonify
            resp = jsonify(combined)
            resp.headers["Cache-Control"] = "max-age=120, public"
            return resp
        elif kind == "site_priorities" and len(parts) == 2:
            # Per-site priority breakdown
            site_name = parts[1]
            if not tools._NAME_RE.match(site_name):
                abort(404)
            ts_dir = os.path.join(basedir, "timeseries")
            blocks = ["B0", "B1", "B2", "B3", "B4", "B5", "B6", "B7"]
            combined = {}
            for block in blocks:
                fname = f"site_priority_{site_name}_{block}.json"
                data = _load_json(ts_dir, fname)
                if data.get("series"):
                    combined[block] = data["series"]
            if request.args.get("special"):
                # Special jobs apart: B0 holds them all (spec G2)
                special = _load_json(
                    ts_dir, f"site_priority_{site_name}_Special.json").get(
                    "series", {})
                if special.get("CpusInUse") and "B0" in combined:
                    combined["Special"] = special
                    combined["B0"] = {"CpusInUse": _series_minus(
                        combined["B0"].get("CpusInUse", {"t": [], "v": []}),
                        special["CpusInUse"])}
            from flask import jsonify
            resp = jsonify(combined)
            resp.headers["Cache-Control"] = "max-age=120, public"
            return resp
        elif kind == "fairshare" and len(parts) == 1:
            # Combined endpoint: merge all fairshare timeseries
            ts_dir = os.path.join(basedir, "timeseries")
            combined = {}
            for fname in os.listdir(ts_dir):
                if fname.startswith("fairshare_") and fname.endswith(".json"):
                    cat = fname[10:-5]  # strip "fairshare_" and ".json"
                    data = _load_json(ts_dir, fname)
                    if data.get("series"):
                        combined[cat] = data["series"]
            from flask import jsonify
            resp = jsonify(combined)
            resp.headers["Cache-Control"] = "max-age=120, public"
            return resp
        elif kind == "sites" and len(parts) == 1:
            # Combined endpoint: merge all site timeseries into one response
            ts_dir = os.path.join(basedir, "timeseries")
            combined = {}
            for fname in os.listdir(ts_dir):
                if fname.startswith("site_") and fname.endswith(".json"):
                    site_name = fname[5:-5]  # strip "site_" and ".json"
                    data = _load_json(ts_dir, fname)
                    if data.get("series"):
                        combined[site_name] = data["series"]
            from flask import jsonify
            resp = jsonify(combined)
            resp.headers["Cache-Control"] = "max-age=120, public"
            return resp
        elif kind in ("request", "site", "schedd", "fairshare",
                      "priority") and len(parts) == 2:
            safe = parts[1].replace("/", "_")
            filename = "{}_{}.json".format(kind, safe)
        else:
            abort(404)

        ts_dir = os.path.join(basedir, "timeseries")
        _safe_path(ts_dir, filename)
        resp = send_from_directory(
            ts_dir, filename, mimetype="application/json",
        )
        resp.headers["Cache-Control"] = "max-age=120, public"
        return resp

    # --- JSON endpoints ---

    @app.route("/<view>/json/<path:filename>")
    def json_file(view, filename):
        if view not in VIEWS:
            abort(404)
        basedir = cfg.get(view, "basedir")
        if not filename.endswith(".json"):
            filename += ".json"
        _safe_path(basedir, filename)
        return send_from_directory(
            basedir, filename, mimetype="application/json",
        )

    # --- Graph endpoints ---

    @app.route("/<view>/graphs/<path:spec>")
    def graph(view, spec):
        if view not in VIEWS:
            abort(404)
        basedir = cfg.get(view, "basedir")

        from gwmsmon.graphs import render_graph
        png = render_graph(basedir, spec)
        if png is None:
            abort(404)

        from flask import Response
        return Response(png, mimetype="image/png",
                        headers={"Cache-Control": "max-age=120, public"})

    return app


def _poolview_overview(cfg, load_info=None):
    basedir = cfg.get("poolview", "basedir")
    summary = _load_json(basedir, "summary.json")
    updated = summary.get("updated", 0)

    schedds = summary.get("schedds", {})
    sorted_schedds = sorted(
        schedds.items(),
        key=lambda x: -x[1].get("TotalRunningJobs", 0),
    )

    user_summary = summary.get("user_summary", {})
    sorted_users = sorted(
        user_summary.items(),
        key=lambda x: -x[1].get("Running", 0),
    )

    return render_template(
        "poolview.html",
        view="poolview",
        view_cfg=VIEWS["poolview"],
        totals=summary.get("totals", {}),
        schedds=sorted_schedds,
        user_summary=sorted_users,
        load_info=load_info,
        updated=updated,
        freshness=_freshness(updated),
        updated_ts=updated,
    )


def _factoryview_overview(cfg):
    basedir = cfg.get("factoryview", "basedir")
    summary = _load_json(basedir, "summary.json")
    totals_data = _load_json(basedir, "totals.json")
    updated = summary.get("updated", 0)

    sites = totals_data.get("sites", {})
    sorted_sites = sorted(
        sites.items(),
        key=lambda x: -x[1].get("Running", 0),
    )

    return render_template(
        "factoryview.html",
        view="factoryview",
        view_cfg=VIEWS["factoryview"],
        totals=summary.get("totals", totals_data.get("totals", {})),
        sites=sorted_sites,
        errors=summary.get("errors", []),
        updated=updated,
        freshness=_freshness(updated),
        updated_ts=updated,
    )


def _factoryview_site_detail(cfg, name):
    basedir = cfg.get("factoryview", "basedir")
    site_dir = _safe_path(basedir, name)
    site_data = _load_json(site_dir, "summary.json")
    if not site_data:
        abort(404)

    entries = site_data.get("entries", {})
    sorted_entries = sorted(
        entries.items(),
        key=lambda x: -sum(
            fd.get("running", 0) for fd in x[1].values()
        ),
    )

    summary = _load_json(basedir, "summary.json")
    updated = summary.get("updated", 0)

    return render_template(
        "factoryview_site.html",
        view="factoryview",
        view_cfg=VIEWS["factoryview"],
        site_name=name,
        site_data=site_data,
        entries=sorted_entries,
        updated=updated,
        freshness=_freshness(updated),
        updated_ts=updated,
    )


def _series_minus(a, b):
    """Series a minus series b, at a's samples. Sparse series hold their
    value until the next sample (zeros are stored where they go silent)."""
    out_v, j, cur = [], 0, 0
    for t, v in zip(a["t"], a["v"]):
        while j < len(b["t"]) and b["t"][j] <= t:
            cur = b["v"][j]
            j += 1
        out_v.append(max(0, v - cur))
    return {"t": list(a["t"]), "v": out_v}


def _subtask_total(subtasks, key):
    """Sum a key across all subtasks in a workflow."""
    total = 0
    for st_name, st_data in subtasks.items():
        if st_name.startswith("_") or not isinstance(st_data, dict):
            continue
        total += st_data.get(key, 0)
    return total


def main():
    parser = argparse.ArgumentParser(
        description="gwmsmon web application"
    )
    parser.add_argument("--config", default="/etc/gwmsmon.conf")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=5000)
    parser.add_argument("--debug", action="store_true")
    args = parser.parse_args()

    logging.basicConfig(
        level=logging.DEBUG if args.debug else logging.INFO,
        format="%(asctime)s %(name)s %(levelname)s %(message)s",
    )

    app = create_app(args.config)
    app.run(host=args.host, port=args.port, debug=args.debug)


if __name__ == "__main__":
    main()
