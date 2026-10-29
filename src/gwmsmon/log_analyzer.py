"""Production job log analyzer.

Parses tar.gz job log archives, classifies failures, and produces
summaries. Detects unknown failure types for iterative rule improvement.

Usage:
    python -m gwmsmon.log_analyzer [OPTIONS]
    python -m gwmsmon.log_analyzer --log-dir /mnt/shared/logs/last_day/PRODUCTION --n 10
    python -m gwmsmon.log_analyzer --files path/to/log1.tar.gz path/to/log2.tar.gz
"""

import argparse
import enum
import json
import os
import random
import re
import sys
import tarfile
import xml.etree.ElementTree as ET
from dataclasses import dataclass, field, asdict
from pathlib import Path

from gwmsmon.exitcodes import describe as describe_exit_code


# ---------------------------------------------------------------------------
# Data structures
# ---------------------------------------------------------------------------

class FailureCategory(enum.Enum):
    infrastructure = "infrastructure"
    code_failure = "code_failure"
    configuration = "configuration"
    data = "data"
    workflow = "workflow"
    unknown = "unknown"


@dataclass
class FailureRule:
    name: str
    category: FailureCategory
    pattern: re.Pattern
    source: str  # "error_message", "condor_stderr", "fjr", "wmagent_log"
    priority: int
    description: str


@dataclass
class StepResult:
    name: str
    exit_code: int
    exit_code_desc: str


@dataclass
class JobAnalysis:
    archive_path: str
    workflow: str = ""
    task: str = ""
    job_id: str = ""
    retry: str = ""
    owner: str = ""
    steps: list = field(default_factory=list)
    primary_step: str = ""
    primary_exit_code: int = 0
    primary_exit_desc: str = ""
    category: str = "unknown"
    summary: str = ""
    matched_rules: list = field(default_factory=list)
    error_message: str = ""
    unclassified_lines: list = field(default_factory=list)
    performance: dict = field(default_factory=dict)


# ---------------------------------------------------------------------------
# Classification rules
# ---------------------------------------------------------------------------

RULES = [
    # Infrastructure — network/DNS
    FailureRule(
        "dns_resolution_failure", FailureCategory.infrastructure,
        re.compile(r"Name or service not known", re.IGNORECASE),
        "error_message", 100,
        "DNS resolution failure",
    ),
    FailureRule(
        "frontier_connection", FailureCategory.infrastructure,
        re.compile(r"No more proxies.*frontier", re.IGNORECASE | re.DOTALL),
        "error_message", 100,
        "Frontier DB proxy connection failure",
    ),
    FailureRule(
        "��xrootd_connection", FailureCategory.infrastructure,
        re.compile(r"XRootD error.*No route to host|Connection refused", re.IGNORECASE),
        "error_message", 98,
        "XRootD connection failure",
    ),

    # Infrastructure — signals/resource limits
    FailureRule(
        "oom_kill", FailureCategory.infrastructure,
        re.compile(r"ExitCode\s+(137|9)\b"),
        "exit_code_check", 95,
        "Killed by SIGKILL (likely OOM)",
    ),
    FailureRule(
        "sigterm", FailureCategory.infrastructure,
        re.compile(r"ExitCode\s+(143|15)\b"),
        "exit_code_check", 95,
        "Killed by SIGTERM (batch system or timeout)",
    ),
    FailureRule(
        "wallclock_killed", FailureCategory.infrastructure,
        re.compile(r"killed.*wallclock|ExitCode\s+71304", re.IGNORECASE),
        "wmagent_log", 94,
        "Killed by WMAgent for exceeding wallclock time",
    ),

    # Data — file I/O errors
    FailureRule(
        "file_read_error", FailureCategory.data,
        re.compile(r"category\s+'FileReadError'"),
        "error_message", 90,
        "Input file read error (corrupt or truncated data)",
    ),
    FailureRule(
        "file_open_error", FailureCategory.data,
        re.compile(r"category\s+'FileOpenError'"),
        "error_message", 90,
        "Failed to open input file",
    ),
    FailureRule(
        "fjr_file_read", FailureCategory.data,
        re.compile(r'Type="FileReadError"', re.IGNORECASE),
        "fjr", 89,
        "Input file read error (from FrameworkJobReport)",
    ),

    # Code failure — external process
    FailureRule(
        "external_lhe_child", FailureCategory.code_failure,
        re.compile(r"category\s+'ExternalLHEProducer'"),
        "error_message", 85,
        "External LHE producer child process failed",
    ),
    FailureRule(
        "external_timeout", FailureCategory.code_failure,
        re.compile(r"Timed out after\s+\d+\s+seconds"),
        "error_message", 85,
        "External process timed out",
    ),
    FailureRule(
        "external_failed", FailureCategory.code_failure,
        re.compile(r"category\s+'ExternalFailed'"),
        "error_message", 85,
        "External subprocess failed",
    ),

    # Infrastructure — stageout
    FailureRule(
        "stageout_checksum", FailureCategory.infrastructure,
        re.compile(r"exit\s+60311|Size or Checksum Mismatch"),
        "condor_stderr", 80,
        "XRootD stageout failed (size/checksum mismatch)",
    ),
    FailureRule(
        "stageout_timeout", FailureCategory.infrastructure,
        re.compile(r"ExitCode\s+60317"),
        "exit_code_check", 80,
        "Stageout timed out",
    ),
    FailureRule(
        "stageout_general", FailureCategory.infrastructure,
        re.compile(r"ExitCode\s+6031[0-9]"),
        "exit_code_check", 78,
        "Stageout failure",
    ),

    # Configuration
    FailureRule(
        "missing_input_config", FailureCategory.configuration,
        re.compile(r"no input files specified for secondary", re.IGNORECASE),
        "error_message", 75,
        "Secondary input source not configured",
    ),
    FailureRule(
        "module_not_found", FailureCategory.configuration,
        re.compile(r"ModuleNotFoundError:\s*No module named"),
        "error_message", 75,
        "Python module not found",
    ),
    FailureRule(
        "import_error", FailureCategory.configuration,
        re.compile(r"ImportError:\s+"),
        "error_message", 74,
        "Python import error",
    ),
    FailureRule(
        "config_exception", FailureCategory.configuration,
        re.compile(r"category\s+'Configuration'"),
        "error_message", 73,
        "CMSSW configuration error",
    ),

    # Code failure — crashes
    FailureRule(
        "segfault", FailureCategory.code_failure,
        re.compile(r"ExitCode\s+(139|11)\b"),
        "exit_code_check", 70,
        "Segmentation fault (application crash)",
    ),
    FailureRule(
        "std_exception", FailureCategory.code_failure,
        re.compile(r"category\s+'StdException'"),
        "error_message", 70,
        "C++ std::exception in CMSSW",
    ),
    FailureRule(
        "event_corruption", FailureCategory.data,
        re.compile(r"category\s+'EventCorruption'"),
        "error_message", 70,
        "Event data corruption",
    ),
    FailureRule(
        "cms_exception", FailureCategory.code_failure,
        re.compile(r"category\s+'(FatalException|ProductNotFound|LogicError)'"),
        "error_message", 70,
        "CMSSW framework exception",
    ),
    FailureRule(
        "fjr_fatal", FailureCategory.code_failure,
        re.compile(r'Type="Fatal Exception"'),
        "fjr", 65,
        "Fatal exception (from FrameworkJobReport)",
    ),

    # Data — file open errors
    FailureRule(
        "file_open_fallback", FailureCategory.data,
        re.compile(r"ExitCode\s+8028\b"),
        "exit_code_check", 68,
        "FileOpenError with fallback — input file inaccessible",
    ),

    # Infrastructure — PerformanceMonitor kills
    FailureRule(
        "perfmon_kill", FailureCategory.infrastructure,
        re.compile(r"PerformanceMonitor.*Attempting to kill step using SIG"),
        "wmagent_log", 65,
        "Job killed by PerformanceMonitor (resource limit exceeded)",
    ),

    # Workflow
    FailureRule(
        "command_setup_failure", FailureCategory.infrastructure,
        re.compile(r"CRITICAL:CMSSW:Error running command"),
        "wmagent_log", 62,
        "Step setup command failed (before cmsRun started)",
    ),
    FailureRule(
        "cascading_skip", FailureCategory.workflow,
        re.compile(r"Skipping this step due to a failure"),
        "wmagent_log", 60,
        "Step skipped due to upstream failure",
    ),

    # Code failure — fallbacks
    FailureRule(
        "unexpected_termination", FailureCategory.code_failure,
        re.compile(r"ExitCode\s+8901\b"),
        "exit_code_check", 55,
        "cmsRun terminated abnormally without a classified exception",
    ),
    FailureRule(
        "silent_failure", FailureCategory.code_failure,
        re.compile(r"Error running cmsRun.*\n.*Error message:\s*(None|)\s*$", re.MULTILINE),
        "wmagent_log", 50,
        "cmsRun failed silently (no error message)",
    ),
    FailureRule(
        "generic_cms_8001", FailureCategory.code_failure,
        re.compile(r"ExitCode\s+8001\b"),
        "exit_code_check", 40,
        "Generic CMS exception",
    ),
    FailureRule(
        "generic_cms_8002", FailureCategory.code_failure,
        re.compile(r"ExitCode\s+8002\b"),
        "exit_code_check", 40,
        "Generic CMS exception (StdException)",
    ),
]


# ---------------------------------------------------------------------------
# Extraction
# ---------------------------------------------------------------------------

def extract_file(tar_path, member_name):
    """Extract a single file from a tar.gz archive in memory."""
    try:
        with tarfile.open(tar_path, "r:gz") as tf:
            try:
                f = tf.extractfile(member_name)
                if f is None:
                    return None
                return f.read().decode("utf-8", errors="replace")
            except KeyError:
                return None
    except (tarfile.TarError, OSError) as e:
        print(f"  Warning: cannot read {tar_path}: {e}", file=sys.stderr)
        return None


def list_cmsrun_steps(tar_path):
    """List cmsRunN step names present in the archive."""
    steps = set()
    try:
        with tarfile.open(tar_path, "r:gz") as tf:
            for m in tf.getnames():
                match = re.search(r"(cmsRun\d+)", m)
                if match:
                    steps.add(match.group(1))
    except (tarfile.TarError, OSError):
        pass
    return sorted(steps)


# ---------------------------------------------------------------------------
# Parsing
# ---------------------------------------------------------------------------

def parse_exit_codes(wmagent_log):
    """Extract per-step exit codes from wmagentJob.log."""
    # Match: Step cmsRunN: Chirp_WMCore_cmsRunN_ExitCode <code>
    pattern = re.compile(
        r"Step\s+(cmsRun\d+):\s+Chirp_WMCore_cmsRun\d+_ExitCode\s+(\d+)"
    )
    results = []
    seen = set()
    for m in pattern.finditer(wmagent_log):
        step_name = m.group(1)
        code = int(m.group(2))
        if step_name not in seen:
            seen.add(step_name)
            results.append(StepResult(
                name=step_name,
                exit_code=code,
                exit_code_desc=describe_exit_code(str(code)),
            ))
    return results


def parse_error_message(wmagent_log):
    """Extract multi-line CRITICAL error messages from wmagentJob.log.

    The error message starts with a CRITICAL:CMSSW:Error message: line,
    followed by continuation lines that don't start with a timestamp.
    """
    lines = wmagent_log.split("\n")
    messages = []
    collecting = False
    current = []

    for line in lines:
        if "CRITICAL:CMSSW:Error message:" in line:
            if current:
                messages.append("\n".join(current))
            # Extract the message part after "Error message:"
            idx = line.index("Error message:")
            msg_part = line[idx + len("Error message:"):].strip()
            current = [msg_part] if msg_part else []
            collecting = True
        elif collecting:
            # Continuation line: doesn't start with timestamp
            if re.match(r"\d{4}-\d{2}-\d{2}\s+\d{2}:", line):
                collecting = False
                if current:
                    messages.append("\n".join(current))
                    current = []
            else:
                current.append(line)

    if current:
        messages.append("\n".join(current))

    return "\n---\n".join(messages)


def parse_fjr_error(fjr_xml):
    """Parse FrameworkJobReport.xml for error info."""
    if not fjr_xml:
        return None
    try:
        root = ET.fromstring(fjr_xml)
        err = root.find("FrameworkError")
        if err is not None:
            return {
                "exit_status": err.get("ExitStatus", ""),
                "type": err.get("Type", ""),
                "detail": (err.text or "").strip(),
            }
    except ET.ParseError:
        pass
    return None


def parse_condor_stderr(text):
    """Extract error-relevant lines from _condor_stderr."""
    if not text:
        return ""
    error_lines = []
    for line in text.split("\n"):
        if any(kw in line for kw in [
            "ERROR", "exit 603", "exit 601", "Mismatch",
            "XRootD", "failed", "FATAL",
        ]):
            error_lines.append(line.strip())
    return "\n".join(error_lines)


def parse_metadata_from_path(tar_path):
    """Extract workflow, task, job_id, retry from archive path."""
    path = Path(tar_path)
    filename = path.name  # vocms0259.cern.ch-127020-0-log.tar.gz
    parts = filename.replace("-log.tar.gz", "").rsplit("-", 2)
    job_id = parts[1] if len(parts) >= 3 else ""
    retry = parts[2] if len(parts) >= 3 else ""

    # Walk up to find task and workflow
    task = path.parent.name
    workflow = path.parent.parent.name

    return workflow, task, job_id, retry


def parse_metadata_from_log(wmagent_log):
    """Extract owner from wmagentJob.log Job Instance dict."""
    owner = ""
    m = re.search(r"'owner':\s*'([^']+)'", wmagent_log)
    if m:
        owner = m.group(1)
    return owner


def parse_performance(wmagent_log):
    """Extract last performance monitor values."""
    pattern = re.compile(
        r"PerformanceMonitor:PSS:\s*(\d+);\s*RSS:\s*(\d+);\s*"
        r"PCPU:\s*([\d.]+);\s*PMEM:\s*([\d.]+)"
    )
    last = None
    for m in pattern.finditer(wmagent_log):
        last = m
    if last:
        return {
            "pss_mb": int(last.group(1)) // 1024,
            "rss_mb": int(last.group(2)) // 1024,
            "pcpu": float(last.group(3)),
            "pmem": float(last.group(4)),
        }
    return {}


def collect_error_lines(wmagent_log):
    """Collect all ERROR and CRITICAL lines for unclassified detection."""
    lines = []
    for line in wmagent_log.split("\n"):
        if ":ERROR:" in line or ":CRITICAL:" in line:
            # Strip timestamp for dedup
            stripped = re.sub(r"^\d{4}-\d{2}-\d{2}\s+\d{2}:\d{2}:\d{2},\d+:", "", line)
            lines.append(stripped.strip())
    return lines


# ---------------------------------------------------------------------------
# Classification
# ---------------------------------------------------------------------------

def classify(steps, error_message, fjr_error, condor_stderr, wmagent_log):
    """Run rules against extracted data. Return (category, summary, matched, unclassified)."""

    # Build the primary exit code string for exit_code_check rules
    primary_step = None
    primary_code = 0
    for s in steps:
        if s.exit_code != 0 and s.exit_code != 99108:
            primary_step = s
            primary_code = s.exit_code
            break
    # If all steps are 99108 or 0, check for any non-zero
    if primary_step is None:
        for s in steps:
            if s.exit_code != 0:
                primary_step = s
                primary_code = s.exit_code
                break

    exit_code_text = f"ExitCode {primary_code}" if primary_code else ""

    # Map source names to text
    sources = {
        "error_message": error_message or "",
        "condor_stderr": condor_stderr or "",
        "fjr": json.dumps(fjr_error) if fjr_error else "",
        "wmagent_log": wmagent_log or "",
        "exit_code_check": exit_code_text,
    }

    matched = []
    for rule in sorted(RULES, key=lambda r: -r.priority):
        text = sources.get(rule.source, "")
        if text and rule.pattern.search(text):
            matched.append(rule)

    # Determine category from highest-priority match.
    # Skip cascading_skip as the primary category if a real error rule also matched,
    # since cascading failures are secondary to the root cause.
    if matched:
        best = matched[0]
        if best.name == "cascading_skip" and len(matched) > 1:
            best = matched[1]
        category = best.category
        summary_parts = [best.description]

        # Add error context
        if error_message:
            # Take first 2 meaningful lines
            msg_lines = [l.strip() for l in error_message.split("\n") if l.strip()]
            snippet = " | ".join(msg_lines[:3])
            if len(snippet) > 200:
                snippet = snippet[:200] + "..."
            summary_parts.append(snippet)
        elif fjr_error and fjr_error.get("detail"):
            detail = fjr_error["detail"]
            if len(detail) > 200:
                detail = detail[:200] + "..."
            summary_parts.append(detail)

        summary = ". ".join(summary_parts)
    else:
        category = FailureCategory.unknown
        if primary_code == 0:
            summary = "All cmsRun exit codes are 0 — possible log archival failure or stageout issue not captured in logs"
        else:
            summary = f"Unclassified failure (exit code {primary_code})"
        if error_message:
            msg_lines = [l.strip() for l in error_message.split("\n") if l.strip()]
            snippet = " | ".join(msg_lines[:2])
            if len(snippet) > 200:
                snippet = snippet[:200] + "..."
            summary += f": {snippet}"

    # Collect unclassified ERROR/CRITICAL lines
    all_errors = collect_error_lines(wmagent_log)
    matched_patterns = {r.pattern.pattern for r in matched}
    unclassified = []
    for line in all_errors:
        # Skip generic noise — these are common side-effects, not root causes
        if any(skip in line for skip in [
            "Cannot find report for step logArch",
            "storage statistics report parsing",
            "Could not find process ID file",
            "Not adding any storage performance",
            "aren't reading and writing data",
            "Error running cmsRun",
            "CMSDefaultHandler Diagnostic Handler",
            "Error message: An exception of category",  # covered by specific rules
            "Error message: None",  # covered by silent_failure
            "Error running command",  # covered by command_setup_failure
            "Attempting to kill step",  # covered by perfmon_kill
            "Error when grabbing output from",  # perfmon noise
            "Error in CMSSW step",  # perfmon noise
        ]):
            continue
        # Check if any matched rule covers this line
        covered = False
        for r in matched:
            if r.pattern.search(line):
                covered = True
                break
        if not covered and line not in unclassified:
            unclassified.append(line)

    return category, summary, [r.name for r in matched], primary_step, unclassified


# ---------------------------------------------------------------------------
# Analysis orchestration
# ---------------------------------------------------------------------------

def analyze_job(tar_path):
    """Analyze a single job archive."""
    analysis = JobAnalysis(archive_path=str(tar_path))

    # Parse metadata from path
    workflow, task, job_id, retry = parse_metadata_from_path(tar_path)
    analysis.workflow = workflow
    analysis.task = task
    analysis.job_id = job_id
    analysis.retry = retry

    # Extract primary log
    wmagent_log = extract_file(tar_path, "wmagentJob.log")
    if not wmagent_log:
        analysis.summary = "Could not extract wmagentJob.log"
        analysis.category = "unknown"
        return analysis

    # Parse
    analysis.owner = parse_metadata_from_log(wmagent_log)
    steps = parse_exit_codes(wmagent_log)
    analysis.steps = [{"name": s.name, "exit_code": s.exit_code, "desc": s.exit_code_desc}
                      for s in steps]

    error_message = parse_error_message(wmagent_log)
    analysis.error_message = error_message

    # Find primary failing step for FJR extraction
    primary_step_name = None
    for s in steps:
        if s.exit_code != 0 and s.exit_code != 99108:
            primary_step_name = s.name
            break
    if primary_step_name is None:
        for s in steps:
            if s.exit_code != 0:
                primary_step_name = s.name
                break

    # Extract FJR for failing step
    fjr_error = None
    if primary_step_name:
        fjr_path = f"job/WMTaskSpace/{primary_step_name}/FrameworkJobReport.xml"
        fjr_xml = extract_file(tar_path, fjr_path)
        fjr_error = parse_fjr_error(fjr_xml)

    # Extract condor_stderr
    condor_stderr_text = extract_file(tar_path, "_condor_stderr")
    condor_stderr = parse_condor_stderr(condor_stderr_text)

    # Performance
    analysis.performance = parse_performance(wmagent_log)

    # Classify
    category, summary, matched_rules, primary_step, unclassified = classify(
        steps, error_message, fjr_error, condor_stderr, wmagent_log
    )
    analysis.category = category.value
    analysis.summary = summary
    analysis.matched_rules = matched_rules
    analysis.unclassified_lines = unclassified

    if primary_step:
        analysis.primary_step = primary_step.name
        analysis.primary_exit_code = primary_step.exit_code
        analysis.primary_exit_desc = primary_step.exit_code_desc

    return analysis


# ---------------------------------------------------------------------------
# Job selection
# ---------------------------------------------------------------------------

def quick_scan_exit_code(tar_path):
    """Quickly extract the primary exit code from an archive."""
    try:
        with tarfile.open(tar_path, "r:gz") as tf:
            try:
                f = tf.extractfile("wmagentJob.log")
                if f is None:
                    return None
                # Read in chunks, looking for exit code lines
                content = f.read().decode("utf-8", errors="replace")
                # Find step-specific exit codes
                pattern = re.compile(
                    r"Chirp_WMCore_cmsRun\d+_ExitCode\s+(\d+)"
                )
                for m in pattern.finditer(content):
                    code = int(m.group(1))
                    if code != 0 and code != 99108:
                        return code
                # Fallback: any non-zero
                for m in pattern.finditer(content):
                    code = int(m.group(1))
                    if code != 0:
                        return code
            except KeyError:
                pass
    except (tarfile.TarError, OSError):
        pass
    return None


def select_jobs(log_dir, n=10, sample_size=300):
    """Select diverse failed jobs by sampling and grouping by exit code."""
    log_dir = Path(log_dir)
    all_archives = list(log_dir.rglob("*.tar.gz"))

    if not all_archives:
        print(f"No .tar.gz files found in {log_dir}", file=sys.stderr)
        return []

    # Sample a subset for quick scanning
    if len(all_archives) > sample_size:
        sample = random.sample(all_archives, sample_size)
    else:
        sample = all_archives

    print(f"Scanning {len(sample)} of {len(all_archives)} archives for exit codes...",
          file=sys.stderr)

    # Group by exit code
    by_code = {}
    for path in sample:
        code = quick_scan_exit_code(path)
        if code is not None:
            by_code.setdefault(code, []).append(path)

    if not by_code:
        print("No failed jobs found in sample", file=sys.stderr)
        return []

    print(f"Found {len(by_code)} distinct exit codes in failed jobs", file=sys.stderr)

    # Pick one from each distinct code, ordered by code frequency (rarest first)
    selected = []
    codes_by_rarity = sorted(by_code.keys(), key=lambda c: len(by_code[c]))

    for code in codes_by_rarity:
        if len(selected) >= n:
            break
        selected.append(random.choice(by_code[code]))

    # Fill remaining slots from codes with most files
    if len(selected) < n:
        codes_by_freq = sorted(by_code.keys(), key=lambda c: -len(by_code[c]))
        for code in codes_by_freq:
            remaining = [p for p in by_code[code] if p not in selected]
            for p in remaining:
                if len(selected) >= n:
                    break
                selected.append(p)
            if len(selected) >= n:
                break

    return selected[:n]


# ---------------------------------------------------------------------------
# Output formatting
# ---------------------------------------------------------------------------

def format_text(analyses):
    """Format analyses as human-readable text."""
    lines = []
    # Summary header
    cat_counts = {}
    for a in analyses:
        cat_counts[a.category] = cat_counts.get(a.category, 0) + 1
    cat_str = ", ".join(f"{k}={v}" for k, v in sorted(cat_counts.items()))

    lines.append(f"=== Log Analysis Report ===")
    lines.append(f"Analyzed: {len(analyses)} jobs | Categories: {cat_str}")
    lines.append("")

    for i, a in enumerate(analyses, 1):
        lines.append(f"--- Job {i}/{len(analyses)} ---")
        lines.append(f"Archive:  {a.archive_path}")
        lines.append(f"Workflow: {a.workflow}")
        lines.append(f"Task:     {a.task}")
        lines.append(f"JobID:    {a.job_id} | Retry: {a.retry} | Owner: {a.owner}")

        if a.steps:
            step_strs = [f"{s['name']}={s['exit_code']}" for s in a.steps]
            lines.append(f"Steps:    {', '.join(step_strs)}")

        if a.primary_step:
            lines.append(
                f"Primary:  {a.primary_step} | Exit: {a.primary_exit_code} "
                f"({a.primary_exit_desc})"
            )

        lines.append(f"Category: {a.category}")
        lines.append(f"Summary:  {a.summary}")

        if a.matched_rules:
            lines.append(f"Rules:    {', '.join(a.matched_rules)}")

        if a.performance:
            perf = a.performance
            lines.append(
                f"Perf:     PSS={perf.get('pss_mb', '?')}MB "
                f"RSS={perf.get('rss_mb', '?')}MB "
                f"CPU={perf.get('pcpu', '?')}%"
            )

        if a.error_message:
            # Show first few lines of error message
            msg_lines = a.error_message.split("\n")
            preview = "\n          ".join(msg_lines[:5])
            if len(msg_lines) > 5:
                preview += "\n          ..."
            lines.append(f"Error:    {preview}")

        lines.append("")

    # Unclassified patterns section
    all_unclassified = []
    for a in analyses:
        if a.unclassified_lines:
            for line in a.unclassified_lines:
                if line not in all_unclassified:
                    all_unclassified.append(line)

    if all_unclassified:
        lines.append("=== Unclassified Error Patterns ===")
        lines.append("(These ERROR/CRITICAL lines matched no classification rule)")
        lines.append("")
        for line in all_unclassified[:30]:
            lines.append(f"  {line}")
        if len(all_unclassified) > 30:
            lines.append(f"  ... and {len(all_unclassified) - 30} more")
        lines.append("")

    return "\n".join(lines)


def format_json(analyses):
    """Format analyses as JSON."""
    data = []
    for a in analyses:
        d = {
            "archive_path": a.archive_path,
            "workflow": a.workflow,
            "task": a.task,
            "job_id": a.job_id,
            "retry": a.retry,
            "owner": a.owner,
            "steps": a.steps,
            "primary_step": a.primary_step,
            "primary_exit_code": a.primary_exit_code,
            "primary_exit_desc": a.primary_exit_desc,
            "category": a.category,
            "summary": a.summary,
            "matched_rules": a.matched_rules,
            "error_message": a.error_message,
            "unclassified_lines": a.unclassified_lines,
            "performance": a.performance,
        }
        data.append(d)
    return json.dumps(data, indent=2)


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def main():
    parser = argparse.ArgumentParser(
        description="Analyze production job failure logs",
    )
    parser.add_argument(
        "--log-dir",
        default="/mnt/shared/logs/last_day/PRODUCTION",
        help="Local mirror directory with tar.gz archives",
    )
    parser.add_argument(
        "--n", type=int, default=10,
        help="Number of jobs to analyze (default: 10)",
    )
    parser.add_argument(
        "--json", action="store_true", dest="json_output",
        help="Output JSON instead of text",
    )
    parser.add_argument(
        "--files", nargs="+",
        help="Analyze specific tar.gz files instead of sampling",
    )
    args = parser.parse_args()

    # Select jobs
    if args.files:
        archives = [Path(f) for f in args.files]
    else:
        archives = select_jobs(args.log_dir, n=args.n)

    if not archives:
        print("No archives to analyze.", file=sys.stderr)
        sys.exit(1)

    # Analyze
    analyses = []
    for i, path in enumerate(archives, 1):
        print(f"Analyzing {i}/{len(archives)}: {path.name}...", file=sys.stderr)
        analysis = analyze_job(str(path))
        analyses.append(analysis)

    # Output
    if args.json_output:
        print(format_json(analyses))
    else:
        print(format_text(analyses))


if __name__ == "__main__":
    main()
