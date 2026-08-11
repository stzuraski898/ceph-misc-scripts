#!/usr/bin/env python3
"""
teuthology-analyze.py

Combined script that:
  1. Scans a teuthology run directory for failed/dead jobs, greps their
     teuthology.log files for error keywords, and writes an extraction report.
  2. Fetches the known-issues wiki from tracker.ceph.com and matches each
     failed job against the known-issues list, writing a second report.

Both output files land in sample_data/<tracker_issue_id>/ where the tracker
issue number is discovered automatically by searching tracker.ceph.com for an
issue whose subject contains the QA branch embedded in the run name.  If the
lookup fails, the run name itself is used as the folder name.

Usage:
    python3 teuthology-analyze.py <run_name> [options]
    python3 teuthology-analyze.py --tracker-issue 78862 [options]

    <run_name>   The run sub-directory name, e.g.
                 skanta-2026-08-04_02:37:56-rados-wip-bharath4-testing-2026-08-04-0439-distro-default-trial
                 May also be a full path to the run directory.
                 Omit when using --tracker-issue.

Options:
    --base-dir DIR       Root directory that contains run sub-dirs
                         (default: /home/steven/trial_remote/trial200)
    --context N          Lines of context before/after each match (default: 10)
    --keywords K,K,..    Comma-separated keywords to search for
                         (default: Traceback,Error,Fault,Exception,AssertionError)
    --statuses S,S,..    Job statuses to include (default: fail,dead)
    --workers N          Max parallel job threads (default: 32).
                         For I/O-bound runs this is automatically reduced; see
                         --io-slots for the controlling mechanism.
    --io-slots N         Total I/O weight budget shared across all concurrent
                         grepping threads (default: 8).  Each job consumes a
                         number of slots proportional to its log-file size
                         (minimum 1, maximum --io-slots).  This prevents large
                         files from saturating the disk when grepped in parallel.
    --branch BRANCH      Wiki branch page to fetch: main, tentacle, or umbrella
                         (default: main)
    --api-key KEY        Redmine API key for tracker.ceph.com
                         (can also be set via REDMINE_API_KEY env var)
    --wiki-cache FILE    Use a locally cached wiki text file instead of fetching
                         from the tracker (useful offline / CI)
    --update-wiki        Force a refresh of the local wiki cache before running,
                         regardless of age
    --output-dir DIR     Base output directory (default: sample_data/).
                         The tracker issue sub-folder is created automatically.
    --tracker-project PROJECT
                         Redmine project to search for the QA run issue
                         (default: rados)
"""

import argparse
import json
import os
import re
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Tuple

import yaml  # PyYAML — already present in any teuthology environment

# szgrep lives alongside this script
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from szgrep import szgrep as _szgrep, GrepResult, Block  # noqa: E402
from szgrep.scheduler import (  # noqa: E402
    JobLog,
    allocate_l2_threads,
    allocation_report,
    MAX_THREADS_PER_LOG,
    LARGE_FILE_RELATIVE_THRESHOLD,
)

# ---------------------------------------------------------------------------
# Defaults
# ---------------------------------------------------------------------------
DEFAULT_BASE_DIR        = "/home/steven/trial_remote/trial200"
DEFAULT_SAMPLE_DATA_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "sample_data")
DEFAULT_WIKI_DIR        = os.path.join(DEFAULT_SAMPLE_DATA_DIR, "wiki")
DEFAULT_CONTEXT         = 10
DEFAULT_KEYWORDS        = ["Traceback", "Error", "Fault", "Exception", "AssertionError"]
DEFAULT_STATUSES        = {"fail", "dead"}
DEFAULT_WORKERS          = 32
DEFAULT_L2_THREADS       = 32   # total L2 thread budget shared across all jobs
DEFAULT_TRACKER_PROJECT  = "rados"

# If storage throughput (measured before allocating L2 threads) is below this
# value, it is assumed to be NFS/slow and all jobs are run with l2_threads=1.
# Sequential reads avoid concurrent-seek thrashing on the network mount.
NFS_THROUGHPUT_THRESHOLD_MBS = 20.0   # MB/s
NFS_PROBE_BYTES              = 4 * 1024 * 1024   # 4 MB read for the speed probe
TRACKER_BASE_URL        = "https://tracker.ceph.com"
DEFAULT_PULPITO_BASE    = "http://pulpito-pulpito.apps.pok.os.sepia.ceph.com"
WIKI_CACHE_MAX_AGE_DAYS = 7

SEPARATOR = "-" * 38


# ---------------------------------------------------------------------------
# Timing bookkeeping
# ---------------------------------------------------------------------------

@dataclass
class TimingRecord:
    """Thread-safe store for all timing observations."""
    # Per-job grep wall-clock (job_id -> seconds)
    job_grep_times: Dict[int, float]        = field(default_factory=dict)
    # Per-job L2 threads used (job_id -> int)
    job_l2_threads: Dict[int, int]          = field(default_factory=dict)
    # Per-job szgrep throughput bytes/s (job_id -> float)
    job_throughput: Dict[int, float]        = field(default_factory=dict)
    # Arbitrary named stage times (stage -> seconds)
    stage_times: Dict[str, float]           = field(default_factory=dict)
    _lock: threading.Lock                   = field(default_factory=threading.Lock, repr=False)

    def record_job(self, job_id: int, elapsed: float) -> None:
        with self._lock:
            self.job_grep_times[job_id] = elapsed

    def record_job_l2(self, job_id: int, threads: int, bps: float = 0.0) -> None:
        with self._lock:
            self.job_l2_threads[job_id] = threads
            self.job_throughput[job_id] = bps

    def record_stage(self, name: str, elapsed: float) -> None:
        with self._lock:
            self.stage_times[name] = elapsed

    def total_grep_seconds(self) -> float:
        return sum(self.job_grep_times.values())

    def summary_lines(self) -> List[str]:
        lines = []
        lines.append("=== Timing Summary ===")

        if self.stage_times:
            lines.append("\nPipeline stages:")
            for name, secs in self.stage_times.items():
                lines.append(f"  {name:<40s} {secs:8.2f}s")

        if self.job_grep_times:
            sorted_jobs = sorted(self.job_grep_times.items(), key=lambda x: -x[1])
            lines.append(
                f"\nPer-job grep times  "
                f"(sum={self.total_grep_seconds():.2f}s, "
                f"sorted slowest-first):"
            )
            for jid, secs in sorted_jobs:
                l2 = self.job_l2_threads.get(jid, 1)
                bps = self.job_throughput.get(jid, 0.0)
                bps_str = f"{bps/1024**2:.1f} MB/s" if bps else "n/a"
                lines.append(
                    f"  job {jid:<10} {secs:8.2f}s  "
                    f"[l2-threads={l2}, throughput={bps_str}]"
                )

        total_wall = self.stage_times.get("total")
        if total_wall:
            grep_sum = self.total_grep_seconds()
            grep_pct = (grep_sum / total_wall * 100) if total_wall else 0
            lines.append(
                f"\nGrep sum vs wall-clock: "
                f"{grep_sum:.2f}s (sum) / {total_wall:.2f}s (wall) "
                f"— parallelism factor {grep_sum/total_wall:.1f}x  "
                f"({grep_pct:.1f}% of wall)"
            )

        lines.append("=" * 22)
        return lines


# Global timing record for the run
TIMING = TimingRecord()


# ---------------------------------------------------------------------------
# Tracker lookup
# ---------------------------------------------------------------------------

_QA_BRANCH_RE = re.compile(
    r"-(wip-[^-]+(?:-[^-]+)*?)(?:-distro|-default|$)"
)


def _find_qa_branch(run_name: str) -> Optional[str]:
    """Extract the QA branch identifier from a run name."""
    m = _QA_BRANCH_RE.search(run_name)
    return m.group(1) if m else None


def lookup_tracker_issue(run_name: str, api_key: Optional[str],
                         project: str = DEFAULT_TRACKER_PROJECT) -> Optional[str]:
    """Search tracker.ceph.com for an issue that mentions the QA branch."""
    qa_branch = _find_qa_branch(run_name)
    if not qa_branch:
        print(f"WARNING: Could not extract QA branch from run name '{run_name}'",
              file=sys.stderr)
        return None

    url = (
        f"{TRACKER_BASE_URL}/search.json"
        f"?q={urllib.request.quote(qa_branch)}&issues=1&titles_only=0&scope=all&limit=1"
    )
    req = urllib.request.Request(url)
    if api_key:
        req.add_header("X-Redmine-API-Key", api_key)

    print(f"Searching tracker for QA branch '{qa_branch}'...", file=sys.stderr)
    try:
        with urllib.request.urlopen(req, timeout=15) as resp:
            data = json.loads(resp.read())
    except urllib.error.HTTPError as exc:
        print(f"WARNING: Tracker lookup returned HTTP {exc.code}: {exc.reason}",
              file=sys.stderr)
        return None
    except urllib.error.URLError as exc:
        print(f"WARNING: Tracker lookup network error: {exc.reason}", file=sys.stderr)
        return None

    results = data.get("results", [])
    if not results:
        print(f"WARNING: No tracker issue found for '{qa_branch}'", file=sys.stderr)
        return None

    first    = results[0]
    issue_id = str(first["id"])
    print(f"  Found tracker issue #{issue_id}: {first.get('title', '')[:80]}",
          file=sys.stderr)
    return issue_id


def fetch_issue_qa_branch(issue_id: str, api_key: Optional[str]) -> Optional[str]:
    """Fetch a tracker issue by ID and return the QA Runs branch string."""
    url = f"{TRACKER_BASE_URL}/issues/{issue_id}.json"
    req = urllib.request.Request(url)
    if api_key:
        req.add_header("X-Redmine-API-Key", api_key)

    print(f"Fetching tracker issue #{issue_id}...", file=sys.stderr)
    try:
        with urllib.request.urlopen(req, timeout=15) as resp:
            data = json.loads(resp.read())
    except urllib.error.HTTPError as exc:
        print(f"WARNING: Tracker returned HTTP {exc.code}: {exc.reason}", file=sys.stderr)
        return None
    except urllib.error.URLError as exc:
        print(f"WARNING: Tracker network error: {exc.reason}", file=sys.stderr)
        return None

    issue = data.get("issue", {})

    for cf in issue.get("custom_fields", []):
        if cf.get("id") == 27 and cf.get("value"):
            branch = cf["value"].strip()
            print(f"  QA branch: {branch}", file=sys.stderr)
            return branch

    subject = issue.get("subject", "")
    m = re.match(r"^([^\(]+)", subject)
    if m:
        branch = m.group(1).strip()
        print(f"  QA branch (from subject): {branch}", file=sys.stderr)
        return branch

    print(f"WARNING: Could not extract QA branch from issue #{issue_id}", file=sys.stderr)
    return None


def find_run_dir_for_branch(qa_branch: str, base_dir: str) -> Optional[str]:
    """Scan base_dir for a run sub-directory whose name contains qa_branch."""
    try:
        entries = os.listdir(base_dir)
    except OSError as exc:
        print(f"ERROR: Cannot list base directory: {exc}", file=sys.stderr)
        return None

    matches = [e for e in entries if qa_branch in e and
               os.path.isdir(os.path.join(base_dir, e))]
    if not matches:
        return None

    matches.sort()
    if len(matches) > 1:
        print(f"  Multiple run dirs found for '{qa_branch}'; using: {matches[-1]}",
              file=sys.stderr)
    return matches[-1]


def resolve_output_dir(run_name: str, api_key: Optional[str], tracker_project: str,
                       base_sample_dir: str, issue_id: Optional[str] = None) -> Tuple[str, str]:
    """Return the per-run output directory path."""
    if issue_id is None:
        issue_id = lookup_tracker_issue(run_name, api_key, tracker_project)
    folder  = issue_id if issue_id else run_name
    out_dir = os.path.join(base_sample_dir, folder)
    os.makedirs(out_dir, exist_ok=True)
    return out_dir, folder


# ---------------------------------------------------------------------------
# Part 1 — error extraction
# ---------------------------------------------------------------------------

def find_log(job_dir: str) -> Optional[str]:
    """Return the path to teuthology.log (plain preferred, .gz fallback)."""
    plain = os.path.join(job_dir, "teuthology.log")
    gz    = os.path.join(job_dir, "teuthology.log.gz")
    if os.path.exists(plain):
        return plain
    if os.path.exists(gz):
        return gz
    return None


def load_summary(job_dir: str) -> Optional[dict]:
    """Load summary.yaml; return dict or None on failure."""
    path = os.path.join(job_dir, "summary.yaml")
    if not os.path.exists(path):
        return None
    with open(path) as fh:
        try:
            return yaml.safe_load(fh) or {}
        except yaml.YAMLError:
            return None




def _check_job_dir(entry: str, run_dir: str, statuses: set) -> Optional[Tuple[int, dict]]:
    """Load one job's summary; return (job_id, summary) if it matches, else None."""
    job_dir = os.path.join(run_dir, entry)
    if not os.path.isdir(job_dir):
        return None
    summary = load_summary(job_dir)
    if summary is None:
        return None
    if "status" not in summary:
        job_status = "fail" if summary.get("success") is False else "pass"
    else:
        job_status = summary.get("status", "unknown")
    if job_status in statuses:
        return (int(entry), summary)
    return None


def collect_failed_jobs(run_dir: str, statuses: set) -> List[Tuple[int, dict]]:
    """Walk run_dir for job sub-directories (numeric names) that match *statuses*.

    summary.yaml files are loaded in parallel (thread-per-job) because on NFS
    each open+read can take hundreds of milliseconds and serialising them was
    the dominant cost (63s for ~200 jobs).
    """
    t0 = time.perf_counter()
    try:
        entries = [e for e in os.listdir(run_dir) if e.isdigit()]
    except OSError as exc:
        print(f"ERROR: Cannot list run directory: {exc}", file=sys.stderr)
        TIMING.record_stage("collect_failed_jobs", time.perf_counter() - t0)
        return []

    failed: List[Tuple[int, dict]] = []
    with ThreadPoolExecutor(max_workers=min(len(entries), 64)) as ex:
        futures = {ex.submit(_check_job_dir, e, run_dir, statuses): e for e in entries}
        for fut in as_completed(futures):
            result = fut.result()
            if result is not None:
                failed.append(result)

    failed.sort(key=lambda t: t[0])
    TIMING.record_stage("collect_failed_jobs", time.perf_counter() - t0)
    return failed


def _build_job_logs(
    failed_jobs: List[Tuple[int, dict]],
    run_dir: str,
) -> List[JobLog]:
    """Build a :class:`JobLog` for every failed job by stat-ing their log files."""
    from pathlib import Path as _Path
    job_logs = []
    for job_id, _ in failed_jobs:
        log_path_str = find_log(os.path.join(run_dir, str(job_id)))
        if log_path_str:
            size = os.path.getsize(log_path_str)
            job_logs.append(JobLog(str(job_id), _Path(log_path_str), size))
        else:
            job_logs.append(JobLog(str(job_id), None, 0))
    return job_logs


def _format_extraction_job(job_id: int, summary: dict,
                             blocks: Optional[List[str]], error: Optional[str]) -> List[str]:
    """Return a list of text chunks for one job entry."""
    chunks = [f"Job {job_id}\n\n"]
    if error:
        chunks.append(error + "\n")
    elif not blocks:
        chunks.append("(no keyword matches found in log)\n")
    else:
        for block in blocks:
            chunks.append(block + "\n")
            chunks.append("....\n")
    for f in ("description", "duration", "failure_reason",
              "flavor", "owner", "status", "success"):
        if f in summary:
            chunks.append(f"{f}: {summary[f]}\n")
    chunks.append(SEPARATOR + "\n\n")
    return chunks


def _probe_storage_speed(log_path: str) -> float:
    """Return the read throughput in MB/s for the filesystem holding *log_path*.

    Reads NFS_PROBE_BYTES of raw data via dd and times the result.
    Returns 0.0 on any error (treated as unknown — no throttle applied).
    """
    probe_bytes = min(NFS_PROBE_BYTES, os.path.getsize(log_path))
    if probe_bytes == 0:
        return 0.0
    cmd = [
        "dd", f"if={log_path}", "bs=65536",
        "iflag=count_bytes", f"count={probe_bytes}",
        "of=/dev/null", "status=none",
    ]
    t0 = time.perf_counter()
    try:
        r = subprocess.run(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    except FileNotFoundError:
        return 0.0
    elapsed = time.perf_counter() - t0
    if r.returncode != 0 or elapsed <= 0:
        return 0.0
    return (probe_bytes / elapsed) / 1024**2


def _process_job(
    job_id: int,
    summary: dict,
    run_dir: str,
    pattern: str,
    context: int,
    l2_threads: int,
) -> Tuple[int, dict, Optional[List[str]], Optional[str], float]:
    """Extract error blocks for a single job using szgrep.

    Returns (job_id, summary, blocks, error, job_elapsed).
    """
    t0       = time.perf_counter()
    job_dir  = os.path.join(run_dir, str(job_id))
    log_path = find_log(job_dir)

    if log_path is None:
        elapsed = time.perf_counter() - t0
        TIMING.record_job(job_id, elapsed)
        TIMING.record_job_l2(job_id, 0)
        return (job_id, summary, None, "(no teuthology.log found)", elapsed)

    # .gz files: fall back to single-threaded zgrep (szgrep needs plain text)
    if log_path.endswith(".gz"):
        blocks, grep_elapsed = _zgrep_fallback(log_path, pattern, context)
        job_elapsed = time.perf_counter() - t0
        TIMING.record_job(job_id, grep_elapsed)
        TIMING.record_job_l2(job_id, 1)
        if blocks is None:
            return (job_id, summary, None, f"(could not read {log_path})", job_elapsed)
        return (job_id, summary, blocks, None, job_elapsed)

    t_grep = time.perf_counter()
    grep_result = _szgrep(
        log_path, pattern,
        threads=l2_threads,
        context=context,
    )
    grep_elapsed = time.perf_counter() - t_grep

    blocks: List[str] = [b.text for b in grep_result.blocks]

    job_elapsed = time.perf_counter() - t0
    bps = grep_result.stats.bytes_per_second if grep_result.stats else 0.0
    TIMING.record_job(job_id, grep_elapsed)
    TIMING.record_job_l2(job_id, l2_threads, bps)

    return (job_id, summary, blocks, None, job_elapsed)


def _zgrep_fallback(
    log_path: str,
    pattern: str,
    context: int,
) -> Tuple[Optional[List[str]], float]:
    """Single-threaded zgrep for .gz files (szgrep requires plain text)."""
    cmd = ["zgrep", "-E", "-C", str(context), pattern, log_path]
    t0 = time.perf_counter()
    try:
        result = subprocess.run(
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            errors="replace",
        )
    except FileNotFoundError as exc:
        elapsed = time.perf_counter() - t0
        print(f"WARNING: {exc}", file=sys.stderr)
        return None, elapsed
    elapsed = time.perf_counter() - t0
    if result.returncode == 2:
        print(f"WARNING: zgrep error on {log_path}: {result.stderr.strip()}", file=sys.stderr)
        return None, elapsed
    raw = result.stdout if result.returncode != 1 else ""
    blocks = []
    for segment in re.split(r"(?m)^--$", raw):
        segment = segment.strip()
        if segment:
            blocks.append(segment)
    return blocks, elapsed


def run_extraction(run_dir: str, run_name: str, statuses: set, keywords: List[str],
                   context: int, workers: int, l2_threads: int):
    """Generator — yields text chunks for the extraction report."""
    t0_extraction = time.perf_counter()

    failed_jobs = collect_failed_jobs(run_dir, statuses)
    total = len(failed_jobs)

    if not failed_jobs:
        msg = f"No jobs with status {statuses} found under {run_dir}\n"
        print(msg.rstrip(), file=sys.stderr)
        yield msg
        return

    pattern = "|".join(re.escape(k) for k in keywords)

    # Inspect log sizes and build the L2 allocation plan
    t0 = time.perf_counter()
    job_log_list = _build_job_logs(failed_jobs, run_dir)
    TIMING.record_stage("measure_log_sizes", time.perf_counter() - t0)

    # ------------------------------------------------------------------
    # Storage speed probe: read a small prefix of the largest log to
    # determine whether the filesystem is NFS/slow before allocating L2.
    # On NFS (< threshold), force l2_threads=1 for all jobs — sequential
    # reads saturate NFS bandwidth; concurrent seeks from multiple workers
    # on the same file thrash the mount and are slower, not faster.
    # ------------------------------------------------------------------
    largest_log = max(
        (j for j in job_log_list if j.log_path and j.size_bytes > 0),
        key=lambda j: j.size_bytes, default=None,
    )
    is_nfs = False
    if largest_log and largest_log.log_path:
        t0 = time.perf_counter()
        probe_mbs = _probe_storage_speed(str(largest_log.log_path))
        TIMING.record_stage("storage_probe", time.perf_counter() - t0)
        if probe_mbs > 0:
            is_nfs = probe_mbs < NFS_THROUGHPUT_THRESHOLD_MBS
            tag = " [NFS/slow — capping L2=1]" if is_nfs else " [fast storage]"
            print(
                f"  Storage probe: {probe_mbs:.0f} MB/s on "
                f"{largest_log.log_path.name}{tag}",
                file=sys.stderr,
            )

    # Spare L1 slots (idle CPUs when fewer jobs than workers) boost L2 budget.
    # On NFS, the entire L2 budget is 1-per-job regardless.
    spare_l1     = max(0, workers - total)
    effective_l2 = 1 if is_nfs else (l2_threads + spare_l1)

    t0 = time.perf_counter()
    l2_alloc = allocate_l2_threads(job_log_list, total_threads=effective_l2)
    TIMING.record_stage("allocate_l2_threads", time.perf_counter() - t0)

    for line in allocation_report(job_log_list, l2_alloc):
        print(line, file=sys.stderr)
    if is_nfs:
        extra_note = " [NFS mode: l2=1 per job]"
    else:
        extra_note = f", +{spare_l1} spare L1 slots = {effective_l2} effective" if spare_l1 else ""
    print(f"  (l2-threads budget={l2_threads}{extra_note}, L1 workers={workers})\n", file=sys.stderr)

    print(
        f"Found {total} failed/dead job(s) — "
        f"L1-workers={workers}, L2-threads={effective_l2}"
        + (" (NFS)" if is_nfs else f" (budget={l2_threads})"),
        file=sys.stderr,
    )

    yield f"Run: {run_name}\n"
    yield f"Failed/dead jobs: {total}\n"
    yield f"Keywords: {', '.join(keywords)}\n"
    yield f"Context lines: +/- {context}\n"
    yield "\n"

    # Output order is numeric job_id (for stable, human-readable reports).
    # Submission order is largest-log-first so big jobs start immediately and
    # don't get stuck behind small jobs that finish quickly.
    size_map      = {j.job_id: j.size_bytes for j in job_log_list}
    ordered_ids   = [job_id for job_id, _ in failed_jobs]
    summary_map   = {job_id: summary for job_id, summary in failed_jobs}
    submit_order  = sorted(failed_jobs, key=lambda t: size_map.get(str(t[0]), 0), reverse=True)
    next_idx      = 0
    pending: dict = {}
    completed     = [0]
    total_hits    = [0]
    progress_lock = threading.Lock()

    with ThreadPoolExecutor(max_workers=workers) as executor:
        futures = {
            executor.submit(
                _process_job,
                job_id, summary, run_dir, pattern, context,
                l2_alloc.get(str(job_id), 1),
            ): job_id
            for job_id, summary in submit_order
        }

        for future in as_completed(futures):
            job_id, summary, blocks, error, job_elapsed = future.result()
            pending[job_id] = (blocks, error)

            hits = len(blocks) if blocks else 0
            with progress_lock:
                completed[0] += 1
                total_hits[0] += hits
                status_str = f"{hits} hit(s)" if not error else f"ERROR: {error}"
                l2 = l2_alloc.get(str(job_id), 1)
                print(
                    f"  [{completed[0]}/{total}] job {job_id} — "
                    f"{status_str}  ({job_elapsed:.2f}s, l2-threads={l2})",
                    file=sys.stderr,
                )

            while next_idx < total and ordered_ids[next_idx] in pending:
                emit_id   = ordered_ids[next_idx]
                blks, err = pending.pop(emit_id)
                yield from _format_extraction_job(emit_id, summary_map[emit_id], blks, err)
                next_idx += 1

    extraction_elapsed = time.perf_counter() - t0_extraction
    TIMING.record_stage("extraction_total", extraction_elapsed)

    print(
        f"\nDone — {total} job(s) analyzed, {total_hits[0]} total match block(s) found  "
        f"(wall-clock: {extraction_elapsed:.2f}s, "
        f"grep sum: {TIMING.total_grep_seconds():.2f}s)",
        file=sys.stderr,
    )


# ---------------------------------------------------------------------------
# Part 2 — known-issues matching
# ---------------------------------------------------------------------------

WIKI_JSON_URLS = {
    "main":     f"{TRACKER_BASE_URL}/projects/rados/wiki/MAIN.json",
    "tentacle": f"{TRACKER_BASE_URL}/projects/rados/wiki/tentacle.json",
    "umbrella": f"{TRACKER_BASE_URL}/projects/rados/wiki/umbrella.json",
}

WIKI_PAGE_URLS = {
    "main":     f"{TRACKER_BASE_URL}/projects/rados/wiki/MAIN",
    "tentacle": f"{TRACKER_BASE_URL}/projects/rados/wiki/tentacle",
    "umbrella": f"{TRACKER_BASE_URL}/projects/rados/wiki/umbrella",
}

_ISSUE_LINE_RE = re.compile(
    r"(?P<ids>\[.*?\])?"
    r"\s*-?\s*"
    r"(?P<url>https?://tracker\.ceph\.com/issues/(?P<issue_id>\d+))"
    r"\s*-\s*"
    r"(?P<desc>.+)"
)
_JOB_ID_RE     = re.compile(r"['\"](\d+)['\"]")
_JOB_HEADER_RE = re.compile(r"^Job (\d+)\s*$")
_META_FIELD_RE = re.compile(
    r"^(description|failure_reason|status|duration|owner|success):\s*(.*)$"
)


def fetch_wiki(branch: str, api_key: Optional[str]) -> str:
    """Fetch the wiki page text for `branch`.  Returns the raw text or raises."""
    url = WIKI_JSON_URLS.get(branch)
    if not url:
        raise ValueError(f"Unknown branch '{branch}'. Choose: {list(WIKI_JSON_URLS)}")

    req = urllib.request.Request(url)
    if api_key:
        req.add_header("X-Redmine-API-Key", api_key)

    try:
        with urllib.request.urlopen(req, timeout=15) as resp:
            data = json.loads(resp.read())
            return data["wiki_page"]["text"]
    except urllib.error.HTTPError as exc:
        if exc.code == 401:
            raise RuntimeError(
                "Tracker returned 401 Unauthorized.\n"
                "Provide a Redmine API key via --api-key or "
                "the REDMINE_API_KEY environment variable.\n"
                "Alternatively, use --wiki-cache with a local copy."
            ) from exc
        raise RuntimeError(f"HTTP {exc.code} fetching wiki: {exc.reason}") from exc
    except urllib.error.URLError as exc:
        raise RuntimeError(f"Network error fetching wiki: {exc.reason}") from exc


def _wiki_cache_path(branch: str) -> str:
    return os.path.join(DEFAULT_WIKI_DIR, f"{branch}.txt")


def _wiki_cache_is_stale(branch: str) -> bool:
    path = _wiki_cache_path(branch)
    if not os.path.exists(path):
        return True
    age_days = (time.time() - os.path.getmtime(path)) / 86400
    return age_days > WIKI_CACHE_MAX_AGE_DAYS


def _refresh_wiki_cache(branch: str, api_key: Optional[str]) -> None:
    update_script = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                                 "update-known-issues-wiki.py")
    cmd = [sys.executable, update_script, "--branch", branch]
    if api_key:
        cmd += ["--api-key", api_key]

    print(f"  Wiki cache for '{branch}' is stale — refreshing...", file=sys.stderr)
    result = subprocess.run(cmd, stderr=subprocess.PIPE, text=True)
    if result.returncode != 0:
        print(f"  WARNING: Wiki cache refresh failed:\n{result.stderr.strip()}",
              file=sys.stderr)
    else:
        for line in result.stderr.splitlines():
            print(f"  {line}", file=sys.stderr)


def load_wiki(branch: str, api_key: Optional[str], cache_path: Optional[str]) -> str:
    """Return wiki text from cache file, auto-refreshing if stale."""
    t0 = time.perf_counter()
    if cache_path:
        with open(cache_path, encoding="utf-8", errors="replace") as fh:
            text = fh.read()
        TIMING.record_stage("load_wiki", time.perf_counter() - t0)
        return text

    if _wiki_cache_is_stale(branch):
        _refresh_wiki_cache(branch, api_key)

    local = _wiki_cache_path(branch)
    if os.path.exists(local):
        with open(local, encoding="utf-8", errors="replace") as fh:
            text = fh.read()
        TIMING.record_stage("load_wiki", time.perf_counter() - t0)
        return text

    print(f"  Falling back to live fetch for '{branch}'...", file=sys.stderr)
    text = fetch_wiki(branch, api_key)
    TIMING.record_stage("load_wiki", time.perf_counter() - t0)
    return text


def parse_known_issues(wiki_text: str) -> List[dict]:
    """Parse wiki text into a list of issue dicts."""
    t0     = time.perf_counter()
    issues = []
    for line in wiki_text.splitlines():
        m = _ISSUE_LINE_RE.search(line)
        if not m:
            continue
        job_ids = set(_JOB_ID_RE.findall(m.group("ids") or ""))
        issues.append({
            "issue_id": m.group("issue_id"),
            "url":      m.group("url"),
            "job_ids":  job_ids,
            "desc":     m.group("desc").strip(),
        })
    TIMING.record_stage("parse_known_issues", time.perf_counter() - t0)
    return issues


def parse_extraction_report(path: str) -> List[dict]:
    """Parse the extracted-errors text file into a list of job dicts."""
    t0      = time.perf_counter()
    jobs    = []
    current = None

    with open(path, encoding="utf-8", errors="replace") as fh:
        for line in fh:
            line = line.rstrip("\n")

            m = _JOB_HEADER_RE.match(line)
            if m:
                if current:
                    jobs.append(current)
                current = {
                    "job_id":         m.group(1),
                    "failure_reason": "",
                    "description":    "",
                    "error_text":     [],
                }
                continue

            if current is None:
                continue

            if line.startswith(SEPARATOR):
                continue

            meta = _META_FIELD_RE.match(line)
            if meta:
                field_name, value = meta.group(1), meta.group(2)
                if field_name in ("failure_reason", "description"):
                    current[field_name] = value
            else:
                current["error_text"].append(line)

    if current:
        jobs.append(current)

    for job in jobs:
        job["error_text"] = "\n".join(job["error_text"])

    TIMING.record_stage("parse_extraction_report", time.perf_counter() - t0)
    return jobs


def _issue_matches_job(issue: dict, job: dict) -> bool:
    if job["job_id"] in issue["job_ids"]:
        return True
    needle = issue["desc"][:120].lower()
    if not needle:
        return False
    haystack = (job["failure_reason"] + "\n" + job["error_text"]).lower()
    return needle in haystack


def match_jobs_to_issues(jobs: List[dict],
                          issues: List[dict]) -> Tuple[dict, List[str]]:
    t0        = time.perf_counter()
    matched   = {}
    unmatched = []

    for job in jobs:
        hits = [iss for iss in issues if _issue_matches_job(iss, job)]
        seen, unique_hits = set(), []
        for iss in hits:
            if iss["issue_id"] not in seen:
                seen.add(iss["issue_id"])
                unique_hits.append(iss)
        if unique_hits:
            matched[job["job_id"]] = unique_hits
        else:
            unmatched.append(job["job_id"])

    TIMING.record_stage("match_jobs_to_issues", time.perf_counter() - t0)
    return matched, unmatched


def build_issues_report(jobs: List[dict], matched: dict, unmatched: List[str],
                         branch: str, extraction_path: str,
                         qa_issue_id: Optional[str] = None,
                         pulpito_url: Optional[str] = None) -> str:
    t0    = time.perf_counter()
    lines = []
    lines.append("# Generated by teuthology-analyze.py")
    lines.append(f"# Errors file : {extraction_path}")
    lines.append(f"# Wiki branch : {branch}")
    if qa_issue_id:
        lines.append(f"# QA Tracker  : {TRACKER_BASE_URL}/issues/{qa_issue_id}")
    lines.append(f"# Wiki page   : {WIKI_PAGE_URLS[branch]}")
    if pulpito_url:
        lines.append(f"# Pulpito     : {pulpito_url}")
    lines.append(
        f"# Total jobs  : {len(jobs)}  |  "
        f"matched: {len(matched)}  |  needs investigation: {len(unmatched)}"
    )
    lines.append("")
    lines.append("Failures, unrelated:")
    lines.append("")

    n = 1

    issue_groups: dict = {}
    for job in jobs:
        jid = job["job_id"]
        if jid not in matched:
            continue
        for iss in matched[jid]:
            iid = iss["issue_id"]
            if iid not in issue_groups:
                issue_groups[iid] = {"issue": iss, "job_ids": []}
            issue_groups[iid]["job_ids"].append(jid)

    for iid, group in issue_groups.items():
        iss     = group["issue"]
        ids_str = ", ".join(f"'{j}'" for j in group["job_ids"])
        lines.append(f"{n}. [{ids_str}] - {iss['url']} - {iss['desc']}")
        n += 1

    if matched and unmatched:
        lines.append("")

    if unmatched:
        lines.append("# --- needs investigation (no matching known issue) ---")
        for job in jobs:
            jid = job["job_id"]
            if jid not in unmatched:
                continue
            reason = job["failure_reason"] or "(unknown failure reason)"
            lines.append(f"{n}. ['{jid}'] - ??? - {reason}")
            n += 1

    lines.append("")
    TIMING.record_stage("build_issues_report", time.perf_counter() - t0)
    return "\n".join(lines)


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Extract errors from failed teuthology jobs and match them "
            "against tracker.ceph.com known issues.  Outputs two report files "
            "under sample_data/<tracker_issue_id>/."
        )
    )
    input_group = parser.add_mutually_exclusive_group(required=True)
    input_group.add_argument("run_name", nargs="?", default=None,
        help="Run sub-directory name or full path to the run directory")
    input_group.add_argument("--tracker-issue", metavar="ID",
        help="Tracker issue number (e.g. 78862); run name is resolved automatically")
    parser.add_argument("--base-dir", default=DEFAULT_BASE_DIR,
        help=f"Root directory containing run sub-dirs (default: {DEFAULT_BASE_DIR})")
    parser.add_argument("--context", type=int, default=DEFAULT_CONTEXT,
        help=f"Lines of context around each match (default: {DEFAULT_CONTEXT})")
    parser.add_argument("--keywords", default=",".join(DEFAULT_KEYWORDS),
        help="Comma-separated keywords to search for")
    parser.add_argument("--statuses", default=",".join(sorted(DEFAULT_STATUSES)),
        help="Comma-separated job statuses to include (default: dead,fail)")
    parser.add_argument("--workers", type=int, default=DEFAULT_WORKERS,
        help=f"Max parallel L1 job threads (default: {DEFAULT_WORKERS})")
    parser.add_argument("--l2-threads", type=int, default=DEFAULT_L2_THREADS,
        help=(
            f"Total L2 thread budget shared across all jobs (default: {DEFAULT_L2_THREADS}). "
            "Distributed proportionally to log-file size via szgrep.scheduler. "
            "Large logs get more threads; small logs get 1."
        ))
    parser.add_argument("--branch", default="main", choices=list(WIKI_JSON_URLS),
        help="Wiki branch to check against (default: main)")
    parser.add_argument("--api-key", default=None,
        help="Redmine API key (or set REDMINE_API_KEY env var)")
    parser.add_argument("--wiki-cache", default=None,
        help="Local file containing wiki text (skips network fetch)")
    parser.add_argument("--output-dir", default=DEFAULT_SAMPLE_DATA_DIR,
        help=f"Base output directory (default: {DEFAULT_SAMPLE_DATA_DIR})")
    parser.add_argument("--tracker-project", default=DEFAULT_TRACKER_PROJECT,
        help=f"Redmine project to search for QA run issue (default: {DEFAULT_TRACKER_PROJECT})")
    parser.add_argument("--pulpito-base", default=DEFAULT_PULPITO_BASE,
        help=f"Base URL for Pulpito (default: {DEFAULT_PULPITO_BASE})")
    parser.add_argument("--update-wiki", action="store_true",
        help="Force a refresh of the local wiki cache before running, regardless of age")
    # Keep --io-slots as a hidden alias so existing scripts don't break
    parser.add_argument("--io-slots", type=int, default=None,
        help=argparse.SUPPRESS)
    return parser.parse_args()


# ---------------------------------------------------------------------------
# Run-data capture
# ---------------------------------------------------------------------------

_RUN_DATA_DIR = os.path.join(DEFAULT_SAMPLE_DATA_DIR, "!run-data")


def _next_run_path() -> str:
    """Return the next available run0.0N path in sample_data/!run-data/."""
    os.makedirs(_RUN_DATA_DIR, exist_ok=True)
    n = 1
    while True:
        candidate = os.path.join(_RUN_DATA_DIR, f"run 0.{n:02d}")
        if not os.path.exists(candidate):
            return candidate
        n += 1


class _Tee:
    """Write to two file-like objects simultaneously."""
    def __init__(self, primary, secondary) -> None:
        self._p = primary
        self._s = secondary

    def write(self, data: str) -> int:
        self._p.write(data)
        self._s.write(data)
        return len(data)

    def flush(self) -> None:
        self._p.flush()
        self._s.flush()

    def fileno(self):
        return self._p.fileno()

    @property
    def encoding(self):
        return getattr(self._p, "encoding", "utf-8")

    @property
    def errors(self):
        return getattr(self._p, "errors", "replace")

    def isatty(self):
        return self._p.isatty()


def main() -> None:
    t0_total = time.perf_counter()

    args     = parse_args()
    keywords = [k.strip() for k in args.keywords.split(",") if k.strip()]
    statuses = {s.strip() for s in args.statuses.split(",")  if s.strip()}
    api_key  = args.api_key or os.environ.get("REDMINE_API_KEY")

    known_issue_id: Optional[str] = None

    if args.tracker_issue:
        known_issue_id = args.tracker_issue
        t0 = time.perf_counter()
        qa_branch = fetch_issue_qa_branch(known_issue_id, api_key)
        TIMING.record_stage("fetch_issue_qa_branch", time.perf_counter() - t0)
        if not qa_branch:
            print("ERROR: Could not resolve QA branch from tracker issue", file=sys.stderr)
            sys.exit(1)
        t0 = time.perf_counter()
        run_name_found = find_run_dir_for_branch(qa_branch, args.base_dir)
        TIMING.record_stage("find_run_dir_for_branch", time.perf_counter() - t0)
        if not run_name_found:
            print(f"ERROR: No run directory found containing '{qa_branch}' "
                  f"under {args.base_dir}", file=sys.stderr)
            sys.exit(1)
        run_name = run_name_found
        run_dir  = os.path.join(args.base_dir, run_name)
    else:
        if os.path.isabs(args.run_name) or os.sep in args.run_name:
            run_dir  = args.run_name.rstrip(os.sep)
            run_name = os.path.basename(run_dir)
        else:
            run_name = args.run_name
            run_dir  = os.path.join(args.base_dir, run_name)

    if not os.path.isdir(run_dir):
        print(f"ERROR: Run directory not found: {run_dir}", file=sys.stderr)
        sys.exit(1)

    t0 = time.perf_counter()
    out_dir, folder = resolve_output_dir(
        run_name, api_key, args.tracker_project, args.output_dir,
        issue_id=known_issue_id,
    )
    TIMING.record_stage("resolve_output_dir", time.perf_counter() - t0)

    extraction_path = os.path.join(out_dir, "extracted_errors.txt")
    issues_path     = os.path.join(out_dir, "known_issues_report.txt")
    # --io-slots is a legacy alias for --l2-threads
    l2_threads = args.io_slots if args.io_slots is not None else args.l2_threads

    # Open run-data capture file and tee stderr into it for the rest of the run
    run_data_path = _next_run_path()
    _run_fh = open(run_data_path, "w", encoding="utf-8", errors="replace")
    _orig_stderr = sys.stderr
    sys.stderr = _Tee(sys.stderr, _run_fh)
    print(f"Run data: {run_data_path}", file=sys.stderr)
    print(f"Output directory: {out_dir}", file=sys.stderr)
    print(f"Threading: L1-workers={args.workers}, L2-threads={l2_threads}", file=sys.stderr)

    # ------------------------------------------------------------------
    # Step 1 — extract errors
    # ------------------------------------------------------------------
    print("\n=== Step 1: Extracting errors from job logs ===", file=sys.stderr)
    print(f"Writing extraction report to: {extraction_path}", file=sys.stderr)
    t0 = time.perf_counter()
    with open(extraction_path, "w") as out:
        for chunk in run_extraction(
            run_dir, run_name, statuses, keywords,
            args.context, args.workers, l2_threads,
        ):
            out.write(chunk)
    TIMING.record_stage("step1_write_extraction", time.perf_counter() - t0)

    # ------------------------------------------------------------------
    # Step 2 — match against known issues
    # ------------------------------------------------------------------
    print("\n=== Step 2: Matching against known issues ===", file=sys.stderr)
    if args.update_wiki and not args.wiki_cache:
        t0 = time.perf_counter()
        _refresh_wiki_cache(args.branch, api_key)
        TIMING.record_stage("refresh_wiki_cache", time.perf_counter() - t0)

    print(f"Loading wiki ({args.branch})...", file=sys.stderr)
    try:
        wiki_text = load_wiki(args.branch, api_key, args.wiki_cache)
    except RuntimeError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        sys.exit(1)

    issues = parse_known_issues(wiki_text)
    print(f"  Parsed {len(issues)} known issue(s) from wiki", file=sys.stderr)

    jobs = parse_extraction_report(extraction_path)
    print(f"  Found {len(jobs)} job(s) in extraction report", file=sys.stderr)

    matched, unmatched = match_jobs_to_issues(jobs, issues)
    print(f"  Matched: {len(matched)}  Unmatched: {len(unmatched)}", file=sys.stderr)

    pulpito_url = f"{args.pulpito_base}/{run_name}/detail"
    report = build_issues_report(
        jobs, matched, unmatched, args.branch, extraction_path,
        qa_issue_id=folder if folder.isdigit() else None,
        pulpito_url=pulpito_url,
    )

    t0 = time.perf_counter()
    print(f"Writing known-issues report to: {issues_path}", file=sys.stderr)
    with open(issues_path, "w") as fh:
        fh.write(report)
    TIMING.record_stage("write_issues_report", time.perf_counter() - t0)

    # Write the issues report to both stdout and the run-data file
    print(report)
    print(report, file=_run_fh)

    # ------------------------------------------------------------------
    # Step 3 — Bob fuzzy review of unmatched failures
    # ------------------------------------------------------------------
    if unmatched:
        print("\n=== Step 3: Bob review of unmatched failures ===", file=sys.stderr)
        t0 = time.perf_counter()
        bob_review_script = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                                         "teuthology-bob-review.py")
        cmd = [sys.executable, bob_review_script, issues_path,
               "--branch", args.branch]
        if args.wiki_cache:
            cmd += ["--wiki-cache", args.wiki_cache]
        result = subprocess.run(cmd, text=True)
        TIMING.record_stage("bob_review", time.perf_counter() - t0)
        if result.returncode != 0:
            print("WARNING: Bob review exited with a non-zero status", file=sys.stderr)
    else:
        print("\n=== Step 3: Skipping Bob review (no unmatched failures) ===",
              file=sys.stderr)

    # ------------------------------------------------------------------
    # Timing summary
    # ------------------------------------------------------------------
    TIMING.record_stage("total", time.perf_counter() - t0_total)
    print("\n", file=sys.stderr)
    for line in TIMING.summary_lines():
        print(line, file=sys.stderr)

    # Close capture file and restore stderr
    sys.stderr = _orig_stderr
    _run_fh.close()
    print(f"Run data written to: {run_data_path}", file=sys.stderr)


if __name__ == "__main__":
    main()
