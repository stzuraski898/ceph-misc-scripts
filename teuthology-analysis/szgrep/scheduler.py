"""
szgrep.scheduler
~~~~~~~~~~~~~~~~
L1 → L2 thread allocation.

Given a list of :class:`JobLog` objects (each describing one job's log file and
its size), this module decides how many L2 worker threads each job should
receive.

Algorithm
---------
1. Jobs with ``size_bytes == 0`` (no log) receive 0 threads.
2. Jobs are classified as **large** (≥ ``LARGE_FILE_RELATIVE_THRESHOLD`` × max
   log size) or **small** (below that threshold).
3. Every large job is guaranteed ``MIN_THREADS_PER_LOG`` thread(s).
4. Small jobs receive 0 extra threads from the L2 budget (they finish quickly
   single-threaded through the normal L1 path).
5. All *remaining* threads after the minimum guarantees are distributed
   proportionally to ``size_bytes`` among large jobs only, with a hard cap of
   ``MAX_THREADS_PER_LOG`` per job.  Threads freed by the cap are recycled
   iteratively until stable.

This means a 1.7 GB log surrounded by a few 380 MB logs and many tiny logs
aggressively receives the bulk of the L2 budget rather than having it diluted
across every active job.

The weighting function is pluggable (``weight_fn`` parameter) so that we can
switch from linear byte weighting to ``sqrt`` or ``log2`` weighting once we
have empirical scan-rate measurements without touching the rest of the
scheduler.
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from pathlib import Path
from typing import Callable


# ---------------------------------------------------------------------------
# Tunable constants
# ---------------------------------------------------------------------------

MIN_THREADS_PER_LOG: int           = 1
MAX_THREADS_PER_LOG: int           = 16

# A job whose log is at least this fraction of the largest log in the run is
# considered "large" and eligible to receive extra L2 threads.  Jobs below
# this threshold receive 0 extra threads — they are cheap enough that running
# them single-threaded costs negligible wall-clock time.
LARGE_FILE_RELATIVE_THRESHOLD: float = 0.05   # 5 % of the largest log


# ---------------------------------------------------------------------------
# Data types
# ---------------------------------------------------------------------------

@dataclass
class JobLog:
    """Summary produced by an L1 worker after inspecting its job directory.

    The L1 worker simply reports the log path and its size; it does not decide
    how many L2 threads it will receive.

    Attributes
    ----------
    job_id:
        Opaque identifier (typically the numeric teuthology job number as a str).
    log_path:
        Path to the log file, or *None* if no log was found.
    size_bytes:
        File size in bytes, or 0 if there is no log.
    """

    job_id: str
    log_path: "Path | None"
    size_bytes: int


@dataclass
class Allocation:
    """Thread allocation decision for one job.

    Attributes
    ----------
    job_id:
        Matches :attr:`JobLog.job_id`.
    log_size:
        Byte size of the log (0 for no-log jobs).
    l2_threads:
        Number of L2 worker threads assigned to this job.  0 means the job
        either has no log or is skipped for grep.
    """

    job_id: str
    log_size: int
    l2_threads: int


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------

def allocate_l2_threads(
    jobs: list[JobLog],
    total_threads: int,
    *,
    min_threads: int = MIN_THREADS_PER_LOG,
    max_threads: int = MAX_THREADS_PER_LOG,
    large_file_threshold: float = LARGE_FILE_RELATIVE_THRESHOLD,
    weight_fn: Callable[[int], float] | None = None,
) -> dict[str, int]:
    """Allocate L2 threads across *jobs* and return a ``{job_id: n_threads}`` map.

    Parameters
    ----------
    jobs:
        List of :class:`JobLog` objects.
    total_threads:
        Total L2 thread budget shared across all jobs.
    min_threads:
        Minimum threads guaranteed to every **large** job.
    max_threads:
        Hard cap on threads per job.
    large_file_threshold:
        A job is "large" if its ``size_bytes`` ≥ this fraction of the maximum
        log size in the run (default: 0.05 = 5 %).  Only large jobs receive
        L2 threads; the rest run single-threaded through the L1 path.
    weight_fn:
        Optional callable ``(size_bytes) -> float`` used when distributing the
        remaining threads proportionally.  Defaults to ``lambda s: s`` (linear
        byte weighting — aggressive concentration on large files).  Pass
        ``math.sqrt`` for a gentler curve.

    Returns
    -------
    dict[str, int]
        ``{job_id: thread_count}``.  Jobs with no log or below the size
        threshold have ``thread_count == 0`` / ``1`` respectively.
    """
    if weight_fn is None:
        weight_fn = lambda s: float(s)  # linear — aggressively favours large files

    result: dict[str, int] = {}

    # ------------------------------------------------------------------ #
    # Step 1 — partition: zero-size, small, large
    # ------------------------------------------------------------------ #
    active = [j for j in jobs if j.size_bytes > 0]
    for j in jobs:
        if j.size_bytes == 0:
            result[j.job_id] = 0

    if not active:
        return result

    max_size = max(j.size_bytes for j in active)
    threshold_bytes = large_file_threshold * max_size

    large = [j for j in active if j.size_bytes >= threshold_bytes]
    small = [j for j in active if j.size_bytes <  threshold_bytes]

    # Small jobs always get exactly 1 thread (L1 path, no L2 budget consumed)
    for j in small:
        result[j.job_id] = 1

    if not large:
        # Degenerate: every active job is "small"; give 1 each
        for j in active:
            result[j.job_id] = 1
        return result

    # ------------------------------------------------------------------ #
    # Step 2 — assign minimum guarantee to large jobs
    # ------------------------------------------------------------------ #
    n_large    = len(large)
    guaranteed = n_large * min_threads

    if total_threads <= guaranteed:
        # Budget too tight — give min_threads to the biggest, 0 to the rest
        large_sorted = sorted(large, key=lambda j: j.size_bytes, reverse=True)
        can_afford   = total_threads // min_threads
        for j in large_sorted[:can_afford]:
            result[j.job_id] = min_threads
        for j in large_sorted[can_afford:]:
            result[j.job_id] = 1   # at least 1 even if over budget
        return result

    alloc: dict[str, int] = {j.job_id: min_threads for j in large}
    remaining = total_threads - guaranteed

    # ------------------------------------------------------------------ #
    # Step 3 — distribute remaining threads proportionally among large jobs,
    # applying the per-job cap iteratively until stable.
    # ------------------------------------------------------------------ #
    capped: set[str] = set()

    for _iteration in range(n_large + 1):
        uncapped = [j for j in large if j.job_id not in capped]
        if not uncapped or remaining <= 0:
            break

        total_weight = sum(weight_fn(j.size_bytes) for j in uncapped)
        if total_weight <= 0:
            share = remaining // len(uncapped)
            for j in uncapped:
                alloc[j.job_id] += share
            break

        # Proportional fractional allocation
        extras: dict[str, float] = {
            j.job_id: remaining * weight_fn(j.size_bytes) / total_weight
            for j in uncapped
        }

        # Floor, then give fractional remainder to the largest contributors
        floored: dict[str, int]  = {jid: int(v) for jid, v in extras.items()}
        leftover = remaining - sum(floored.values())
        order = sorted(extras, key=lambda jid: extras[jid] - floored[jid], reverse=True)
        for jid in order[:leftover]:
            floored[jid] += 1

        overflow = 0
        for j in uncapped:
            jid = j.job_id
            alloc[jid] += floored[jid]
            if alloc[jid] >= max_threads:
                overflow     += alloc[jid] - max_threads
                alloc[jid]    = max_threads
                capped.add(jid)

        remaining = overflow

    result.update(alloc)
    return result


def allocation_report(
    jobs: list[JobLog],
    allocations: dict[str, int],
) -> list[str]:
    """Return human-readable lines describing the allocation."""
    lines = ["L2 thread allocation:"]
    for j in sorted(jobs, key=lambda x: x.size_bytes, reverse=True):
        n = allocations.get(j.job_id, 0)
        if j.size_bytes:
            size_str = f"{j.size_bytes / 1024**2:8.1f} MB"
        else:
            size_str = "         N/A"
        lines.append(f"  job {j.job_id:<12} {size_str}  -> {n} L2 thread(s)")
    return lines
