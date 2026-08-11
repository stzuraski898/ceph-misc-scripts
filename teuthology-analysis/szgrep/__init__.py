"""
szgrep
~~~~~~
Parallel grep for very large log files.

Public API
----------
szgrep(path, pattern, *, threads, overlap_lines, context) -> GrepResult
    Search *path* for *pattern* using *threads* parallel workers.
    When context > 0, each returned Block includes that many lines of
    surrounding context — grep handles this in a single pass with -C.

The companion scheduler lives in :mod:`szgrep.scheduler`.
"""

from __future__ import annotations

import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

from .result import Block, GrepResult, Match, SzgrepStats
from .splitter import split_file
from .worker import process_chunk

__all__ = [
    "szgrep",
    "Block",
    "GrepResult",
    "Match",
    "SzgrepStats",
]


def szgrep(
    path: Path | str,
    pattern: str,
    *,
    threads: int = 1,
    overlap_lines: int = 20,
    context: int = 0,
) -> GrepResult:
    """Search *path* for lines matching *pattern* using *threads* parallel workers.

    Parameters
    ----------
    path:
        Path to a plain-text log file.
    pattern:
        Extended regular expression (ERE) as accepted by ``grep -E``.
    threads:
        Number of L2 worker threads.  1 performs a simple single-pass grep.
    overlap_lines:
        Lines of overlap at each chunk boundary (used for multi-worker only).
    context:
        Lines of context before/after each match (``grep -C N``).  grep
        produces the context window in a single pass — no second file read.

    Returns
    -------
    GrepResult
        ``result.blocks`` sorted by ``first_byte_offset``, deduplicated.
        ``result.stats`` contains timing and throughput information.
    """
    path = Path(path)
    t0 = time.perf_counter()

    threads = max(1, threads)
    chunks  = split_file(path, threads, overlap_lines)

    if len(chunks) == 1:
        blocks = process_chunk(path, chunks[0], pattern, context=context)
    else:
        blocks = _parallel_grep(path, chunks, pattern, context)

    elapsed = time.perf_counter() - t0

    # Deduplicate exact duplicates (same first_byte_offset from overlap regions),
    # then merge adjacent/overlapping context windows that span chunk seams.
    seen: dict[int, Block] = {}
    for b in blocks:
        if b.first_byte_offset not in seen:
            seen[b.first_byte_offset] = b
    deduped = _merge_overlapping_blocks(sorted(seen.values(), key=lambda b: b.first_byte_offset))

    stats = SzgrepStats(
        file_size=chunks[-1].owned_end if chunks else 0,
        threads=len(chunks),
        elapsed_seconds=elapsed,
        blocks=len(deduped),
    )

    return GrepResult(blocks=deduped, stats=stats)


def _merge_overlapping_blocks(blocks: list[Block]) -> list[Block]:
    """Merge context blocks whose text ranges overlap or are adjacent.

    When the file is split across N workers, two workers whose chunks are
    adjacent may produce context windows that logically belong to the same
    block (because the match density is high enough for windows to overlap
    across the chunk seam).  This pass merges them after the fact.

    Merging is done by byte-range: if block B starts before block A ends
    (last_byte_offset), they are merged into a single block whose text is
    the union of their lines, deduped by re-reading from the already-decoded
    text strings.
    """
    if len(blocks) <= 1:
        return blocks

    merged: list[Block] = []
    cur = blocks[0]

    for nxt in blocks[1:]:
        # cur.last_byte_offset may be None for context=0 blocks
        cur_end = cur.last_byte_offset if cur.last_byte_offset is not None else cur.first_byte_offset
        if nxt.first_byte_offset <= cur_end:
            # Overlapping — merge by concatenating unique lines
            cur_lines = cur.text.splitlines()
            nxt_lines = nxt.text.splitlines()
            # Deduplicate while preserving order: keep nxt lines not already in cur
            seen_lines = set(cur_lines)
            extra = [l for l in nxt_lines if l not in seen_lines]
            merged_text = "\n".join(cur_lines + extra)
            merged_offsets = list(dict.fromkeys(cur.match_offsets + nxt.match_offsets))
            cur = Block(
                first_byte_offset=cur.first_byte_offset,
                last_byte_offset=max(cur_end, nxt.last_byte_offset or nxt.first_byte_offset),
                match_offsets=merged_offsets,
                text=merged_text,
            )
        else:
            merged.append(cur)
            cur = nxt

    merged.append(cur)
    return merged


def _parallel_grep(
    path: Path, chunks: list, pattern: str, context: int
) -> list[Block]:
    """Run process_chunk for all chunks in a thread pool and collect results."""
    all_blocks: list[Block] = []
    with ThreadPoolExecutor(max_workers=len(chunks)) as executor:
        futures = {
            executor.submit(process_chunk, path, chunk, pattern, context): chunk
            for chunk in chunks
        }
        for future in as_completed(futures):
            all_blocks.extend(future.result())
    return all_blocks
