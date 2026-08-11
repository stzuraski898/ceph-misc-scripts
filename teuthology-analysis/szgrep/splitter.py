"""
szgrep.splitter
~~~~~~~~~~~~~~~
Divide a large file into roughly equal byte ranges that are then aligned to
newline boundaries.

Design principles
-----------------
* Scheduling is proportional to **bytes**: we seek directly to N evenly-spaced
  byte offsets without reading the whole file first.
* Correctness is based on **line boundaries**: each chunk's real start/end is
  snapped to the nearest newline so no line is silently dropped.
* Deduplication is ownership-based: every chunk knows its ``owned_start`` /
  ``owned_end`` byte range.  A match is only emitted when its ``byte_offset``
  falls inside the owned range.  The ``scan_start`` / ``scan_end`` extend
  ``overlap_lines`` lines beyond the owned boundary so that a match that straddles
  a chunk seam is still found by at least one worker.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path


@dataclass
class Chunk:
    """Describes one unit of work handed to an L2 worker.

    Attributes
    ----------
    worker_id:
        Zero-based index within the szgrep call.
    owned_start:
        Byte offset of the first character this worker **owns**.
        Matches with ``byte_offset < owned_start`` are discarded.
    owned_end:
        Byte offset of the first character that belongs to the **next** worker
        (or EOF).  Matches with ``byte_offset >= owned_end`` are discarded,
        except for the last chunk where owned_end == file_size.
    scan_start:
        Byte offset where the worker **begins reading** (may be before
        owned_start to catch multi-line context).
    scan_end:
        Byte offset where the worker **stops reading** (may be after owned_end
        for the same reason).
    """

    worker_id: int
    owned_start: int
    owned_end: int
    scan_start: int
    scan_end: int


# ---------------------------------------------------------------------------
# Internal helpers
# ---------------------------------------------------------------------------

def _find_next_newline(fh, pos: int, file_size: int) -> int:
    """Return the byte offset of the character immediately after the next '\\n'
    at or after *pos*, or *file_size* if the rest of the file has no newline."""
    if pos >= file_size:
        return file_size
    fh.seek(pos)
    # Read in small blocks to avoid loading huge amounts into memory when
    # seeking near the middle of a 4 GB file.
    block = 4096
    while pos < file_size:
        chunk = fh.read(min(block, file_size - pos))
        if not chunk:
            break
        nl = chunk.find(b"\n")
        if nl != -1:
            return pos + nl + 1  # position right after the newline
        pos += len(chunk)
    return file_size


def _read_lines_backward(fh, from_byte: int, n_lines: int) -> int:
    """Return a byte offset that is (at most) *n_lines* complete lines before
    *from_byte*.

    We scan backward in chunks, counting newlines, until we have found
    *n_lines* newlines or we reach the start of the file.
    """
    if from_byte <= 0 or n_lines <= 0:
        return max(0, from_byte)

    pos = from_byte
    found = 0
    block = 4096
    buf = b""

    while pos > 0 and found < n_lines:
        read_size = min(block, pos)
        pos -= read_size
        fh.seek(pos)
        new_data = fh.read(read_size)
        buf = new_data + buf
        # Count newlines from right-to-left inside what we've accumulated
        # (we only care about the last `n_lines` so we can stop early)
        for i in range(len(buf) - 1, -1, -1):
            if buf[i] == ord(b"\n"):
                found += 1
                if found == n_lines:
                    return pos + i + 1  # byte after the n_lines-th newline from right

    return 0  # reached beginning of file


def _read_lines_forward(fh, from_byte: int, n_lines: int, file_size: int) -> int:
    """Return a byte offset that is (at most) *n_lines* complete lines after
    *from_byte* (exclusive — the returned offset is the start of the first
    line that was NOT consumed).
    """
    if n_lines <= 0 or from_byte >= file_size:
        return from_byte

    pos = from_byte
    found = 0
    block = 4096

    fh.seek(pos)
    while pos < file_size and found < n_lines:
        data = fh.read(min(block, file_size - pos))
        if not data:
            break
        for i, byte in enumerate(data):
            if byte == ord(b"\n"):
                found += 1
                if found == n_lines:
                    return pos + i + 1
        pos += len(data)

    return file_size


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------

def split_file(
    path: Path | str,
    threads: int,
    overlap_lines: int = 20,
) -> list[Chunk]:
    """Split *path* into *threads* :class:`Chunk` objects.

    Parameters
    ----------
    path:
        Path to the file to split.
    threads:
        Number of workers to create.  If the file is empty or *threads* is 1
        a single chunk covering the entire file is returned.
    overlap_lines:
        Each chunk's ``scan_start`` / ``scan_end`` is extended by this many
        lines beyond its ownership boundary.  The overlap ensures that a match
        exactly at a boundary is seen by at least one worker.

    Returns
    -------
    list[Chunk]
        Exactly *threads* chunks (may be fewer if the file is shorter than
        *threads* bytes).  Chunks are sorted by ``owned_start``.
    """
    path = Path(path)
    file_size = os.path.getsize(path)

    if file_size == 0 or threads <= 1:
        return [Chunk(
            worker_id=0,
            owned_start=0,
            owned_end=file_size,
            scan_start=0,
            scan_end=file_size,
        )]

    # Clamp threads to file_size so we never create empty-owned chunks
    threads = min(threads, file_size)

    # ------------------------------------------------------------------
    # Step 1 – compute raw byte boundaries (evenly spaced)
    # ------------------------------------------------------------------
    raw_boundaries: list[int] = []
    chunk_size = file_size // threads
    for i in range(threads):
        raw_boundaries.append(i * chunk_size)
    raw_boundaries.append(file_size)  # sentinel

    # ------------------------------------------------------------------
    # Step 2 – snap each interior boundary to the next newline
    # ------------------------------------------------------------------
    with open(path, "rb") as fh:
        snapped: list[int] = [0]
        for raw in raw_boundaries[1:-1]:  # skip 0 and file_size
            snapped.append(_find_next_newline(fh, raw, file_size))
        snapped.append(file_size)

        # ------------------------------------------------------------------
        # Step 3 – build Chunk objects with overlap
        # ------------------------------------------------------------------
        chunks: list[Chunk] = []
        for i in range(threads):
            owned_start = snapped[i]
            owned_end   = snapped[i + 1]

            if owned_start >= owned_end:
                # Degenerate chunk (e.g. file has fewer lines than threads)
                # Merge into previous chunk rather than creating a zero-width one.
                if chunks:
                    prev = chunks[-1]
                    chunks[-1] = Chunk(
                        worker_id=prev.worker_id,
                        owned_start=prev.owned_start,
                        owned_end=owned_end,
                        scan_start=prev.scan_start,
                        scan_end=prev.scan_end,
                    )
                continue

            scan_start = _read_lines_backward(fh, owned_start, overlap_lines)
            scan_end   = _read_lines_forward(fh, owned_end, overlap_lines, file_size)

            chunks.append(Chunk(
                worker_id=len(chunks),
                owned_start=owned_start,
                owned_end=owned_end,
                scan_start=scan_start,
                scan_end=scan_end,
            ))

    return chunks
