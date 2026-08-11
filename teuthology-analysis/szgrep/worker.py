"""
szgrep.worker
~~~~~~~~~~~~~
L2 worker: grep one :class:`~szgrep.splitter.Chunk` of a file.

Performance design
------------------
Python never touches file content.  grep does all I/O and pattern matching.

Single worker / full-file:
  grep -E -n -b [-C N] PATTERN FILE
  One sequential pass.  The OS/NFS client handles read-ahead.  Fastest path.

Multi-worker / partial chunk:
  dd if=FILE bs=65536 iflag=skip_bytes,count_bytes skip=S count=N \\
    | grep -E -n -b [-C N] PATTERN
  dd extracts the byte range at block speed; grep -b offsets are relative
  to the pipe start, so we add chunk.scan_start to get absolute offsets.

Context lines:
  When context > 0, grep -C context is passed.  grep emits separator-delimited
  blocks of (context + match + context) lines directly.  We parse those blocks
  rather than doing a second seek-based pass over the file.

GNU coreutils dd ≥ 8.16 supports iflag=skip_bytes,count_bytes on Linux.
We probe for it once at import time; fall back to seek-based Python reader.
"""

from __future__ import annotations

import subprocess
import re as _re
from pathlib import Path

from .result import Match, Block
from .splitter import Chunk


_GREP_ERROR_RC = 2
_CONTEXT_SEPARATOR = b"--"


def _probe_dd_iflag() -> bool:
    try:
        r = subprocess.run(
            ["dd", "if=/dev/null", "bs=1", "iflag=skip_bytes,count_bytes",
             "skip=0", "count=0", "status=none"],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        return r.returncode == 0
    except FileNotFoundError:
        return False


_DD_IFLAG_AVAILABLE: bool = _probe_dd_iflag()


def process_chunk(
    path: Path | str,
    chunk: Chunk,
    pattern: str,
    context: int = 0,
) -> list[Block]:
    """Grep *chunk*'s scan range and return :class:`Block` objects.

    Parameters
    ----------
    path:
        Path to the plain-text log file.
    chunk:
        Scan range and ownership range for this worker.
    pattern:
        Extended regex (ERE) passed to ``grep -E``.
    context:
        Lines of context before/after each match (``grep -C``).  When > 0
        the returned :class:`Block` objects contain the full context window.

    Returns
    -------
    list[Block]
        Blocks sorted by first_byte_offset, within the chunk's owned range.
    """
    path = Path(path)
    scan_len = chunk.scan_end - chunk.scan_start
    if scan_len <= 0:
        return []

    is_full_file = (chunk.scan_start == 0 and chunk.scan_end >= path.stat().st_size)
    grep_args = _build_grep_args(pattern, context)

    if is_full_file:
        return _grep_full_file(path, chunk, grep_args, context)
    else:
        return _grep_range(path, chunk, grep_args, context, scan_len)


# ---------------------------------------------------------------------------
# grep invocation helpers
# ---------------------------------------------------------------------------

def _build_grep_args(pattern: str, context: int) -> list[str]:
    args = ["grep", "-E", "-n", "-b"]
    if context > 0:
        args += ["-C", str(context)]
    args += ["--", pattern]
    return args


def _grep_full_file(
    path: Path, chunk: Chunk, grep_args: list[str], context: int
) -> list[Block]:
    """Run grep directly on the file path — fastest path, no pipes."""
    try:
        result = subprocess.run(
            grep_args + [str(path)],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
    except FileNotFoundError:
        return _python_grep_file(path, chunk, pattern=grep_args[-1], context=context)

    if result.returncode >= _GREP_ERROR_RC:
        return []
    if result.returncode == 1:
        return []

    return _parse_grep_output(result.stdout, chunk, offset_base=0, context=context)


def _grep_range(
    path: Path, chunk: Chunk, grep_args: list[str], context: int, scan_len: int
) -> list[Block]:
    """dd byte-range → grep pipeline."""
    if not _DD_IFLAG_AVAILABLE:
        return _python_grep_file(path, chunk, pattern=grep_args[-1], context=context)

    dd_cmd = [
        "dd", f"if={path}", "bs=65536",
        "iflag=skip_bytes,count_bytes",
        f"skip={chunk.scan_start}", f"count={scan_len}",
        "status=none",
    ]

    try:
        dd_proc = subprocess.Popen(
            dd_cmd, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
        )
        grep_proc = subprocess.Popen(
            grep_args, stdin=dd_proc.stdout,
            stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        )
        dd_proc.stdout.close()
        grep_out, _ = grep_proc.communicate()
        dd_proc.wait()
    except FileNotFoundError:
        return _python_grep_file(path, chunk, pattern=grep_args[-1], context=context)

    if grep_proc.returncode >= _GREP_ERROR_RC:
        return []
    if grep_proc.returncode == 1:
        return []

    return _parse_grep_output(grep_out, chunk, offset_base=chunk.scan_start, context=context)


# ---------------------------------------------------------------------------
# Output parser
# ---------------------------------------------------------------------------

def _parse_grep_output(
    raw: bytes,
    chunk: Chunk,
    offset_base: int,
    context: int,
) -> list[Block]:
    """Parse ``grep -n -b [-C N]`` output into :class:`Block` objects.

    Without -C: each output line is ``lineno:byte_offset:text``.
    With -C N:  groups of context+match+context lines, separated by ``--``.
                Context lines use ``-`` as the separator between byte_offset
                and text: ``lineno-byte_offset-text``.
                Match lines use ``:``:  ``lineno:byte_offset:text``.

    All byte_offsets are relative to the stream start (offset_base).
    """
    if context == 0:
        return _parse_match_lines(raw, chunk, offset_base)
    else:
        return _parse_context_blocks(raw, chunk, offset_base)


def _parse_match_lines(
    raw: bytes, chunk: Chunk, offset_base: int
) -> list[Block]:
    """Parse context=0 output: one match per line, format lineno:offset:text."""
    blocks: list[Block] = []
    for line in raw.splitlines():
        m = _parse_grep_line(line, separator=b":")
        if m is None:
            continue
        lineno, rel_offset, text = m
        abs_offset = offset_base + rel_offset
        if not _in_owned_range(abs_offset, chunk):
            continue
        blocks.append(Block(
            first_byte_offset=abs_offset,
            last_byte_offset=abs_offset,
            match_offsets=[abs_offset],
            text=text.decode("utf-8", errors="replace"),
        ))
    blocks.sort(key=lambda b: b.first_byte_offset)
    return blocks


def _parse_context_blocks(
    raw: bytes, chunk: Chunk, offset_base: int
) -> list[Block]:
    """Parse -C N output: groups separated by b'--' lines.

    A group is owned if *any* match line (``:``) within it falls in the
    chunk's owned range.  This prevents the same block being emitted by
    two adjacent workers when a match is near a boundary.
    """
    # Split on separator lines
    raw_groups = _split_on_separator(raw)
    blocks: list[Block] = []

    for group_lines in raw_groups:
        if not group_lines:
            continue

        text_lines: list[str] = []
        match_offsets: list[int] = []
        first_offset: int | None = None
        last_offset:  int | None = None
        owned = False

        for line in group_lines:
            # Match line: lineno:offset:text
            m = _parse_grep_line(line, separator=b":")
            if m is not None:
                lineno, rel_offset, text = m
                abs_offset = offset_base + rel_offset
                if first_offset is None:
                    first_offset = abs_offset
                last_offset = abs_offset
                text_lines.append(text.decode("utf-8", errors="replace"))
                match_offsets.append(abs_offset)
                if _in_owned_range(abs_offset, chunk):
                    owned = True
                continue

            # Context line: lineno-offset-text  (grep uses - as separator)
            m = _parse_grep_line(line, separator=b"-")
            if m is not None:
                lineno, rel_offset, text = m
                abs_offset = offset_base + rel_offset
                if first_offset is None:
                    first_offset = abs_offset
                last_offset = abs_offset
                text_lines.append(text.decode("utf-8", errors="replace"))
                continue

        if owned and text_lines and first_offset is not None:
            blocks.append(Block(
                first_byte_offset=first_offset,
                last_byte_offset=last_offset,
                match_offsets=match_offsets,
                text="\n".join(text_lines),
            ))

    blocks.sort(key=lambda b: b.first_byte_offset)
    return blocks


def _split_on_separator(raw: bytes) -> list[list[bytes]]:
    """Split grep -C output into groups of lines, splitting on '--' lines."""
    groups: list[list[bytes]] = []
    current: list[bytes] = []
    for line in raw.splitlines():
        if line == _CONTEXT_SEPARATOR:
            if current:
                groups.append(current)
                current = []
        else:
            current.append(line)
    if current:
        groups.append(current)
    return groups


def _parse_grep_line(
    line: bytes, separator: bytes
) -> "tuple[int, int, bytes] | None":
    """Parse a single grep -n -b output line.

    Format: ``<lineno><sep><byte_offset><sep><text>``
    where sep is b":" for match lines, b"-" for context lines.
    Returns (lineno, byte_offset, text) or None if unparseable.
    """
    # Find first separator (lineno ends here)
    s1 = line.find(separator)
    if s1 < 1:
        return None
    # Find second separator (byte_offset ends here)
    s2 = line.find(separator, s1 + 1)
    if s2 < 0:
        return None
    try:
        lineno     = int(line[:s1])
        rel_offset = int(line[s1 + 1 : s2])
    except ValueError:
        return None
    return lineno, rel_offset, line[s2 + 1:]


def _in_owned_range(abs_offset: int, chunk: Chunk) -> bool:
    if abs_offset < chunk.owned_start:
        return False
    if chunk.owned_end < chunk.scan_end and abs_offset >= chunk.owned_end:
        return False
    return True


# ---------------------------------------------------------------------------
# Pure-Python fallback (grep / dd unavailable)
# ---------------------------------------------------------------------------

def _python_grep_file(
    path: Path, chunk: Chunk, pattern: str, context: int
) -> list[Block]:
    """Seek-based Python fallback — reads only the scan region."""
    compiled = _re.compile(pattern.encode())
    # Collect all lines in range first, then build context windows
    line_data: list[tuple[int, bytes]] = []   # (byte_offset, line_bytes)
    match_indices: list[int] = []

    with open(path, "rb") as fh:
        fh.seek(chunk.scan_start)
        pos = chunk.scan_start
        while pos < chunk.scan_end:
            line_start = pos
            line_bytes = fh.readline()
            if not line_bytes:
                break
            pos += len(line_bytes)
            line_data.append((line_start, line_bytes.rstrip(b"\n")))
            if compiled.search(line_bytes):
                match_indices.append(len(line_data) - 1)

    blocks: list[Block] = []
    n = len(line_data)

    i = 0
    while i < len(match_indices):
        mi = match_indices[i]
        abs_offset = line_data[mi][0]
        if not _in_owned_range(abs_offset, chunk):
            i += 1
            continue

        # Merge all matches that fall in this context window
        win_start = max(0, mi - context)
        win_end   = min(n - 1, mi + context)
        j = i + 1
        while j < len(match_indices) and match_indices[j] <= win_end + context:
            win_end = min(n - 1, match_indices[j] + context)
            j += 1

        match_offsets = [line_data[match_indices[k]][0] for k in range(i, j)]
        text_lines    = [line_data[k][1].decode("utf-8", errors="replace")
                         for k in range(win_start, win_end + 1)]
        blocks.append(Block(
            first_byte_offset=line_data[win_start][0],
            last_byte_offset=line_data[win_end][0],
            match_offsets=match_offsets,
            text="\n".join(text_lines),
        ))
        i = j

    return blocks
