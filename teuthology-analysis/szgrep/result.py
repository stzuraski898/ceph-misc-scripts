"""
szgrep.result
~~~~~~~~~~~~~
Data classes that flow through the szgrep pipeline.

Block         – one grep context window (context + match line(s) + context)
GrepResult    – the complete output from one szgrep() call
SzgrepStats   – timing / throughput telemetry for one szgrep() call

Match is kept as a lightweight alias used only by the CLI and tests.
"""

from __future__ import annotations

from dataclasses import dataclass, field


@dataclass
class Block:
    """One context window produced by grep -C N.

    ``first_byte_offset`` / ``last_byte_offset`` are the absolute file byte
    positions of the first and last lines in the block.  Used for
    deduplication across workers — a block is owned by the worker whose
    owned range contains at least one ``match_offsets`` entry.

    ``match_offsets`` lists the byte offsets of the lines that triggered the
    match (there may be more than one when nearby matches are merged).

    ``text`` is the full context window, newline-joined.
    """

    first_byte_offset: int
    last_byte_offset: int | None
    match_offsets: list[int] = field(default_factory=list)
    text: str = ""

    def __hash__(self) -> int:
        return hash(self.first_byte_offset)

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, Block):
            return NotImplemented
        return self.first_byte_offset == other.first_byte_offset


# Thin alias kept for CLI / test compatibility
@dataclass(frozen=True, order=True)
class Match:
    """A single matched line (used by the CLI and unit tests)."""

    byte_offset: int
    line_number: int
    text: str

    def __hash__(self) -> int:
        return hash(self.byte_offset)

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, Match):
            return NotImplemented
        return self.byte_offset == other.byte_offset


@dataclass
class GrepResult:
    """Aggregate result returned by :func:`szgrep.szgrep`.

    ``blocks`` is sorted by first_byte_offset; duplicates have been removed.
    ``stats`` contains timing information for the call.
    """

    blocks: list[Block] = field(default_factory=list)
    stats: "SzgrepStats | None" = None


@dataclass
class SzgrepStats:
    """Throughput telemetry collected by one :func:`szgrep.szgrep` call."""

    file_size: int
    threads: int
    elapsed_seconds: float
    blocks: int

    @property
    def bytes_per_second(self) -> float:
        if self.elapsed_seconds <= 0:
            return 0.0
        return self.file_size / self.elapsed_seconds
