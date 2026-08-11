"""
szgrep.cli
~~~~~~~~~~
Command-line interface for szgrep.

Usage::

    python -m szgrep.cli [--threads N] [--overlap-lines N] PATTERN FILE

Or if installed as a script::

    szgrep [--threads N] [--overlap-lines N] PATTERN FILE

Output format mirrors ``grep -n``::

    <line_number>:<byte_offset>:<text>

The extra byte_offset column is omitted when ``--no-offsets`` is passed.
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

from . import szgrep


def _build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="szgrep",
        description=(
            "Parallel grep for large log files.\n"
            "Searches FILE for lines matching PATTERN (extended regex) "
            "using THREADS parallel workers."
        ),
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    p.add_argument("pattern", metavar="PATTERN",
                   help="Extended regular expression to search for")
    p.add_argument("file", metavar="FILE", type=Path,
                   help="Log file to search (plain text)")
    p.add_argument("--threads", "-t", type=int, default=1, metavar="N",
                   help="Number of parallel workers (default: 1)")
    p.add_argument("--overlap-lines", "-o", type=int, default=20, metavar="N",
                   help="Lines of overlap at each chunk boundary (default: 20)")
    p.add_argument("--no-offsets", action="store_true",
                   help="Suppress byte-offset column; output matches grep -n format")
    p.add_argument("--stats", action="store_true",
                   help="Print throughput statistics to stderr after searching")
    return p


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)

    if not args.file.exists():
        print(f"szgrep: {args.file}: No such file or directory", file=sys.stderr)
        return 2

    result = szgrep(
        args.file,
        args.pattern,
        threads=args.threads,
        overlap_lines=args.overlap_lines,
    )

    for b in result.blocks:
        if args.no_offsets:
            print(b.text)
        else:
            print(f"{b.first_byte_offset}:{b.text}")

    if args.stats and result.stats:
        s = result.stats
        print(
            f"\n--- szgrep stats ---"
            f"\n  file_size       : {s.file_size / 1024**2:.1f} MB"
            f"\n  threads         : {s.threads}"
            f"\n  elapsed         : {s.elapsed_seconds:.3f}s"
            f"\n  throughput      : {s.bytes_per_second / 1024**2:.1f} MB/s"
            f"\n  blocks          : {s.blocks}",
            file=sys.stderr,
        )

    return 0 if result.blocks else 1


if __name__ == "__main__":
    sys.exit(main())
