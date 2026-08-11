#!/usr/bin/env python3
"""
teuthology-bob-review.py

Use Bob (IBM Bob Shell) to fuzzy-match the "needs investigation" failures in a
known_issues_report.txt against the locally cached known-issues wiki, and
append the recommendations to the same file.

The script deliberately does NOT read any raw job logs.  It only compares the
unmatched failure reasons from the report against the deduplicated issue index
extracted from the local wiki cache.

Usage:
    python3 teuthology-bob-review.py <report_file> [options]

    <report_file>   Path to the known_issues_report.txt produced by
                    teuthology-analyze.py, e.g.
                    sample_data/78862/known_issues_report.txt

Options:
    --wiki-cache FILE  Local wiki text file to use
                       (default: sample_data/wiki/main.txt)
    --branch BRANCH    Which cached wiki file to use if --wiki-cache is not
                       set: main or tentacle (default: main)
    --dry-run          Print the prompt that would be sent to Bob, then exit
"""

import argparse
import os
import re
import subprocess
import sys
import tempfile

# ---------------------------------------------------------------------------
# Defaults
# ---------------------------------------------------------------------------
SCRIPT_DIR       = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DEFAULT_WIKI_DIR = os.path.join(SCRIPT_DIR, "sample_data", "wiki")

SECTION_HEADER = (
    "\n"
    "------------ Bob Review of issues that need investigation ------------\n"
)

# ---------------------------------------------------------------------------
# Wiki parsing — build a compact deduplicated issue index
# ---------------------------------------------------------------------------
_ISSUE_LINE_RE = re.compile(
    r"(?:\[.*?\])?"                        # optional job ID list
    r"\s*-?\s*"
    r"(https?://tracker\.ceph\.com/issues/(?P<issue_id>\d+))"
    r"\s*[-–]\s*"
    r"(?P<desc>.+)"
)


def build_issue_index(wiki_text):
    """Return a dict of issue_id → description (first seen wins).

    Parsing the full wiki produces ~hundreds of unique tracker issues.
    We deduplicate by issue_id so Bob receives one concise line per issue.
    """
    index = {}
    for line in wiki_text.splitlines():
        m = _ISSUE_LINE_RE.search(line)
        if not m:
            continue
        iid  = m.group("issue_id")
        desc = m.group("desc").strip()
        if iid and iid not in index:
            index[iid] = desc
    return index  # {issue_id: description}


# ---------------------------------------------------------------------------
# Report parsing — pull out only the "needs investigation" entries
# ---------------------------------------------------------------------------
_UNMATCHED_RE = re.compile(r"^\d+\.\s+\['(\d+)'\]\s+-\s+\?\?\?\s+-\s+(.+)$")


def parse_unmatched(report_path):
    """Return list of (job_id, failure_reason) for unmatched entries."""
    unmatched = []
    with open(report_path, encoding="utf-8", errors="replace") as fh:
        in_section = False
        for line in fh:
            line = line.rstrip("\n")
            if "needs investigation" in line:
                in_section = True
                continue
            if in_section:
                # Stop if we hit a Bob review section already present
                if "Bob Review" in line:
                    break
                m = _UNMATCHED_RE.match(line)
                if m:
                    unmatched.append((m.group(1), m.group(2)))
    return unmatched


# ---------------------------------------------------------------------------
# Prompt construction
# ---------------------------------------------------------------------------

def build_prompt(unmatched, issue_index):
    """Construct the prompt string to pass to Bob."""

    # Format the unmatched failures
    failures_block = "\n".join(
        f"  Job {jid}: {reason}"
        for jid, reason in unmatched
    )

    # Format the issue index — sorted numerically for readability
    index_lines = "\n".join(
        f"  #{iid} - {desc}"
        for iid, desc in sorted(issue_index.items(), key=lambda t: int(t[0]))
    )

    prompt = f"""\
You are a Ceph QA triage assistant.

Below are teuthology job failures that have NOT been matched to any known issue.
Your task is to compare each failure reason against the known-issues index and
suggest the most likely matching tracker issue for each one.

Rules:
- Only use issues from the KNOWN ISSUES INDEX provided below.
- Do NOT invent tracker issue numbers.
- If no issue is a reasonable match, say "No close match found."
- Be concise: one recommendation per job, max 2 sentences of reasoning.
- Output format for each job (use exactly this structure):
    Job <id>: #<issue_id> - <issue description>
    Reason: <one sentence>

--- FAILURES NEEDING INVESTIGATION ---
{failures_block}

--- KNOWN ISSUES INDEX ---
{index_lines}
"""
    return prompt


# ---------------------------------------------------------------------------
# Bob invocation
# ---------------------------------------------------------------------------

def run_bob(prompt, dry_run=False):
    """Pass the prompt to Bob via stdin and capture its response.

    Bob is invoked in non-interactive one-shot mode:
        echo "<prompt>" | bob --chat-mode ask --hide-intermediary-output
    """
    if dry_run:
        print("=== DRY RUN — prompt that would be sent to Bob ===\n")
        print(prompt)
        return None

    print("Invoking Bob for fuzzy issue matching...", file=sys.stderr)

    # Write prompt to a temp file to avoid shell quoting issues with large text
    with tempfile.NamedTemporaryFile(mode="w", suffix=".txt",
                                     delete=False, encoding="utf-8") as tmp:
        tmp.write(prompt)
        tmp_path = tmp.name

    try:
        with open(tmp_path, "r", encoding="utf-8") as stdin_fh:
            result = subprocess.run(
                [
                    "bob",
                    "--chat-mode", "ask",
                    "--hide-intermediary-output",
                    "--yolo",
                ],
                stdin=stdin_fh,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                encoding="utf-8",
            )
    finally:
        os.unlink(tmp_path)

    if result.returncode != 0:
        stderr_snippet = result.stderr.strip()[-500:] if result.stderr else "(none)"
        print(f"WARNING: Bob exited with code {result.returncode}", file=sys.stderr)
        print(f"  stderr: {stderr_snippet}", file=sys.stderr)

    return result.stdout.strip()


# ---------------------------------------------------------------------------
# Append to report
# ---------------------------------------------------------------------------

def append_to_report(report_path, bob_output):
    """Append the Bob review section to the report file."""
    # Strip any pre-existing Bob review section first
    with open(report_path, encoding="utf-8") as fh:
        content = fh.read()

    # Remove old Bob section if re-running
    bob_section_start = content.find(SECTION_HEADER)
    if bob_section_start != -1:
        content = content[:bob_section_start]

    with open(report_path, "w", encoding="utf-8") as fh:
        fh.write(content.rstrip("\n") + "\n")
        fh.write(SECTION_HEADER)
        fh.write(bob_output)
        fh.write("\n")

    print(f"Bob review appended to: {report_path}", file=sys.stderr)


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------

def parse_args():
    parser = argparse.ArgumentParser(
        description=(
            "Use Bob to fuzzy-match unresolved teuthology failures against "
            "the locally cached known-issues wiki."
        )
    )
    parser.add_argument("report_file",
        help="Path to known_issues_report.txt from teuthology-analyze.py")
    parser.add_argument("--wiki-cache", default=None,
        help="Local wiki text file (default: sample_data/wiki/<branch>.txt)")
    parser.add_argument("--branch", default="main", choices=["main", "tentacle"],
        help="Which cached wiki branch to use (default: main)")
    parser.add_argument("--dry-run", action="store_true",
        help="Print the prompt and exit without calling Bob")
    return parser.parse_args()


def main():
    args = parse_args()

    # --- Resolve wiki cache path ---
    wiki_path = args.wiki_cache or os.path.join(DEFAULT_WIKI_DIR, f"{args.branch}.txt")
    if not os.path.exists(wiki_path):
        print(
            f"ERROR: Wiki cache not found at {wiki_path}\n"
            f"Run:  python3 update-known-issues-wiki.py --branch {args.branch}",
            file=sys.stderr,
        )
        sys.exit(1)

    # --- Resolve report path ---
    if not os.path.exists(args.report_file):
        print(f"ERROR: Report file not found: {args.report_file}", file=sys.stderr)
        sys.exit(1)

    # --- Parse inputs ---
    print(f"Parsing report: {args.report_file}", file=sys.stderr)
    unmatched = parse_unmatched(args.report_file)
    if not unmatched:
        print("No unmatched failures found — nothing to review.", file=sys.stderr)
        sys.exit(0)
    print(f"  {len(unmatched)} unmatched failure(s) to review", file=sys.stderr)

    print(f"Building issue index from: {wiki_path}", file=sys.stderr)
    with open(wiki_path, encoding="utf-8", errors="replace") as fh:
        wiki_text = fh.read()
    issue_index = build_issue_index(wiki_text)
    print(f"  {len(issue_index)} unique known issue(s) in index", file=sys.stderr)

    # --- Build prompt and call Bob ---
    prompt = build_prompt(unmatched, issue_index)
    bob_output = run_bob(prompt, dry_run=args.dry_run)

    if args.dry_run or bob_output is None:
        return

    # --- Append to report ---
    append_to_report(args.report_file, bob_output)

    # Echo to stdout
    print(SECTION_HEADER)
    print(bob_output)


if __name__ == "__main__":
    main()
