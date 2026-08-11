# teuthology-analysis

Analyze failed teuthology QA runs against the Ceph known-issues wiki and get
AI-assisted triage for anything unmatched.

---

## Quick Start

### 1. Mount the trial server

```bash
mkdir -p ~/trial_remote/trial200
sshfs username@trial200.front.sepia.ceph.com:/teuthology ~/trial_remote/trial200
```

Verify the mount:

```bash
ls ~/trial_remote/trial200
```

### 2. Set your Redmine API key

Get your key: [tracker.ceph.com](https://tracker.ceph.com) → avatar → **My account** → **API access key → Show**

```bash
echo 'export REDMINE_API_KEY="your_key_here"' >> ~/.bashrc
source ~/.bashrc
```

### 3. Run the analysis

Either pass the tracker issue number (simpler) or the full run name:

```bash
# By tracker issue number — run directory is found automatically
python3 teuthology-analysis/teuthology-analyze.py --tracker-issue 78862

# By run name
python3 teuthology-analysis/teuthology-analyze.py \
  skanta-2026-08-04_02:37:56-rados-wip-bharath4-testing-2026-08-04-0439-distro-default-trial
```

Output lands in `sample_data/<tracker_issue_id>/`:

```
sample_data/78862/
├── extracted_errors.txt      # error context from every failed job
└── known_issues_report.txt   # matched + unmatched failures, Bob review appended
```

---

## Usage

```
python3 teuthology-analyze.py (--tracker-issue ID | <run_name>) [options]
```

| Option | Default | Description |
|---|---|---|
| `--tracker-issue ID` | — | Tracker issue number; run directory resolved automatically |
| `run_name` | — | Run sub-directory name or full path (mutually exclusive with above) |
| `--base-dir DIR` | `~/trial_remote/trial200` | Root directory containing run sub-dirs |
| `--branch BRANCH` | `main` | Wiki branch: `main`, `tentacle`, or `umbrella` |
| `--update-wiki` | off | Force refresh of local wiki cache regardless of age |
| `--wiki-cache FILE` | *(auto)* | Use a specific local wiki file (skips staleness check) |
| `--context N` | `10` | Lines of context around each error match |
| `--keywords K,K,..` | `Traceback,Error,...` | Keywords to grep for in logs |
| `--statuses S,S,..` | `fail,dead` | Job statuses to include |
| `--workers N` | `16` | Parallel threads for log extraction |
| `--api-key KEY` | `$REDMINE_API_KEY` | Redmine API key |
| `--output-dir DIR` | `sample_data/` | Base output directory |
| `--tracker-project` | `rados` | Redmine project to search for the QA run issue |
| `--pulpito-base URL` | *(sepia URL)* | Pulpito base URL |

### Examples

```bash
# Simplest — just give the tracker issue number
python3 teuthology-analysis/teuthology-analyze.py --tracker-issue 78862

# Force a fresh wiki fetch today
python3 teuthology-analysis/teuthology-analyze.py --tracker-issue 78862 --update-wiki

# Use the tentacle branch wiki
python3 teuthology-analysis/teuthology-analyze.py --tracker-issue 78862 --branch tentacle

# By run name with a full path
python3 teuthology-analysis/teuthology-analyze.py /path/to/run/directory
```

### Standalone scripts

```bash
# Manually refresh the local wiki cache (all branches)
python3 teuthology-analysis/update-known-issues-wiki.py
python3 teuthology-analysis/update-known-issues-wiki.py --branch main

# Run Bob review independently on an existing report
python3 teuthology-analysis/teuthology-bob-review.py sample_data/78862/known_issues_report.txt

# Preview the prompt Bob would receive without calling Bob
python3 teuthology-analysis/teuthology-bob-review.py sample_data/78862/known_issues_report.txt --dry-run
```

---
---

## Script Reference

### `teuthology-analyze.py`

The main entry point. Runs three steps in sequence.

Accepts either a tracker issue number (`--tracker-issue 78862`) or a run name as input.
When a tracker issue number is given, the script fetches the issue from
`tracker.ceph.com`, reads the `QA Runs` custom field to get the branch name
(e.g. `wip-bharath4-testing-2026-08-04-0439`), and scans `--base-dir` for a
matching run directory — no manual run name lookup required. The tracker issue
number is used directly as the output folder name, skipping the reverse search.

**Step 1 — Error extraction**
Walks the run directory for job sub-directories with a matching status (`fail`,
`dead` by default). For each job it reads `summary.yaml` to get the failure
reason and metadata, then uses `grep`/`zgrep` (with SIMD-optimised C scanning)
to extract ±N lines of context around each error keyword from `teuthology.log`
or `teuthology.log.gz`. Jobs are processed in parallel using a thread pool
(default 16 workers) and results are streamed to `extracted_errors.txt` in
ascending job-ID order.

**Step 2 — Known-issues matching**
Loads the known-issues wiki — from the local cache at
`sample_data/wiki/<branch>.txt` if it exists and is under 7 days old, otherwise
auto-refreshing via `update-known-issues-wiki.py` — and matches each failed job
against it by: (1) exact job ID match against any job IDs listed on the wiki
line, or (2) substring match of the issue description against the job's
`failure_reason` and error text. Writes `known_issues_report.txt` with matched
failures grouped by tracker issue, unmatched failures flagged for investigation,
and header links to the QA tracker issue, wiki page, and Pulpito run detail.

**Step 3 — Bob AI review**
If there are unmatched failures, invokes `teuthology-bob-review.py` to append
AI-assisted recommendations to `known_issues_report.txt`.

---

### `teuthology-bob-review.py`

Reads the "needs investigation" entries from a `known_issues_report.txt` and
asks Bob (IBM Bob Shell) to fuzzy-match each failure reason against a
deduplicated index of all known issues extracted from the local wiki cache.
Bob only sees the failure reason strings and the index — it never reads raw
logs. Recommendations are appended to the report under a clearly marked
`------------ Bob Review` section. Re-running the script replaces any existing
Bob section rather than duplicating it.

The wiki is pre-processed into a compact deduplicated index (one line per
unique tracker issue) before being sent to Bob, keeping the prompt size
manageable even though the full wiki is 600 KB+.

---

### `update-known-issues-wiki.py`

Fetches the Redmine wiki pages for the configured branches (`main`, `tentacle`,
`umbrella`) and saves them as plain text to `sample_data/wiki/`. Called
automatically by `teuthology-analyze.py` when the cache is missing or older
than 7 days. Can also be run manually to force an immediate refresh.

Wiki pages are fetched via the Redmine JSON API
(`/projects/rados/wiki/<page>.json`) which requires a valid API key for
authenticated access.
