# Jenkins Analysis Scripts

This directory contains scripts for analyzing Ceph CI/CD results.

## analyze_unittest_jenkins.py

Analyzes unit test results across Ceph PRs on Jenkins. By default, analyzes Open PRs targeting the `main` branch, but can be configured to analyze other release branches (e.g., `reef`, `quincy`, `pacific`).

### Features

- Fetches recent open PRs from GitHub targeting a specific release branch (default: `main`)
- Extracts Jenkins build URLs from PR checks using **both** check-runs API (newer PRs) and statuses API (older PRs)
- Finds **all** Jenkins builds (not just make-check), including:
  - `make check` (x86_64)
  - `make check (arm64)`
  - Any other Jenkins CI builds
- **Parallel downloads** using ThreadPoolExecutor for 10x+ speed improvement
- Downloads console logs from Jenkins
- Parses unittest_mgr test results
- Generates statistics and detailed reports
- Identifies most common test failures

### Recent Improvements

**v5.0 - Optimized Work Distribution:**
- **Pre-assigned PR chunks**: Each worker gets a dedicated set of PRs (zero thread contention)
- **Mathematical optimization**: Auto-calculates optimal worker distribution using `sqrt(max_connections)`
- **Smart resource allocation**: Balances PR-level and download-level parallelism
- **Connection limiting**: Prevents overwhelming Jenkins/GitHub servers (default: 200 max connections)
- **Auto-tuning**: Automatically adjusts based on CPU cores and connection limits

**v4.0 - Two-Level Parallelism:**
- **PR-level parallelism**: Multiple PRs analyzed concurrently
- **Download-level parallelism**: Each PR downloads multiple Jenkins logs concurrently
- **Massive speedup**: Can process 300 PRs in minutes instead of hours
- **Smart filtering**: Skips Jenkins builds that don't run unittest_mgr (API tests, Windows tests, dashboard tests, etc.)
- **Thread-safe progress tracking**: Shows real-time completion with thread IDs

**v3.0 - Performance Optimization:**
- Added parallel console log downloads using ThreadPoolExecutor
- 10-20x performance improvement over sequential downloads
- Configurable worker count via `--workers` parameter

**v2.0 - Enhanced Jenkins Detection:**
- Now uses both GitHub check-runs API (for newer PRs) and statuses API (for older PRs)
- Removed restrictive filtering - finds ALL Jenkins builds, not just those with "make-check" or "arm64" in the name
- This significantly increases the number of detected Jenkins builds from ~1% to expected 30-50% of PRs

### Requirements

**Important:** Ensure you install packages for the correct Python version:

```bash
# Check your Python version
python3 --version

# Install packages (use python3 -m pip to ensure correct version)
python3 -m pip install --user requests beautifulsoup4

# Verify installation
python3 -c "import requests; from bs4 import BeautifulSoup; print('Success!')"
```

**Note:** If you see "ModuleNotFoundError" even after installing, you may have multiple Python versions. The packages must be installed for the Python version you're using to run the script.

### GitHub Token (REQUIRED)

**A GitHub personal access token is REQUIRED** to avoid rate limiting. Without a token, you'll hit the API rate limit after just a few requests.

To create a token:
1. Go to https://github.com/settings/tokens
2. Click "Generate new token" → "Generate new token (classic)"
3. Give it a name (e.g., "Jenkins Analysis")
4. Select scopes: `repo` (for private repos) or `public_repo` (for public repos only)
5. Click "Generate token" and copy it

Then use it with the script:
```bash
python3 analyze_unittest_jenkins.py --github-token YOUR_TOKEN_HERE
```

### Usage

**Basic usage** (analyze last 100 open PRs on main):
```bash
python3 analyze_unittest_jenkins.py
```

**Analyze specific number of PRs**:
```bash
python3 analyze_unittest_jenkins.py --max-prs 50
```

**Analyze PRs for a specific release branch**:
```bash
python3 analyze_unittest_jenkins.py --release reef --max-prs 30
python3 analyze_unittest_jenkins.py --release quincy
python3 analyze_unittest_jenkins.py --release pacific
```

**Filter for specific tests** (e.g., only unittest_mgr):
```bash
python3 analyze_unittest_jenkins.py --test-filter unittest_mgr --max-prs 50
```

**Specify output file**:
```bash
python3 analyze_unittest_jenkins.py --output my_report.json
```

**Use GitHub token** (for higher API rate limits):
```bash
python3 analyze_unittest_jenkins.py --github-token YOUR_TOKEN
```

**Auto-optimized (recommended)** - automatically calculates best settings:
```bash
python3 analyze_unittest_jenkins.py \
    --max-prs 300 \
    --github-token YOUR_TOKEN
```

**Custom connection limit** (adjust based on network/server capacity):
```bash
python3 analyze_unittest_jenkins.py \
    --max-prs 300 \
    --github-token YOUR_TOKEN \
    --max-connections 300
```

**Manual worker configuration** (for fine-tuning):
```bash
python3 analyze_unittest_jenkins.py \
    --max-prs 300 \
    --github-token YOUR_TOKEN \
    --workers 60 \
    --download-workers 5
```

**Performance tuning:**
- `--max-connections`: Total concurrent connections (default: 200)
  - Conservative: 100-150 (slower but safer)
  - Balanced: 200-300 (recommended)
  - Aggressive: 300-500 (may hit rate limits)
- `--workers`: PR-level parallelism (default: auto-calculated)
  - Formula: `sqrt(max_connections)` for optimal balance
  - Clamped to `min(calculated, cpu_cores/2, 100)`
- `--download-workers`: Downloads per PR (default: auto-calculated)
  - Formula: `max_connections / workers`
  - Clamped to range [3, 10]

**Optimization strategy:**
The script uses mathematical optimization to balance parallelism:
1. **Square root distribution**: `workers ≈ sqrt(max_connections)` provides optimal balance
2. **Pre-assigned chunks**: Each worker gets dedicated PRs (no thread competition)
3. **Resource-aware**: Considers CPU cores and connection limits
4. **Example**: 200 max connections → 14 workers × 14 downloads = 196 connections

### Output

The script generates:

1. **Console output** with real-time progress and comprehensive failure report
2. **JSON report** with detailed results including:
   - Summary statistics (total tests, pass rate, etc.)
   - Per-PR results with Jenkins build URLs
   - Test failures sorted by frequency with PR details
   - Full test execution details

### Example Output

```
Fetching up to 300 recent open PRs from GitHub...
  Fetched page 1: 100 open PRs (total: 100)
  Fetched page 2: 100 open PRs (total: 200)
  Fetched page 3: 100 open PRs (total: 300)
Found 300 open PRs

Test filter: None (analyzing ALL tests)

Analyzing 300 PRs with 50 parallel workers...
Each PR will use up to 5 workers for downloads

[1/300] [TID:139876543210] Completed PR #68788: mgr/dashboard: Fix user management...
[3/300] [TID:139876543211] Completed PR #68787: osd: Improve recovery performance...
[2/300] [TID:139876543212] Completed PR #68786: rgw: Add new S3 API support...
  Analyzing make-check-arm64...
    59 passed, 0 failed

================================================================================
ANALYSIS SUMMARY
================================================================================

Total PRs analyzed: 87
PRs with Jenkins builds: 85
PRs with test results (all tests): 82

Test Statistics:
  Total test executions: 9758
  Total passed: 9745
  Total failed: 13
  Pass rate: 99.87%

================================================================================
FAILURE REPORT (sorted by failure count)
================================================================================

ActivePyModulesTest.GetLatestCounterPythonLabeled: 5 failure(s)
	PR #68788 (make check): mgr/dashboard: Fix user management
	PR #68790 (make check): mgr: Update module interface
	PR #68795 (make check): mgr: Refactor counter handling
	PR #68800 (make check arm64): mgr: Add new metrics
	PR #68805 (make check): mgr: Performance improvements

ActivePyModulesTest.UpdateKvDataConfig: 3 failure(s)
	PR #68787 (make check): osd: Improve recovery performance
	PR #68792 (make check): mgr: Config system refactor
	PR #68798 (make check arm64): mgr: Update config handling

ActivePyModulesTest.GetUnlabeledCounterPythonBasic: 2 failure(s)
	PR #68786 (make check): rgw: Add new S3 API support
	PR #68801 (make check): mgr: Counter system update

Detailed results saved to: unittest_analysis.json
```

### JSON Report Structure

The JSON output includes detailed failure tracking:

```json
{
  "generated_at": "2026-05-06T16:15:00.000000",
  "summary": {
    "total_prs": 100,
    "prs_with_jenkins": 98,
    "prs_with_unittest_mgr": 95,
    "total_tests_run": 10000,
    "total_passed": 9950,
    "total_failed": 50,
    "pass_rate": 99.5
  },
  "failed_tests": {
    "ActivePyModulesTest.SomeTest": 10,
    "ActivePyModulesTest.AnotherTest": 5
  },
  "pr_results": [
    {
      "pr_number": 67870,
      "title": "mgr/dashboard: Fix user management",
      "merged_at": "2026-05-06T10:00:00Z",
      "jenkins_builds": {
        "make-check": {
          "url": "https://jenkins.ceph.com/job/ceph-pull-requests/12345/",
          "unittest_mgr": {
            "found": true,
            "test_suites": ["ActivePyModulesTest"],
            "total_tests": 59,
            "passed": 59,
            "failed": 0,
            "failed_tests": []
          }
        }
      }
    }
  ]
}
```

### GitHub API Rate Limits

Without authentication:
- 60 requests per hour

With GitHub token:
- 5000 requests per hour

To create a GitHub token:
1. Go to https://github.com/settings/tokens
2. Click "Generate new token (classic)"
3. Select scopes: `public_repo` (for public repositories)
4. Copy the token and use with `--github-token`

### Troubleshooting

**"Required packages not installed"**
```bash
pip install requests beautifulsoup4
```

**"API rate limit exceeded"**
- Use `--github-token` option
- Reduce `--max-prs` value
- Wait for rate limit to reset (shown in error message)

**"No Jenkins builds found"**
- PR may not have CI checks
- Jenkins URLs may have changed
- Check PR manually on GitHub

**"Error downloading console log"**
- Jenkins build may be too old (logs deleted)
- Network connectivity issues
- Jenkins may be down

### Notes

- The script analyzes **open** PRs by default (targeting the specified release branch)
- Console logs are downloaded in real-time (can be slow)
- Large PR counts (100+) may take 30-60 minutes
- Some older PRs may not have Jenkins logs available
- The script looks for both `make-check` and `make-check-arm64` builds