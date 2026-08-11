#!/usr/bin/env python3
"""
update-known-issues-wiki.py

Fetch the known-issues wiki page(s) from tracker.ceph.com and save them
locally as plain text files under sample_data/wiki/.

The saved files are consumed by teuthology-analyze.py and
teuthology-bob-review.py to avoid re-fetching the wiki on every run.

Usage:
    python3 update-known-issues-wiki.py [options]

Options:
    --branch BRANCH    Wiki branch to fetch: main, tentacle, umbrella, or all
                       (default: all)
    --api-key KEY      Redmine API key for tracker.ceph.com
                       (can also be set via REDMINE_API_KEY env var)
    --output-dir DIR   Directory to write wiki cache files
                       (default: sample_data/wiki/)
"""

import argparse
import json
import os
import sys
import urllib.error
import urllib.request

TRACKER_BASE_URL = "https://tracker.ceph.com"

WIKI_JSON_URLS = {
    "main":     f"{TRACKER_BASE_URL}/projects/rados/wiki/MAIN.json",
    "tentacle": f"{TRACKER_BASE_URL}/projects/rados/wiki/tentacle.json",
    "umbrella": f"{TRACKER_BASE_URL}/projects/rados/wiki/umbrella.json",
}

DEFAULT_OUTPUT_DIR = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "sample_data", "wiki"
)


def fetch_wiki(branch, api_key):
    """Fetch the wiki page text for `branch`. Returns the raw text or raises."""
    url = WIKI_JSON_URLS.get(branch)
    if not url:
        raise ValueError(f"Unknown branch '{branch}'. Choose: {list(WIKI_JSON_URLS)}")

    req = urllib.request.Request(url)
    if api_key:
        req.add_header("X-Redmine-API-Key", api_key)

    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            data = json.loads(resp.read())
            return data["wiki_page"]["text"]
    except urllib.error.HTTPError as exc:
        if exc.code == 401:
            raise RuntimeError(
                "Tracker returned 401 Unauthorized.\n"
                "Provide a Redmine API key via --api-key or "
                "the REDMINE_API_KEY environment variable."
            ) from exc
        raise RuntimeError(f"HTTP {exc.code} fetching wiki: {exc.reason}") from exc
    except urllib.error.URLError as exc:
        raise RuntimeError(f"Network error fetching wiki: {exc.reason}") from exc


def save_wiki(branch, text, output_dir):
    """Save wiki text to <output_dir>/<branch>.txt. Returns the file path."""
    os.makedirs(output_dir, exist_ok=True)
    path = os.path.join(output_dir, f"{branch}.txt")
    with open(path, "w", encoding="utf-8") as fh:
        fh.write(text)
    return path


def parse_args():
    parser = argparse.ArgumentParser(
        description="Fetch and cache the teuthology known-issues wiki locally."
    )
    parser.add_argument("--branch", default="all",
        choices=list(WIKI_JSON_URLS) + ["all"],
        help="Wiki branch to fetch (default: all)")
    parser.add_argument("--api-key", default=None,
        help="Redmine API key (or set REDMINE_API_KEY env var)")
    parser.add_argument("--output-dir", default=DEFAULT_OUTPUT_DIR,
        help=f"Directory for cached wiki files (default: {DEFAULT_OUTPUT_DIR})")
    return parser.parse_args()


def main():
    args    = parse_args()
    api_key = args.api_key or os.environ.get("REDMINE_API_KEY")

    branches = list(WIKI_JSON_URLS) if args.branch == "all" else [args.branch]

    for branch in branches:
        print(f"Fetching wiki branch '{branch}'...", file=sys.stderr)
        try:
            text = fetch_wiki(branch, api_key)
        except RuntimeError as exc:
            print(f"ERROR: {exc}", file=sys.stderr)
            sys.exit(1)

        path = save_wiki(branch, text, args.output_dir)
        print(f"  Saved {len(text):,} chars → {path}", file=sys.stderr)

    print("Done.", file=sys.stderr)


if __name__ == "__main__":
    main()
