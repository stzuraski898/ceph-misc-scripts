#!/usr/bin/env python3
"""Test regex patterns for CTest output parsing."""

import re

# Sample CTest output lines (various failure formats)
test_lines = [
    "Start 123: unittest_mgr_test",
    "1/100 Test #123: unittest_mgr_test ................   Passed    0.50 sec",
    "2/100 Test #124: unittest_other .....................***Failed    1.23 sec",
    "3/100 Test #125: unittest_timeout ...................***Timeout   30.00 sec",
    "4/100 Test #126: unittest_exception .................***Exception: Other",
    "5/100 Test #127: unittest_notrun ....................***Not Run   0.00 sec",
    "90% tests passed, 10 tests failed out of 100",
]

# Test patterns (FIXED: no space between dots and ***)
patterns = {
    'test_start': re.compile(r'Start\s+\d+:\s+(\S+)'),
    'test_passed': re.compile(r'\d+/\d+\s+Test\s+#\d+:\s+(\S+)\s+\.+\s+Passed\s+([\d.]+)\s+sec'),
    'test_failed': re.compile(r'\d+/\d+\s+Test\s+#\d+:\s+(\S+)\s+\.+\*\*\*Failed\s+([\d.]+)\s+sec'),
    'test_timeout': re.compile(r'\d+/\d+\s+Test\s+#\d+:\s+(\S+)\s+\.+\*\*\*Timeout\s+([\d.]+)\s+sec'),
    'test_exception': re.compile(r'\d+/\d+\s+Test\s+#\d+:\s+(\S+)\s+\.+\*\*\*Exception:\s+'),
    'test_not_run': re.compile(r'\d+/\d+\s+Test\s+#\d+:\s+(\S+)\s+\.+\*\*\*Not Run\s+'),
    'summary': re.compile(r'(\d+)%\s+tests\s+passed,\s+(\d+)\s+tests\s+failed\s+out\s+of\s+(\d+)'),
}

print("Testing regex patterns against sample CTest output:\n")
print("="*80)

for line in test_lines:
    print(f"\nLine: {line}")
    matched = False
    for name, pattern in patterns.items():
        match = pattern.search(line)
        if match:
            print(f"  ✓ Matched '{name}': {match.groups()}")
            matched = True
    if not matched:
        print(f"  ✗ No match")

print("\n" + "="*80)
print("\nConclusion:")
print("If all patterns match correctly, the regex is working.")
print("If 0 failures are found in real data, it means:")
print("  1. The Jenkins logs genuinely have no failures, OR")
print("  2. The failure format in Jenkins differs from standard CTest output")

# Made with Bob
