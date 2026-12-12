#!/usr/bin/env python3
"""Single entry point that runs the fast functional/correctness suites.

Exits non-zero if any check fails, so it can back the runtime `verify` command.
"""
import os
import subprocess
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
SUITES = ["smoke_test.py", "edge_cases_test.py", "torn_wal_test.py",
          "multiprocess_test.py", "contention_test.py",
          "random_correctness_test.py"]


def main():
    failures = []
    for suite in SUITES:
        print(f"\n=== running {suite} ===", flush=True)
        rc = subprocess.run([sys.executable, "-B", os.path.join(HERE, suite)]).returncode
        if rc != 0:
            failures.append(suite)
    if failures:
        print(f"\nVERIFY FAILED: {failures}")
        sys.exit(1)
    print("\nVERIFY OK: all functional and correctness suites passed")


if __name__ == "__main__":
    main()
