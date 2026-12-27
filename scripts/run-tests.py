"""Run unittest discovery in parallel, with one process per test filename."""

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
import subprocess
import sys


ROOT = Path(__file__).resolve().parents[1]


def run_tests(*discovery_args):
    return subprocess.run(
        [sys.executable, "-m", "unittest", "discover", "-s", "tests", *discovery_args],
        cwd=ROOT,
        capture_output=True,
        text=True,
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--jobs", type=int, default=4, help="Maximum concurrent test processes")
    args = parser.parse_args()
    if args.jobs < 1:
        parser.error("--jobs must be at least 1")

    if args.jobs == 1:
        return subprocess.call(
            [sys.executable, "-m", "unittest", "discover", "-s", "tests"], cwd=ROOT,
        )

    # Schedule larger modules first to reduce the tail after the small modules finish.
    test_files = sorted(
        (ROOT / "tests").rglob("test*.py"), key=lambda path: (-path.stat().st_size, path),
    )
    patterns = dict.fromkeys(path.name for path in test_files)
    failed = False
    with ThreadPoolExecutor(max_workers=args.jobs) as pool:
        futures = {pool.submit(run_tests, "-p", pattern): pattern for pattern in patterns}
        for future in as_completed(futures):
            result = future.result()
            print(f"\n{futures[future]}", flush=True)
            sys.stdout.write(result.stdout)
            sys.stdout.write(result.stderr)
            sys.stdout.flush()
            failed |= result.returncode != 0
    return int(failed)


if __name__ == "__main__":
    sys.exit(main())
