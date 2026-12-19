#!/usr/bin/env python
"""
tests/test_end_to_end.py: the BUCKETS test suite. The nightly run (scripts/local/update.ps1) publishes only
if it exits 0.

    .venv/Scripts/python.exe tests/test_end_to_end.py             nightly: what the nightly run changes
    .venv/Scripts/python.exe tests/test_end_to_end.py --method    dev, before pushing a method change: everything

Nightly checks what each night changes, plus anything pushed since the last nightly:
  A. Code and pages      update.ps1 and the other PowerShell scripts pure ASCII; pages' version tags current
  B. Staging             the current season's staging files, and any season's changed since the last daily
  C. Season files        refresh commit: its season CSV and shot chart the same way
  D. Shot quality        the current season's shot-quality (xFG) download and what the method does with it
  E. Combined and site   the combined master and shot chart, the website's files, all-time peaks (every season)

--method adds, for every season:
  B and C on every season
  M. Method              the calculation's steps on 2024-25, checked against each other and the season CSV;
                         every past season rebuilt with today's code and compared with the committed files

None of the nightly checks reruns the method on raw files, so a rerun after a failed (discarded) nightly
run gives the same answer as the run itself.

Writes logs/test_report.txt (every check) and logs/test_failures.txt (failures only, plain ASCII; the
nightly run copies it into logs/update.log).

Options:
  --method        everything above
  --all-seasons   B and C on every season, without the rest of --method
  --no-rebuild    with --method: skip the rebuild (the slowest part)
  --workers N     processes for the rebuild (default 4)
"""

import argparse
import io
import os
import sys
import time
import warnings

sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding="utf-8", errors="replace", line_buffering=True)
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
warnings.filterwarnings("ignore", category=Warning, module=r"(pandas|numpy|scripts)\..*")

from suite import core  # noqa: E402

PARTS = {"A": "Code and pages", "B": "Staging", "C": "Season files", "D": "Shot quality",
         "E": "Combined and site files", "M": "Method"}


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--method", action="store_true")
    ap.add_argument("--all-seasons", action="store_true")
    ap.add_argument("--no-rebuild", action="store_true")
    ap.add_argument("--workers", type=int, default=4)
    args = ap.parse_args()

    from suite import code_pages, method_checks, published_checks, season_checks, shot_quality_checks, staging_checks

    t0 = time.time()
    seasons = core.all_seasons()
    current = core.current_season()
    if args.method or args.all_seasons:
        scope = seasons
        mode = "--method: every check, every season" if args.method else "every season (B and C)"
    else:
        changed, since = core.changed_seasons()
        scope = [s for s in seasons if s.season == current or s.key in changed]
        mode = (f"nightly: the current season ({current})"
                + (f" and seasons changed since the last daily refresh commit ({since})" if since else "")
                + ": " + ", ".join(s.key for s in scope))
        n_rest = len(seasons) - len(scope)
        if n_rest:
            core.SKIPPED.append(f"B and C on {n_rest} season files unchanged since {since or 'the last refresh'} "
                                f"(--all-seasons or --method checks them)")
        core.SKIPPED.append("M. Method: 2024-25 steps and the rebuild of past seasons (--method)")
    print(f"Checking {mode}", flush=True)

    core.run_part("A", PARTS["A"], code_pages.run)
    core.run_part("B", PARTS["B"], staging_checks.run, scope)
    core.run_part("C", PARTS["C"], season_checks.run, scope)
    core.run_part("D", PARTS["D"], shot_quality_checks.run, current)
    core.run_part("E", PARTS["E"], published_checks.run, seasons)
    if args.method:
        core.run_part("M", PARTS["M"], method_checks.pieces)
        if args.no_rebuild:
            core.SKIPPED.append("M. Rebuild of past seasons (--no-rebuild)")
        else:
            core.run_part("M", "Method: rebuild past seasons", method_checks.rebuild, seasons, current, args.workers)
    print(f"Done in {time.time() - t0:.0f}s", flush=True)
    return core.report(f"Mode: {mode}", PARTS)


def run() -> int:
    """main(), with the old report files cleared first and a crash written where update.ps1 looks."""
    for name in ("test_report.txt", "test_failures.txt"):
        path = os.path.join(core.LOG_DIR, name)
        if os.path.exists(path):
            os.remove(path)
    try:
        return main()
    except SystemExit:
        raise
    except BaseException as e:  # noqa: BLE001
        import traceback
        tb = traceback.format_exc()
        print(tb, flush=True)
        os.makedirs(core.LOG_DIR, exist_ok=True)
        with open(os.path.join(core.LOG_DIR, "test_failures.txt"), "w", encoding="ascii", errors="replace") as fh:
            fh.write(f"The test suite stopped with an error: {type(e).__name__}: {e}\n")
            fh.write(tb.encode("ascii", "replace").decode("ascii"))
        return 1


if __name__ == "__main__":
    sys.exit(run())
