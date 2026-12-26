"""
Part A. Code and pages: what the nightly run and the website need from the code itself.
"""

import os
import subprocess
import sys

from .core import REPO_ROOT, check

P = "A"


def run():
    # PowerShell scripts must be pure ASCII. Task Scheduler runs them with Windows PowerShell 5.1, which
    # reads BOM-less UTF-8 as Windows-1252: an em-dash becomes a stray quote and the whole script fails to
    # parse (exit 1, nothing logged). This silently stopped the daily run on 2026-04-13.
    d = os.path.join(REPO_ROOT, "scripts", "local")
    for name in sorted(os.listdir(d)):
        if name.lower().endswith(".ps1"):
            with open(os.path.join(d, name), "rb") as fh:
                bad = [i + 1 for i, ln in enumerate(fh.read().splitlines()) if any(b > 0x7F for b in ln)]
            check(P, f"scripts/local/{name} is pure ASCII", not bad,
                  [f"non-ASCII bytes on line {i}" for i in bad])

    # Every page links the site's styles and scripts with a version tag that matches the file
    # (scripts/site/stamp_assets.py); otherwise a browser can run a newly published page with the old
    # styles and scripts it kept
    r = subprocess.run([sys.executable, os.path.join(REPO_ROOT, "scripts", "site", "stamp_assets.py"),
                        "--check"], capture_output=True, text=True)
    check(P, "Pages' style and script links have current version tags (stamp_assets.py --check)",
          r.returncode == 0, [ln for ln in (r.stdout + r.stderr).splitlines() if ln.strip()])

    # Every page has the current copy of the shared head, top bar and footer (partials/, copied in by
    # scripts/site/build_nav.py); otherwise a menu change reaches only some pages
    r = subprocess.run([sys.executable, os.path.join(REPO_ROOT, "scripts", "site", "build_nav.py"),
                        "--check"], capture_output=True, text=True)
    check(P, "Pages have the current shared head, bar and footer (build_nav.py --check)",
          r.returncode == 0, [ln for ln in (r.stdout + r.stderr).splitlines() if ln.strip()])
