"""
Shared pieces of the test suite: paths, the seasons to check, loading files once, recording results and
the report.

A check is one rule on one file (or one season). It passes or fails, and when it fails it lists what broke
it: one line per player, column or file, up to 10 shown.
"""

import json
import os
import re
import subprocess
import sys
import time
from dataclasses import dataclass, field

import numpy as np
import pandas as pd

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)

DATA = os.path.join(REPO_ROOT, "assets", "data")
SEASON_DIR = os.path.join(DATA, "season")
TITLE_DIR = os.path.join(DATA, "season-title")
CHART_DIR = os.path.join(DATA, "shot-chart")
STAGING_DIR = os.path.join(DATA, "staging")
RAW_DIR = os.path.join(DATA, "raw")
MASTER_CSV = os.path.join(DATA, "league-table-combined.csv")
CHART_CSV = os.path.join(DATA, "shot-chart-combined.csv")
LOG_DIR = os.path.join(REPO_ROOT, "logs")

POSS_MIN = 600          # possessions for the rate and range checks (the League table's minimum)
N_COLS = 364            # season CSV columns
N_CHART_COLS = 237      # shot chart columns
SHOW = 10               # lines of detail shown per failed check


# ── Seasons ────────────────────────────────────────────────────────────────────────────────────────────

@dataclass(frozen=True)
class Season:
    """One season file: a regular season or a playoffs. key "2024-25" or "2024-25 Playoffs"."""
    season: str          # "2024-25"
    playoffs: bool

    @property
    def key(self) -> str:
        return f"{self.season} Playoffs" if self.playoffs else self.season

    @property
    def yr(self) -> str:                  # file suffix: "2025" or "2025-playoffs"
        return f"{int(self.season[:4]) + 1}" + ("-playoffs" if self.playoffs else "")

    @property
    def type(self) -> str:                # the CSVs' Season type
        return "Playoffs" if self.playoffs else "RS"

    @property
    def slug(self) -> str:                # raw and staging folders' season type
        return "playoffs" if self.playoffs else "regular"

    @property
    def season_type(self) -> str:         # the pipeline scripts' --season-type
        return "Playoffs" if self.playoffs else "Regular Season"

    @property
    def csv_path(self) -> str:
        return os.path.join(SEASON_DIR, f"league-table-{self.yr}.csv")

    @property
    def title_path(self) -> str:          # the title baseline's season CSV (regular season only)
        return os.path.join(TITLE_DIR, f"league-table-{self.yr}.csv")

    @property
    def chart_path(self) -> str:
        return os.path.join(CHART_DIR, f"shot-chart-{self.yr}.csv")

    @property
    def staging_path(self) -> str:
        return os.path.join(STAGING_DIR, f"{self.season}__{self.slug}.parquet")

    @property
    def raw(self) -> str:
        return os.path.join(RAW_DIR, self.season, self.slug)


def all_seasons() -> list[Season]:
    """Every season file in assets/data/season: regular seasons, then playoffs, oldest first."""
    out = []
    for name in os.listdir(SEASON_DIR):
        m = re.fullmatch(r"league-table-(\d{4})(-playoffs)?\.csv", name)
        if m:
            y = int(m.group(1))
            out.append(Season(f"{y - 1}-{str(y)[2:]}", bool(m.group(2))))
    return sorted(out, key=lambda s: (s.playoffs, s.season))


def current_season() -> str:
    with open(os.path.join(REPO_ROOT, "config", "buckets.json"), encoding="utf-8") as fh:
        return json.load(fh)["current_season"]


def _git(*args) -> list[str]:
    r = subprocess.run(["git", *args], cwd=REPO_ROOT, capture_output=True, text=True)
    return [ln.strip() for ln in r.stdout.splitlines() if ln.strip()] if r.returncode == 0 else []


_FILE_SEASON = [
    (re.compile(r"assets/data/season/league-table-(\d{4})(-playoffs)?\.csv$"), "yr"),
    (re.compile(r"assets/data/shot-chart/shot-chart-(\d{4})(-playoffs)?\.csv$"), "yr"),
    (re.compile(r"assets/data/staging/(\d{4}-\d{2})__(regular|playoffs)(?:__\w+)?\.parquet$"), "season"),
]


def changed_seasons() -> tuple[set[str], str]:
    """Season keys whose staging, season CSV or shot chart file differs from the last daily refresh
    commit (committed since, changed in the working tree, or new). Also returns that commit, or "" when
    there is none (then every season counts as changed)."""
    last = _git("log", "-1", "--grep=^Daily refresh", "--format=%h")
    if not last:
        return {s.key for s in all_seasons()}, ""
    paths = (_git("diff", "--name-only", last[0], "--", "assets/data/season", "assets/data/shot-chart",
                  "assets/data/staging")
             + _git("ls-files", "--others", "--exclude-standard", "--", "assets/data/season",
                    "assets/data/shot-chart", "assets/data/staging"))
    keys = set()
    for p in paths:
        for rx, kind in _FILE_SEASON:
            m = rx.search(p.replace("\\", "/"))
            if not m:
                continue
            if kind == "yr":
                y = int(m.group(1))
                s = Season(f"{y - 1}-{str(y)[2:]}", bool(m.group(2)))
            else:
                s = Season(m.group(1), m.group(2) == "playoffs")
            keys.add(s.key)
    return keys, last[0]


# ── Loading (each file once) ───────────────────────────────────────────────────────────────────────────

_cache: dict = {}


def _cached(key, fn):
    if key not in _cache:
        _cache[key] = fn()
    return _cache[key]


def season_csv(s: Season) -> pd.DataFrame:
    """The season CSV as text (blank cells are "")."""
    return _cached(("csv", s.key), lambda: pd.read_csv(s.csv_path, dtype=str, keep_default_na=False,
                                                         na_filter=False))


def chart_csv(s: Season) -> pd.DataFrame:
    return _cached(("chart", s.key), lambda: pd.read_csv(s.chart_path, dtype=str, keep_default_na=False,
                                                           na_filter=False))


def staging(s: Season) -> pd.DataFrame:
    return _cached(("stg", s.key), lambda: pd.read_parquet(s.staging_path))


def num(df: pd.DataFrame, col: str) -> pd.Series:
    """A column as numbers (blank → NaN); a missing column is all NaN."""
    if col not in df.columns:
        return pd.Series(np.nan, index=df.index)
    return pd.to_numeric(df[col], errors="coerce")


def players(df: pd.DataFrame, mask) -> list[str]:
    return df.loc[mask, "Player"].tolist() if "Player" in df.columns else []


# ── Results ────────────────────────────────────────────────────────────────────────────────────────────

@dataclass
class Result:
    part: str
    name: str
    ok: bool
    details: list = field(default_factory=list)


RESULTS: list[Result] = []
SKIPPED: list[str] = []
TIMES: dict[str, float] = {}


def check(part: str, name: str, ok, details=None) -> bool:
    """Record one check. details: lines saying what broke it (a string or a list of strings)."""
    if details is None:
        details = []
    elif isinstance(details, str):
        details = [details] if details else []
    RESULTS.append(Result(part, name, bool(ok), [str(d) for d in details if str(d)]))
    return bool(ok)


def run_part(part: str, title: str, fn, *args):
    """Run one part; an error inside it fails the part (with the error) instead of stopping the suite."""
    print(f"[{part}] {title}...", flush=True)
    t0 = time.time()
    try:
        fn(*args)
    except Exception as e:  # noqa: BLE001
        import traceback
        tb = traceback.format_exc().strip().splitlines()
        check(part, f"{title}: ran to the end", False, [f"{type(e).__name__}: {e}"] + tb[-4:])
    TIMES[part] = TIMES.get(part, 0.0) + time.time() - t0


def _ascii(s: str) -> str:
    return s.encode("ascii", "replace").decode("ascii")


def report(mode_line: str, part_titles: dict) -> int:
    """Print the results; write logs/test_report.txt (everything) and logs/test_failures.txt (ASCII,
    failures only, read by update.ps1). Returns the exit code."""
    failed = [r for r in RESULTS if not r.ok]
    lines = ["", "=" * 90, "RESULTS", "=" * 90, mode_line, ""]
    fail_lines = []
    if failed:
        lines.append(f"FAILURES ({len(failed)}):")
        for r in failed:
            head = f"  [{r.part}] FAIL  {r.name}"
            body = [f"      {d}" for d in r.details[:SHOW]]
            if len(r.details) > SHOW:
                body.append(f"      ... and {len(r.details) - SHOW} more")
            lines += [head] + body
            fail_lines += [head] + body
        lines.append("")
    if SKIPPED:
        lines += ["Not checked in this mode:"] + [f"  {s}" for s in SKIPPED] + [""]
    lines.append(f"  {'Part':<38}{'Pass':>6}{'Fail':>6}{'Time':>8}")
    for p, title in part_titles.items():
        rs = [r for r in RESULTS if r.part == p]
        if not rs and p not in TIMES:
            continue
        n_ok = sum(r.ok for r in rs)
        lines.append(f"  {p + '. ' + title:<38}{n_ok:>6}{len(rs) - n_ok:>6}{TIMES.get(p, 0):>7.0f}s")
    lines.append(f"  {'Total':<38}{len(RESULTS) - len(failed):>6}{len(failed):>6}{sum(TIMES.values()):>7.0f}s")
    lines.append("")
    lines.append(f"Result: {len(RESULTS) - len(failed)}/{len(RESULTS)} checks passed.")
    print("\n".join(lines))

    os.makedirs(LOG_DIR, exist_ok=True)
    full = [f"{'PASS' if r.ok else 'FAIL'}  [{r.part}] {r.name}" for r in RESULTS]
    with open(os.path.join(LOG_DIR, "test_report.txt"), "w", encoding="utf-8") as fh:
        fh.write("\n".join(lines + ["", "Every check:"] + full) + "\n")
    with open(os.path.join(LOG_DIR, "test_failures.txt"), "w", encoding="ascii") as fh:
        if failed:
            fh.write(_ascii(f"{len(failed)} of {len(RESULTS)} checks failed. First: [{failed[0].part}] "
                            f"{failed[0].name}") + "\n")
            fh.write("\n".join(_ascii(x) for x in fail_lines) + "\n")
    return 0 if not failed else 1
