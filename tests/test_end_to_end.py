#!/usr/bin/env python
"""
tests/test_end_to_end.py — Comprehensive pipeline validation suite.

Run with:
    .venv/Scripts/python.exe tests/test_end_to_end.py
"""

import sys
import io
import os
import json
import unicodedata
import time

sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding="utf-8", errors="replace")

import pandas as pd
import numpy as np

# ── Paths ──────────────────────────────────────────────────────────────────────
REPO_ROOT  = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
SEASON_DIR = os.path.join(REPO_ROOT, "assets", "data", "season")
MASTER_CSV = os.path.join(REPO_ROOT, "assets", "data", "league-table-combined.csv")
CHART_DIR  = os.path.join(REPO_ROOT, "assets", "data", "shot-chart")
CHART_CSV  = os.path.join(REPO_ROOT, "assets", "data", "shot-chart-combined.csv")

SEASONS_RS = [
    ("2005-06", "2006"), ("2006-07", "2007"), ("2007-08", "2008"),
    ("2008-09", "2009"), ("2009-10", "2010"), ("2010-11", "2011"),
    ("2011-12", "2012"), ("2012-13", "2013"),
    ("2013-14", "2014"), ("2014-15", "2015"), ("2015-16", "2016"),
    ("2016-17", "2017"), ("2017-18", "2018"), ("2018-19", "2019"),
    ("2019-20", "2020"), ("2020-21", "2021"), ("2021-22", "2022"),
    ("2022-23", "2023"), ("2023-24", "2024"), ("2024-25", "2025"),
    ("2025-26", "2026"), ("2026-27", "2027"),
]
# Every season file the checks run on: each regular season, then each playoffs that has been built
# (key "2024-25 Playoffs", file league-table-2025-playoffs.csv). season_of / type_of / slug_of read a key.
SEASONS = SEASONS_RS + [
    (f"{s} Playoffs", f"{yr}-playoffs") for s, yr in SEASONS_RS
    if os.path.exists(os.path.join(SEASON_DIR, f"league-table-{yr}-playoffs.csv"))
]


def season_of(key: str) -> str:
    return key.split()[0]


def type_of(key: str) -> str:
    """The CSVs' Season type: "RS" or "Playoffs"."""
    return "Playoffs" if key.endswith("Playoffs") else "RS"


def slug_of(key: str) -> str:
    """The raw and staging folders' season type: "regular" or "playoffs"."""
    return "playoffs" if type_of(key) == "Playoffs" else "regular"
PRIMARY_SEASON = "2024-25"
PRIMARY_YR     = "2025"
POSS_MIN       = 600
N_COLS         = 363
N_CHART_COLS   = 237

HAS_DATA_COLS = [
    "Has data? All", "Has data? Any category",
    "Has data? ISO", "Has data? PNRBH", "Has data? Post-Up", "Has data? Misc",
    "Has data? On-ball", "Has data? Passing",
    "Has data? Roll and Pop", "Has data? Handoff",
    "Has data? Spot-Up", "Has data? Off Screen", "Has data? Off-ball: Space",
    "Has data? Open Rim", "Has data? Putbacks", "Has data? Off-ball: Crash",
    "Has data? Off-ball: Connect", "Has data? Transition",
]

# Category metric cols that should be blank when "Has data?" is False
CATEGORY_GATE = {
    "Has data? On-ball":          ["On-ball PC/g", "On-ball Plays/g", "On-ball rPC/g", "On-ball rORTG"],
    "Has data? Off-ball: Space":  ["Off-ball: Space PC/g", "Off-ball: Space Plays/g",
                                   "Off-ball: Space rPC/g", "Off-ball: Space rORTG"],
    "Has data? Off-ball: Crash":  ["Off-ball: Crash PC/g", "Off-ball: Crash Plays/g",
                                   "Off-ball: Crash rPC/g", "Off-ball: Crash rORTG"],
    "Has data? Off-ball: Connect":["Off-ball: Connect PC/g", "Off-ball: Connect Plays/g",
                                   "Off-ball: Connect rPC/g", "Off-ball: Connect rORTG"],
    "Has data? Transition":       ["Transition PC/g", "Transition Plays/g",
                                   "Transition rPC/g", "Transition rORTG"],
}

ANY_CAT_METRIC_COLS = [
    "Total PC/g", "Total Plays/g", "Total rPC/g", "Scoring rPC/g", "Playmaking rPC/g",
]


# ── Helpers ────────────────────────────────────────────────────────────────────
def load_csv(yr: str) -> pd.DataFrame:
    path = os.path.join(SEASON_DIR, f"league-table-{yr}.csv")
    return pd.read_csv(path, dtype=str, keep_default_na=False, na_filter=False)

def f(df: pd.DataFrame, col: str) -> pd.Series:
    return pd.to_numeric(df[col], errors="coerce")

def fmt_failures(rows: list, cols: list, limit: int = 10) -> str:
    lines = []
    for row in rows[:limit]:
        lines.append("    " + "  ".join(f"{c}={row.get(c, '?')!r}" for c in cols))
    if len(rows) > limit:
        lines.append(f"    ... and {len(rows) - limit} more")
    return "\n".join(lines) if lines else ""

def identity_check(df: pd.DataFrame, lhs: str, rhs_cols: list,
                   tol: float = 0.01, fillna_zero: bool = False) -> tuple:
    """
    Check lhs == sum(rhs_cols) within tolerance.
    If fillna_zero, treat blank rhs components as 0 (category may not have data).
    Returns (max_err, n_failures, failure_rows).
    """
    lhs_v = f(df, lhs)
    rhs_v = sum(
        f(df, c).fillna(0.0) if fillna_zero else f(df, c)
        for c in rhs_cols
    )
    err = (lhs_v - rhs_v).abs()
    both = lhs_v.notna() & rhs_v.notna()
    err_masked = err[both]
    max_err = float(err_masked.max()) if len(err_masked) > 0 else 0.0
    fails = df[both & (err > tol)].copy()
    fails["_err"] = err[both & (err > tol)]
    rows = [
        {**{c: r[c] for c in ["Player"] + [lhs] + rhs_cols if c in df.columns},
         "_err": f"{r['_err']:.4f}"}
        for _, r in fails.head(10).iterrows()
    ]
    return max_err, len(fails), rows


# ── Results tracker ────────────────────────────────────────────────────────────
_results: list = []

def record(section: str, check_id: str, label: str, passed: bool, details: str = ""):
    _results.append((section, check_id, label, passed, details))

def run_check(section: str, check_id: str, label: str,
              passed: bool, details: str = "") -> bool:
    record(section, check_id, label, passed, details)
    return passed


# ══════════════════════════════════════════════════════════════════════════════
# Load all season CSVs once
# ══════════════════════════════════════════════════════════════════════════════
print("Loading season CSVs...", end=" ", flush=True)
season_dfs: dict[str, pd.DataFrame] = {s: load_csv(yr) for s, yr in SEASONS}
print("done.")


# ══════════════════════════════════════════════════════════════════════════════
# SECTION 0 — PIPELINE SCRIPTS
# ══════════════════════════════════════════════════════════════════════════════
# 0a. PowerShell scripts must be pure ASCII. Task Scheduler runs them with Windows
#     PowerShell 5.1, which decodes BOM-less UTF-8 as Windows-1252: an em-dash
#     (E2 80 94) becomes a stray closing quote and the whole script fails to parse
#     (exit 1, nothing logged). This silently stopped the daily run 2026-04-13.
print("\n[Section 0] Pipeline scripts...", flush=True)
_ps1_dir = os.path.join(REPO_ROOT, "scripts", "local")
for _name in sorted(os.listdir(_ps1_dir)):
    if not _name.lower().endswith(".ps1"):
        continue
    with open(os.path.join(_ps1_dir, _name), "rb") as _fh:
        _bad = [i + 1 for i, line in enumerate(_fh.read().splitlines())
                if any(b > 0x7F for b in line)]
    run_check("0", "0a", f"scripts/local/{_name} is pure ASCII", len(_bad) == 0,
              f"non-ASCII bytes on line(s) {_bad[:10]}" if _bad else "")

# 0b. Every page links the site's styles and scripts with a version tag that matches the file
#     (scripts/site/stamp_assets.py): otherwise a browser can run a newly published page with the old
#     styles and scripts it kept
import subprocess as _sp
_r = _sp.run([sys.executable, os.path.join(REPO_ROOT, "scripts", "site", "stamp_assets.py"), "--check"],
             capture_output=True, text=True)
run_check("0", "0b", "Pages' style and script links have current version tags (stamp_assets.py)",
          _r.returncode == 0, " ".join(_r.stdout.split())[:300])


# ══════════════════════════════════════════════════════════════════════════════
# SECTION 1 — STRUCTURAL CHECKS
# ══════════════════════════════════════════════════════════════════════════════
print("\n[Section 1] Structural checks...", flush=True)

for season, yr in SEASONS:
    df = season_dfs[season]

    # 1a. Column count
    ok = len(df.columns) == N_COLS
    run_check("1", "1a", f"{season} column count={N_COLS}", ok,
              f"got {len(df.columns)}" if not ok else "")

    # 1b. No duplicate players (known exceptions: two real players of the same name in one season)
    KNOWN_DUPES = {"2007-08": {"Marcus Williams"}, "2008-09": {"Marcus Williams"},
                   "2012-13": {"Chris Johnson"}, "2013-14": {"Tony Mitchell"}}
    dupes_mask = df["Player"].duplicated(keep=False)
    dupe_names = set(df.loc[dupes_mask, "Player"].tolist())
    unexpected_dupes = dupe_names - KNOWN_DUPES.get(season, set())
    ok = len(unexpected_dupes) == 0
    run_check("1", "1b", f"{season} no duplicate players", ok,
              f"unexpected dupes: {sorted(unexpected_dupes)[:5]}" if not ok else "")

    # 1c. No literal "nan" / "NaN" strings
    nan_mask = (df == "nan") | (df == "NaN")
    ok = not nan_mask.any().any()
    details = ""
    if not ok:
        bad_cols = [c for c in df.columns if nan_mask[c].any()]
        details = f"cols with 'nan' strings: {bad_cols[:5]}"
    run_check("1", "1c", f"{season} no literal 'nan' strings", ok, details)

    # 1d. Year column matches season
    bad_year = df[df["Year"] != season_of(season)]
    ok = len(bad_year) == 0
    run_check("1", "1d", f"{season} Year column = '{season_of(season)}'", ok,
              f"{len(bad_year)} rows with wrong Year: {bad_year['Year'].unique().tolist()}"
              if not ok else "")

    # 1e. Season type = "RS" (or "Playoffs") for all rows
    bad_st = df[df["Season type"] != type_of(season)]
    ok = len(bad_st) == 0
    run_check("1", "1e", f"{season} Season type = '{type_of(season)}'", ok,
              f"{len(bad_st)} rows with wrong type: {bad_st['Season type'].unique().tolist()}"
              if not ok else "")

    # 1f. Games and Minutes must be positive; Possessions may be blank (players with no PBPStats data).
    #     Known exception: NBA.com lists Tyson Chandler's one 2019-20 playoff game with 0 minutes.
    KNOWN_NO_MINUTES = {"2019-20 Playoffs": {"Tyson Chandler"}}
    for col in ["Games", "Minutes"]:
        vals = f(df, col)
        bad = df[((vals.isna()) | (vals <= 0)) & ~df["Player"].isin(KNOWN_NO_MINUTES.get(season, set()))]
        ok = len(bad) == 0
        run_check("1", "1f", f"{season} {col} > 0 for all rows", ok,
                  f"{len(bad)} rows with {col} <= 0 or missing" if not ok else "")
    # Possessions: only fail if present (non-blank) but <= 0
    poss_vals = f(df, "Possessions")
    poss_blank = df["Possessions"] == ""
    bad_poss = df[~poss_blank & (poss_vals.isna() | (poss_vals <= 0))]
    ok = len(bad_poss) == 0
    run_check("1", "1f", f"{season} Possessions > 0 when present", ok,
              f"{len(bad_poss)} rows with non-blank Possessions <= 0" if not ok else "")

    # 1g. Has data? columns contain only "True", "False", or blank
    valid = {"True", "False", ""}
    for col in HAS_DATA_COLS:
        if col not in df.columns:
            run_check("1", "1g", f"{season} {col} valid values", False,
                      "column missing")
            continue
        bad_vals = df[~df[col].isin(valid)][col].unique()
        ok = len(bad_vals) == 0
        run_check("1", "1g", f"{season} '{col}' valid values", ok,
                  f"unexpected values: {bad_vals.tolist()[:5]}" if not ok else "")

# 1h. Play-type rows from the Synergy archive (docs/filling_every_cell_plan.md, 1g; config FILL_SYNERGY).
#     "full" seasons: nothing estimated, and (where the raw archive table is here) every row NBA.com
#     doesn't list equals Synergy's. "to_date" seasons: no estimated row ends below Synergy's count.
if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)
from scripts.calculate.config import FILL_SYNERGY, FILL_SYNERGY_PLAYOFFS  # noqa: E402

_K3 = ["PLAYER_ID", "TEAM_ID", "PLAY_TYPE"]
_FILL = [(s, m, "regular", s) for s, m in FILL_SYNERGY.items()] + \
        [(s, m, "playoffs", f"{s} Playoffs") for s, m in FILL_SYNERGY_PLAYOFFS.items()]
for _s0, _mode, _slug, _s in _FILL:
    _pt_path = os.path.join(REPO_ROOT, "assets", "data", "staging", f"{_s0}__{_slug}__playtypes.parquet")
    if not os.path.exists(_pt_path):
        run_check("1", "1h", f"{_s} play-type table exists", False, _pt_path)
        continue
    _pt = pd.read_parquet(_pt_path)
    if _mode == "full":
        _n_est = int((_pt["SOURCE"] == "filled").sum())
        run_check("1", "1h", f"{_s} no estimated play-type rows (Synergy archive season)", _n_est == 0,
                  f"{_n_est} rows estimated" if _n_est else "")
        _raw = os.path.join(REPO_ROOT, "assets", "data", "raw", _s0, _slug, "synergy_playtypes.parquet")
        if os.path.exists(_raw):
            _syn = pd.read_parquet(_raw)
            _syn = _syn[_syn["PLAYER_ID"].notna()].astype({"PLAYER_ID": "int64"}).set_index(_K3)["POSS"]
            _from = _pt[_pt["SOURCE"] == "synergy"].set_index(_K3)["POSS"]
            # Turnovers re-filed onto catch plays (scripts/stage/refile_turnovers.py) brought their
            # possessions; the archive is compared with the rows before that
            if "REFILED" in _pt.columns:
                _from = _from - _pt[_pt["SOURCE"] == "synergy"].set_index(_K3)["REFILED"].fillna(0.0)
            # Before the remainder spread the rows equal Synergy's exactly. The spread moves them by his
            # last 1-2 box-score shots, in proportion (so 3 plays or 2% of the row), plus whatever his NBA.com rows fall short of Synergy's for the
            # same play types (an NBA.com row is kept unless it misses games Synergy's covers).
            _lst = _pt[_pt["SOURCE"].isin(["listed", "kept"])].set_index(_K3)["POSS"]
            _short = ((_syn.reindex(_lst.index).astype(float) - _lst).clip(lower=0)
                      .groupby(level=[0, 1]).sum())
            _base = _syn.reindex(_from.index).astype(float)
            # Where his rows all come from the archive (every row before 2013-14), the fill scales them in
            # proportion to his box score: up for games the archive missed and his remainder, down where the
            # archive counted more plays than his box score holds. So each row is checked against Synergy's
            # x one factor per player and team (his rows from the archive / Synergy's).
            _pt_k = _from.index.droplevel(2)
            _ratio = _from.groupby(level=[0, 1]).sum() / _base.groupby(level=[0, 1]).sum()
            _only = ~_pt_k.isin(_lst.index.droplevel(2))
            _base = _base * np.where(_only, _ratio.reindex(_pt_k).fillna(1.0).to_numpy(), 1.0)
            _allow = (np.maximum(3, 0.02 * _base.to_numpy())
                      + _short.reindex(_from.index.droplevel(2)).fillna(0.0).to_numpy())
            _err = (_from - _base).abs()
            _bad = int((_err.to_numpy() > _allow).sum())
            run_check("1", "1h", f"{_s} rows from Synergy within 3 plays or 2% of the archive (plus his "
                      f"NBA.com rows' shortfall)", _bad == 0,
                      f"{_bad} rows off by more than allowed; max {_err.max():.1f}" if _bad else "")
    if "REFILED" in _pt.columns:
        # Re-filing moves turnovers (each with its possession) between his play types: his totals stay,
        # nothing goes below zero, and catch plays only take
        _net = _pt.groupby(["PLAYER_ID", "TEAM_ID"])["REFILED"].sum().abs()
        _neg = int(((_pt["TOV"] < -1e-9) | (_pt["POSS"] < -1e-9)).sum())
        _cat = _pt[_pt["PLAY_TYPE"].isin(["Spotup", "OffScreen", "Handoff", "Cut", "PRRollman"])]
        run_check("1", "1h", f"{_s} re-filed turnovers keep his totals; no row below zero",
                  float(_net.max()) < 1e-6 and _neg == 0 and bool((_cat["REFILED"] >= -1e-9).all()),
                  f"largest net change {_net.max():.4f}; {_neg} rows below zero")
    if _mode != "full":
        _f = _pt[_pt["SOURCE"] == "filled"]
        _short = (_f["FLOOR_POSS"] - _f["POSS"]).clip(lower=0)
        run_check("1", "1h", f"{_s} estimated rows at or above Synergy's count to its cutoff",
                  float(_short.sum()) < 20 and float(_short.max()) < 1,
                  f"{int((_short > 0.01).sum())} rows short by {_short.sum():.1f} plays in all, max {_short.max():.2f}")


# ══════════════════════════════════════════════════════════════════════════════
# SECTION 2 — ACCOUNTING IDENTITIES
# ══════════════════════════════════════════════════════════════════════════════
print("[Section 2] Accounting identities...", flush=True)

TOL = 0.01

# For identities involving categories that may be blank for a given player,
# use fillna_zero=True so missing categories count as 0.

for season, yr in SEASONS:
    df = season_dfs[season]

    # For 2a-2c: only check rows where all 5 category has_data flags are True.
    # Players with partial data (e.g. passing but no on-ball) have PM/FR in Total
    # but blank in individual columns; restricting to fully-gated rows avoids false failures.
    has_all_cats = (
        (df.get("Has data? On-ball",           pd.Series("", index=df.index)) == "True") &
        (df.get("Has data? Off-ball: Space",   pd.Series("", index=df.index)) == "True") &
        (df.get("Has data? Off-ball: Crash",   pd.Series("", index=df.index)) == "True") &
        (df.get("Has data? Transition",        pd.Series("", index=df.index)) == "True")
    )
    df_all_cats = df[has_all_cats]

    # 2a. Total PC/g = sum of category PC/g
    max_e, n, rows = identity_check(df_all_cats, "Total PC/g",
        ["On-ball PC/g", "Off-ball: Space PC/g",
         "Off-ball: Crash PC/g", "Off-ball: Connect PC/g", "Transition PC/g"],
        tol=TOL, fillna_zero=True)
    run_check("2", "2a", f"{season} Total PC/g = Σ category PC/g",
              n == 0, f"max_err={max_e:.4f}, n_fail={n}" + (
                  "\n" + fmt_failures(rows, ["Player", "Total PC/g"]) if n else ""))

    # 2b. Total Plays/g = sum of category Plays/g
    max_e, n, rows = identity_check(df_all_cats, "Total Plays/g",
        ["On-ball Plays/g", "Off-ball: Space Plays/g",
         "Off-ball: Crash Plays/g", "Off-ball: Connect Plays/g", "Transition Plays/g"],
        tol=TOL, fillna_zero=True)
    run_check("2", "2b", f"{season} Total Plays/g = Σ category Plays/g",
              n == 0, f"max_err={max_e:.4f}, n_fail={n}" + (
                  "\n" + fmt_failures(rows, ["Player", "Total Plays/g"]) if n else ""))

    # 2c. Total rPC/g = sum of category rPC/g
    max_e, n, rows = identity_check(df_all_cats, "Total rPC/g",
        ["On-ball rPC/g", "Off-ball: Space rPC/g",
         "Off-ball: Crash rPC/g", "Off-ball: Connect rPC/g", "Transition rPC/g"],
        tol=TOL, fillna_zero=True)
    run_check("2", "2c", f"{season} Total rPC/g = Σ category rPC/g",
              n == 0, f"max_err={max_e:.4f}, n_fail={n}" + (
                  "\n" + fmt_failures(rows, ["Player", "Total rPC/g"]) if n else ""))

    df_ob = df[df.get("Has data? On-ball", pd.Series("", index=df.index)) == "True"]

    # 2d. Total rPC/g = Scoring rPC/g + Playmaking rPC/g (blank counts as 0)
    max_e, n, rows = identity_check(df, "Total rPC/g",
        ["Scoring rPC/g", "Playmaking rPC/g"],
        tol=TOL, fillna_zero=True)
    run_check("2", "2d", f"{season} Total rPC/g = Scoring + Playmaking",
              n == 0, f"max_err={max_e:.6f}, n_fail={n}" + (
                  "\n" + fmt_failures(rows, ["Player", "Scoring rPC/g", "Playmaking rPC/g", "Total rPC/g"]) if n else ""))

    # 2g–2i. Half court = On-ball + Space + Crash + Connect
    # Only check rows where all 4 HC category flags are True
    has_all_hc = (
        (df.get("Has data? On-ball",           pd.Series("", index=df.index)) == "True") &
        (df.get("Has data? Off-ball: Space",   pd.Series("", index=df.index)) == "True") &
        (df.get("Has data? Off-ball: Crash",   pd.Series("", index=df.index)) == "True")
    )
    df_all_hc = df[has_all_hc]
    for metric, label in [("PC/g", "2g"), ("Plays/g", "2h"), ("rPC/g", "2i")]:
        max_e, n, rows = identity_check(df_all_hc, f"Half court {metric}",
            [f"On-ball {metric}",
             f"Off-ball: Space {metric}", f"Off-ball: Crash {metric}", f"Off-ball: Connect {metric}"],
            tol=TOL, fillna_zero=True)
        run_check("2", label, f"{season} Half court {metric} = Σ HC categories",
                  n == 0, f"max_err={max_e:.4f}, n_fail={n}" + (
                      "\n" + fmt_failures(rows, ["Player"]) if n else ""))

    # 2j–2l. Off-ball = Space + Crash + Connect
    # Only check rows where all 3 off-ball category flags are True
    has_all_ob = (
        (df.get("Has data? Off-ball: Space",   pd.Series("", index=df.index)) == "True") &
        (df.get("Has data? Off-ball: Crash",   pd.Series("", index=df.index)) == "True")
    )
    df_all_ob = df[has_all_ob]
    for metric, label in [("PC/g", "2j"), ("Plays/g", "2k"), ("rPC/g", "2l")]:
        max_e, n, rows = identity_check(df_all_ob, f"Off-ball {metric}",
            [f"Off-ball: Space {metric}",
             f"Off-ball: Crash {metric}", f"Off-ball: Connect {metric}"],
            tol=TOL, fillna_zero=True)
        run_check("2", label, f"{season} Off-ball {metric} = Σ off-ball categories",
                  n == 0, f"max_err={max_e:.4f}, n_fail={n}" + (
                      "\n" + fmt_failures(rows, ["Player"]) if n else ""))

    # 2m. On-ball rPC/g = On-ball Scoring rPC/g + On-ball Playmaking rPC/g
    # Only check rows where has_ob = True
    max_e, n, rows = identity_check(df_ob, "On-ball rPC/g",
        ["On-ball Scoring rPC/g", "On-ball Playmaking rPC/g"],
        tol=TOL, fillna_zero=True)
    run_check("2", "2m", f"{season} On-ball rPC/g = Scoring + Playmaking",
              n == 0, f"max_err={max_e:.4f}, n_fail={n}" + (
                  "\n" + fmt_failures(rows, ["Player", "On-ball rPC/g", "On-ball Scoring rPC/g", "On-ball Playmaking rPC/g"]) if n else ""))

# 2n–2q: 2024-25 only, require pipeline intermediates
print("  [2n-2q] Loading pipeline intermediates for 2024-25...", end=" ", flush=True)

if REPO_ROOT not in sys.path:
    sys.path.insert(0, REPO_ROOT)
import scripts.calculate.build_season as bs
from scripts.calculate.config import build_config

_stg = pd.read_parquet(os.path.join(REPO_ROOT, "assets", "data", "staging",
                                     f"{PRIMARY_SEASON}__regular.parquet"))
_cfg = build_config(os.path.join(REPO_ROOT, "assets", "data", "raw",
                                  PRIMARY_SEASON, "regular", "ctg_league_averages.json"))
bs.passing_config(_cfg, PRIMARY_SEASON, json.load(open(os.path.join(
    REPO_ROOT, "assets", "data", "raw", PRIMARY_SEASON, "regular",
    "pct_ast_pts_in_pa.json")))["values"]["PCT_AST_PTS_IN_PA"], _stg)
_stg = bs.compute_scoring_share_of_tov(_stg)

_pt1a = {pt["slug"]: bs.phase1a_playtype(_stg, pt["slug"]) for pt in bs.PLAYTYPES}
_pt2, _tr_agg = bs.phase2_transition(_stg, _cfg)
_pt3a, _agg3a = bs.phase3a_passing(_stg, _pt1a, _pt2, _cfg)
_pt3b = bs.phase3b_passing(_pt3a, _tr_agg["TR_PPP_RATIO"], _cfg, _agg3a["CN_PPP_RATIO"])
_ob   = bs.onball_averages(_pt1a, _pt3b, _cfg)
_pt3b = bs.hc_playmaking_pab(_pt3b, _ob, _cfg)
_gp   = _stg.groupby("PLAYER_ID")["nba_trad__GP"].first()
_csv  = season_dfs[PRIMARY_SEASON].copy()
_csv["_pid"] = _csv["Player"].map(
    _pt3a.set_index("Player")["PLAYER_ID"].to_dict()
)
print("done.")

# ── Helper: compare CSV column/g * Games to expected per-player totals ─────────
_pid_to_name = _pt3a.set_index("PLAYER_ID")["Player"].to_dict()

def intermediate_identity_check(check_id, label, csv_col, expected_by_pid,
                                 has_flag, tol_per_game=0.01):
    """
    For each CSV row where has_flag='True' and PLAYER_ID is known:
        compare  csv_col/g * Games  vs  expected_by_pid[PLAYER_ID]
    Tolerance: tol_per_game * Games (i.e. 0.01 pts per game played).
    """
    failures = []
    n_checked = 0
    for _, row in _csv[_csv[has_flag] == "True"].iterrows():
        pid = row.get("_pid", np.nan)
        if pd.isna(pid) or pid not in expected_by_pid.index:
            continue
        gp_v  = pd.to_numeric(row["Games"], errors="coerce")
        csv_v = pd.to_numeric(row[csv_col],  errors="coerce")
        if pd.isna(gp_v) or gp_v == 0 or pd.isna(csv_v):
            continue
        exp   = expected_by_pid[pid]
        if pd.isna(exp):
            continue
        csv_total = csv_v * gp_v
        err       = abs(csv_total - exp)
        tol       = tol_per_game * gp_v
        n_checked += 1
        if err > tol:
            failures.append({
                "Player":   row["Player"],
                "csv_tot":  f"{csv_total:.3f}",
                "expected": f"{exp:.3f}",
                "err":      f"{err:.4f}",
                "tol":      f"{tol:.3f}",
            })
    details = (fmt_failures(failures, ["Player", "csv_tot", "expected", "err", "tol"])
               if failures else f"n_checked={n_checked}")
    run_check("2", check_id, f"{PRIMARY_SEASON} {label}",
              len(failures) == 0, details)

# ── Build intermediate per-player totals ──────────────────────────────────────
OB_SLUGS = ["iso", "prballhandler", "postup", "misc"]

# On-ball scoring PTS and scoring plays (sum across 4 HC slugs)
_ob_sc_pts   = pd.Series(dtype=float)
_ob_sc_plays = pd.Series(dtype=float)
for _s in OB_SLUGS:
    _sub = _pt1a[_s].set_index("PLAYER_ID")
    _ob_sc_pts   = _ob_sc_pts.add(  _sub["pts"],          fill_value=0.0)
    _ob_sc_plays = _ob_sc_plays.add(_sub["scoring_plays"], fill_value=0.0)

# On-ball passing points and plays (passes out of his own isolation, pick-and-roll and post-ups)
_hc_pm_pts   = _pt3b.set_index("PLAYER_ID")["est_ob_pm_pts"]
_hc_pm_plays = _pt3b.set_index("PLAYER_ID")["est_ob_pm_plays"]

# Transition scoring PTS, scoring plays, playmaking PTS, playmaking plays
_tr_sc_pts   = _pt2.set_index("PLAYER_ID")["pts"]
_tr_sc_plays = _pt2.set_index("PLAYER_ID")["scoring_plays"]
_tr_pm = _pt3b.set_index("PLAYER_ID")[["est_tr_pm_pts", "est_tr_pm_plays_final"]].reindex(_tr_sc_pts.index).fillna(0.0)
_tr_pm_pts   = _tr_pm["est_tr_pm_pts"]
_tr_pm_plays = _tr_pm["est_tr_pm_plays_final"]

# 2n. On-ball PC/g * Games = OB scoring PTS + HC playmaking PTS
intermediate_identity_check(
    "2n",
    "On-ball PC/g * Games = OB scoring PTS + on-ball passing PTS",
    "On-ball PC/g",
    _ob_sc_pts.add(_hc_pm_pts, fill_value=0.0),
    "Has data? On-ball",
)

# 2o. On-ball Plays/g * Games = OB scoring plays + HC playmaking plays
intermediate_identity_check(
    "2o",
    "On-ball Plays/g * Games = OB scoring plays + on-ball passing plays",
    "On-ball Plays/g",
    _ob_sc_plays.add(_hc_pm_plays, fill_value=0.0),
    "Has data? On-ball",
)

# 2p. Transition PC/g * Games = TR scoring PTS + TR playmaking PTS
intermediate_identity_check(
    "2p",
    "Transition PC/g * Games = TR scoring PTS + TR playmaking PTS",
    "Transition PC/g",
    _tr_sc_pts.add(_tr_pm_pts, fill_value=0.0),
    "Has data? Transition",
)

# 2q. Transition Plays/g * Games = TR scoring plays + TR playmaking plays
intermediate_identity_check(
    "2q",
    "Transition Plays/g * Games = TR scoring plays + TR playmaking plays",
    "Transition Plays/g",
    _tr_sc_plays.add(_tr_pm_plays, fill_value=0.0),
    "Has data? Transition",
)

# ── Volume credit (off-ball play types, putbacks, transition) ─────────────────
import scripts.calculate.volume_baseline as vb

# 2r. Player shares of volume lie in [0, 1]
_bad = {k: v for k, v in _cfg["VOLUME_SHARE"].items() if not 0.0 <= v <= 1.0}
run_check("2", "2r", "VOLUME_SHARE values in [0, 1] for the seven play types and connective passing",
          len(_bad) == 0 and set(_cfg["VOLUME_SHARE"]) == set(vb.VOLUME_KEYS) | {"connective"}, str(_bad) if _bad else "")

# 2s. Every qualified player with play-type data has a position index
_pos = vb.load_positions(os.path.join(REPO_ROOT, "assets", "data", "raw", PRIMARY_SEASON, "regular",
                                      "bbref_positions.parquet"))
_vol_plays = {k: _pt1a[k].set_index("PLAYER_ID")["scoring_plays"] for k in vb.OFFBALL_KEYS}
_vol_plays["transition"] = _tr_sc_plays.add(_pt3b.set_index("PLAYER_ID")["est_tr_pm_plays_final"]
                                            .reindex(_tr_sc_plays.index).fillna(0.0))
_vol = vb.expected_plays(_stg, _vol_plays, _pos, _cfg)
_vp = _vol.drop_duplicates("PLAYER_ID").set_index("PLAYER_ID")
_poss = _stg.dropna(subset=["PLAYER_ID"]).drop_duplicates("PLAYER_ID")
_poss = _poss.set_index(_poss["PLAYER_ID"].astype("int64"))["pbp__OffPoss"]
_qual = _vp[_poss.reindex(_vp.index).fillna(0) >= POSS_MIN]
_nopos = _qual[_qual["position_index"].isna()]
run_check("2", "2s", f"{PRIMARY_SEASON} every qualified player with play-type data has a position index",
          len(_nopos) == 0, f"missing for {len(_nopos)} of {len(_qual)}" if len(_nopos) else f"n={len(_qual)}")

# 2t. Expected plays add up to actual plays for each play type (volume part sums to zero)
_sums = _vol.groupby("key")[["plays", "expected"]].sum()
_err = (_sums["plays"] - _sums["expected"]).abs().max()
run_check("2", "2t", f"{PRIMARY_SEASON} expected plays sum to actual plays per play type", _err < 1e-6,
          f"max |sum plays - sum expected| = {_err:.2e}")

# 2u. Group rPC/g * Games = sum over its play types of (pts + penalty * TOVs) - net baseline,
#     net baseline = (n - x) * play-type net average + x * on-ball net average, x = share * (n - E),
#     net = points per scoring play + penalty * TOVs per scoring play
def _group_pc(slugs):
    tot = pd.Series(dtype=float)
    pen = _cfg["CTG_TOV_PENALTY"]
    for k in slugs:
        t = _pt1a[k].set_index("PLAYER_ID")
        t.index = t.index.astype("int64")
        v = _vol[_vol["key"] == k].set_index("PLAYER_ID")
        n = v["plays"]
        pts = t["pts"].reindex(v.index).fillna(0.0)
        tovs = t["scoring_tovs"].reindex(v.index).fillna(0.0)
        net = (t["pts"].sum() + pen * t["scoring_tovs"].sum()) / t["scoring_plays"].sum()
        x = _cfg["VOLUME_SHARE"][k] * (n - v["expected"])
        base = (n - x) * net + x * _ob["OB_NET_PPP"]
        tot = tot.add(pts + pen * tovs - base, fill_value=0.0)
    return tot

# Space and Crash share Roll/Pop (rolls in Crash, pops in Space), so they're checked together
_csv["_space_crash"] = (f(_csv, "Off-ball: Space rPC/g").fillna(0.0)
                        + f(_csv, "Off-ball: Crash rPC/g").fillna(0.0))
intermediate_identity_check("2u", "Off-ball: Space + Crash rPC/g * Games = sum of play-type PC with volume credit",
                            "_space_crash",
                            _group_pc(["spotup", "offscreen", "handoff", "prrollman", "cut", "offrebound"]),
                            "Has data? Off-ball: Space")

# 2za. League PC nets to zero within each category, every season: each play type is judged against
#      its own league average, on-ball plays against the on-ball average, and padded passing against
#      the league's padded passing. Space and Crash together: Roll/Pop is judged as one play type and
#      shown as rolls in Crash and pops in Space.
_NET_TOL = {("Off-ball: Space", "Off-ball: Crash"): 0.01,
            "Off-ball: Connect": 0.01, "Transition": 0.01, "On-ball": 0.01}
_net_fail = []
for _s, _df in season_dfs.items():
    # team games: 30 teams x the season's games in the regular season; each playoff team's games
    _tg = (30 * f(_df, "Games").max() if type_of(_s) == "RS"
           else float(f(_df, "Games").groupby(_df["Tm"]).max().sum()))
    for _c, _tol in _NET_TOL.items():
        _v = sum(float((f(_df, f"{c} rPC/g") * f(_df, "Games")).sum())
                 for c in (_c if isinstance(_c, tuple) else (_c,))) / _tg
        _c = " + ".join(_c) if isinstance(_c, tuple) else _c
        if abs(_v) > _tol:
            _net_fail.append(f"{_s} {_c} {_v:+.3f} per team game (tol {_tol})")
run_check("2", "2za", "League PC nets to zero per category (points per team game), all seasons",
          len(_net_fail) == 0, "\n".join(_net_fail))

# 2x–2z. Shot-quality padding for PPPA (seasons from XFG_FIRST_SEASON on). Uses the current season
# from config/buckets.json, whose raw files the daily run ingests before this suite.
import scripts.calculate.shot_quality as sq
import scripts.calculate.passer_shooter_split as pss
with open(os.path.join(REPO_ROOT, "config", "buckets.json"), encoding="utf-8") as _f:
    _cur = json.load(_f)["current_season"]
if _cur >= _cfg["XFG_FIRST_SEASON"]:
    _raw_cur = os.path.join(REPO_ROOT, "assets", "data", "raw", _cur, "regular")
    _sq_path = os.path.join(_raw_cur, "nba_shot_quality.parquet")
    _has_sq = os.path.exists(_sq_path)
    run_check("2", "2x", f"{_cur} raw nba_shot_quality.parquet present", _has_sq, "" if _has_sq else _sq_path)
    if _has_sq:
        _cfg_c = build_config(os.path.join(_raw_cur, "ctg_league_averages.json"))
        with open(os.path.join(_raw_cur, "pct_ast_pts_in_pa.json"), encoding="utf-8") as _f:
            bs.passing_config(_cfg_c, _cur, json.load(_f)["values"]["PCT_AST_PTS_IN_PA"])
        _stg_c = bs.compute_scoring_share_of_tov(pd.read_parquet(os.path.join(
            REPO_ROOT, "assets", "data", "staging", f"{_cur}__regular.parquet")))
        _pt1a_c = {pt["slug"]: bs.phase1a_playtype(_stg_c, pt["slug"]) for pt in bs.PLAYTYPES}
        _pt2_c, _ = bs.phase2_transition(_stg_c, _cfg_c)
        _shots_c = sq.load_shot_quality(_sq_path)
        _spl = pss.split(_shots_c, _cfg_c)
        _sqe = sq.shot_quality_estimate(_shots_c, _cfg_c, shooters_part=_spl["shooters_part"])
        _p3c, _a3c = bs.phase3a_passing(_stg_c, _pt1a_c, _pt2_c, _cfg_c, shot_quality=_sqe)
        _p3c = _p3c[_p3c["playmaking_plays_ex_tov"] > 0]
        _w = _p3c["playmaking_plays_ex_tov"]
        _tavg = float((_p3c["pppa_target"] * _w).sum() / _w.sum())
        run_check("2", "2y", f"{_cur} shot-quality target averages LG_AVG_PPPA (weighted by playmaking plays)",
                  abs(_tavg - _a3c["LG_AVG_PPPA"]) < 1e-9,
                  f"target avg {_tavg:.6f}, LG_AVG_PPPA {_a3c['LG_AVG_PPPA']:.6f}")
        _lo = _p3c[["actual_pppa", "pppa_target"]].min(axis=1) - 1e-9
        _hi = _p3c[["actual_pppa", "pppa_target"]].max(axis=1) + 1e-9
        _out = int(((_p3c["pppa_padded"] < _lo) | (_p3c["pppa_padded"] > _hi)).sum())
        _qual_c = _stg_c.drop_duplicates("PLAYER_ID").set_index("PLAYER_ID")["pbp__OffPoss"]
        _tsd = float(_p3c.set_index("PLAYER_ID")["pppa_target"][
            _qual_c.reindex(_p3c["PLAYER_ID"]).fillna(0).to_numpy() >= POSS_MIN].std())
        run_check("2", "2z", f"{_cur} padded PPPA lies between actual PPPA and the shot-quality target; "
                  "target spread (SD, Poss >= 600) in [0.005, 0.15]",
                  _out == 0 and 0.005 <= _tsd <= 0.15, f"outside={_out}, target SD={_tsd:.4f}")

        # 2zb. Passer/shooter split: each part nets to zero across the league
        _fp = float(_spl["from_passers"].to_numpy().sum())
        _sp = float(_spl["shooters_part"].sum())
        run_check("2", "2zb", f"{_cur} passer and shooter parts of shot quality each net to zero",
                  abs(_fp) < 1e-6 and abs(_sp) < 1e-6, f"passers' parts {_fp:+.2e}, shooters' parts {_sp:+.2e}")

        # 2zc. Spreading across play types keeps each shooter's points (up to players with no row)
        _w8 = pss.playtype_weights(json.load(open(os.path.join(_raw_cur, "pct_ast_pts_in_pa.json"),
                                                  encoding="utf-8"))["intermediate"]["transition_cs_fraction"])
        _s1 = _stg_c.dropna(subset=["PLAYER_ID"]).drop_duplicates("PLAYER_ID")
        _s1 = _s1.set_index(_s1["PLAYER_ID"].astype("int64"))
        _fgm = pd.DataFrame({s: _s1[f"nba_pt_{s}__FGM"] for s in _w8})
        _adj, _lost = pss.spread(_spl["from_passers"], _fgm, _fgm.notna(), _w8)
        _diff = (_adj.sum(axis=1) - _spl["from_passers"].sum(axis=1)).abs()
        _norow = ~_fgm.notna().reindex(_diff.index).fillna(False).any(axis=1)
        _moved = float(_spl["from_passers"].abs().to_numpy().sum())
        _bad = float(_diff[~_norow].max()) if (~_norow).any() else 0.0
        _ok = _bad < 1e-6 and float(_diff[_norow].sum()) <= 0.10 * _moved
        run_check("2", "2zc", f"{_cur} shot quality from passers is kept when spread across play types "
                  "(players with no play-type row: under 10%)",
                  _ok, f"players with rows: max gap {_bad:.2e}; unspread (no rows) "
                       f"{float(_diff[_norow].sum()):.2f} of {_moved:.1f} pts")


# ══════════════════════════════════════════════════════════════════════════════
# SECTION 3 — RATE CONSISTENCY
# ══════════════════════════════════════════════════════════════════════════════
print("[Section 3] Rate consistency...", flush=True)

RATE_TOL   = 0.02
RORTG_TOL  = 0.1

RATE_GROUPS = [
    # (prefix, has_data_col)
    ("On-ball",             "Has data? On-ball"),
    ("Off-ball: Space",     "Has data? Off-ball: Space"),
    ("Off-ball: Crash",     "Has data? Off-ball: Crash"),
    ("Off-ball: Connect",   "Has data? Off-ball: Connect"),
    ("Transition",          "Has data? Transition"),
    ("Total",               "Has data? Any category"),
    ("Half court",          "Has data? On-ball"),        # present when on-ball present
    ("Off-ball",            "Has data? Off-ball: Space"),
    ("Scoring",             "Has data? Any category"),
    ("Playmaking",          "Has data? Passing"),
]

for season, yr in SEASONS:
    df = season_dfs[season]
    dff = df[pd.to_numeric(df["Possessions"], errors="coerce") >= POSS_MIN].copy()
    gp   = f(dff, "Games")
    mins = f(dff, "Minutes")
    poss = f(dff, "Possessions")

    for prefix, has_col in RATE_GROUPS:
        if has_col not in dff.columns:
            continue
        gate = dff[has_col] == "True"

        # Build column names: some prefixes have special PC column names
        if prefix == "Total":
            pg_col  = "Total rPC/g"
            p36_col = "Total rPC/36"
            p75_col = "Total rPC/75"
        else:
            pg_col  = f"{prefix} rPC/g"
            p36_col = f"{prefix} rPC/36"
            p75_col = f"{prefix} rPC/75"

        plays_g   = f"{prefix} Plays/g"
        rortg_col = f"{prefix} rORTG"

        # 3a. /36 and /75 consistency
        for rate, rate_col, divisor in [
            ("/36", p36_col, mins / 36),
            ("/75", p75_col, poss / 75),
        ]:
            if rate_col not in dff.columns:
                continue
            pg_v   = f(dff, pg_col)
            rate_v = f(dff, rate_col)
            div_v  = divisor.clip(lower=1e-9)
            computed = pg_v * gp / div_v
            err      = (computed - rate_v).abs()
            mask     = gate & pg_v.notna() & rate_v.notna()
            max_e    = float(err[mask].max()) if mask.sum() > 0 else 0.0
            n_fail   = int((err[mask] > RATE_TOL).sum())
            run_check("3", "3a", f"{season} {prefix} {rate} consistency",
                      n_fail == 0, f"max_err={max_e:.4f}, n_fail={n_fail}" if n_fail else "")

        # 3b. rORTG = 100 * rPC/g / Plays/g
        if rortg_col in dff.columns and plays_g in dff.columns:
            pg_v    = f(dff, pg_col)
            plays_v = f(dff, plays_g)
            rortg_v = f(dff, rortg_col)
            computed = 100.0 * pg_v / plays_v.replace(0, np.nan)
            err      = (computed - rortg_v).abs()
            mask     = gate & pg_v.notna() & plays_v.notna() & rortg_v.notna() & (plays_v > 0)
            max_e    = float(err[mask].max()) if mask.sum() > 0 else 0.0
            n_fail   = int((err[mask] > RORTG_TOL).sum())
            run_check("3", "3b", f"{season} {prefix} rORTG = 100*rPC/Plays",
                      n_fail == 0, f"max_err={max_e:.4f}, n_fail={n_fail}" if n_fail else "")


# ══════════════════════════════════════════════════════════════════════════════
# SECTION 4 — DATA GATING
# ══════════════════════════════════════════════════════════════════════════════
print("[Section 4] Data gating...", flush=True)

for season, yr in SEASONS:
    df = season_dfs[season]

    # 4a. If "Has data?" = False, metric cols should be blank ("")
    for has_col, metric_cols in CATEGORY_GATE.items():
        if has_col not in df.columns:
            continue
        no_data = df[df[has_col] == "False"]
        for mc in metric_cols:
            if mc not in df.columns:
                continue
            non_blank = no_data[no_data[mc] != ""]
            ok = len(non_blank) == 0
            run_check("4", "4a", f"{season} {has_col}=False → {mc} blank",
                      ok, f"{len(non_blank)} rows non-blank: "
                      + non_blank["Player"].head(3).tolist().__repr__()
                      if not ok else "")

    # 4b. If "Has data? Any category" = False, all metric cols blank
    no_any = df[df["Has data? Any category"] == "False"]
    for mc in ANY_CAT_METRIC_COLS:
        if mc not in df.columns:
            continue
        non_blank = no_any[no_any[mc] != ""]
        ok = len(non_blank) == 0
        run_check("4", "4b", f"{season} Any=False → {mc} blank",
                  ok, f"{len(non_blank)} rows non-blank" if not ok else "")

    # 4c. If "Has data? All" = True, every category flag should also be True
    all_true = df[df["Has data? All"] == "True"]
    sub_flags = [
        "Has data? On-ball",
        "Has data? Off-ball: Space", "Has data? Off-ball: Crash",
        "Has data? Transition",
    ]   # All doesn't include Passing: a player can have every category and no passing plays
    for flag in sub_flags:
        if flag not in df.columns:
            continue
        not_true = all_true[all_true[flag] != "True"]
        ok = len(not_true) == 0
        run_check("4", "4c", f"{season} Has data? All=True → {flag}=True",
                  ok, f"{len(not_true)} rows where All=True but {flag}!=True"
                  if not ok else "")


# ══════════════════════════════════════════════════════════════════════════════
# SECTION 5 — RANGE SANITY (2024-25, Poss >= 600)
# ══════════════════════════════════════════════════════════════════════════════
print("[Section 5] Range sanity...", flush=True)

df25 = season_dfs[PRIMARY_SEASON].copy()
df25["_poss"] = f(df25, "Possessions")
dff25 = df25[df25["_poss"] >= POSS_MIN].copy()

def range_check(col: str, lo: float, hi: float, label: str) -> None:
    v = f(dff25, col).dropna()
    if len(v) == 0:
        run_check("5", "5_range", label, False, "no data")
        return
    bad_lo = v[v < lo]
    bad_hi = v[v > hi]
    ok = len(bad_lo) == 0 and len(bad_hi) == 0
    details = ""
    if not ok:
        parts = []
        if len(bad_lo):
            parts.append(f"{len(bad_lo)} values < {lo} (min={v.min():.3f})")
        if len(bad_hi):
            parts.append(f"{len(bad_hi)} values > {hi} (max={v.max():.3f})")
        details = "; ".join(parts)
    run_check("5", "5_range", label, ok, details)

range_check("Total rPC/g",                       -5,  12,  "5a Total rPC/g in [-5, 12]")
range_check("Scoring rPC/g",                     -5,   6,  "5b Scoring rPC/g in [-5, 6]")
range_check("Playmaking rPC/g",                  -3,   6,  "5c Playmaking rPC/g in [-3, 6]")
range_check("Total creation usage",              0,    65, "5f Total creation usage in [0, 65]")
range_check("% Playmaking",                      0,  100, "5g % Playmaking in [0, 100]")

# 5e. rORTG columns in [-60, 60].
# For category rORTGs, only check players with >= 1 play/g in that category —
# players with < 1 play/g produce extreme but mathematically expected values.
# Off-ball and transition baselines depend on volume (higher below expected volume,
# lower above it), which widens rORTG for low-volume players.
for cat in ["On-ball", "Off-ball: Space", "Off-ball: Crash", "Off-ball: Connect",
            "Transition", "Total", "Scoring", "Playmaking"]:
    col = f"{cat} rORTG"
    plays_col = f"{cat} Plays/g"
    if col not in dff25.columns:
        continue
    if plays_col in dff25.columns:
        sub = dff25[pd.to_numeric(dff25[plays_col], errors="coerce") >= 1.0]
    else:
        sub = dff25
    v = pd.to_numeric(sub[col], errors="coerce").dropna()
    # rORTG on 1-2 plays a game swings widely: the volume charge for plays below expected is spread over
    # few plays (Elfrid Payton 2024-25: -64 on 1.07 Off-ball: Space plays a game)
    # On-ball includes the on-ball volume charge, spread over his on-ball plays. Since connective passing
    # left on-ball plays, players who rarely have the ball have few, so it runs lower (Taurean Prince
    # 2024-25: -71 on 1.0 on-ball plays a game). Transition: bad passes there are counted, and a few on 1-2
    # plays a game swing it too (Jordan Goodwin 2024-25: -72 on 1.3 transition plays a game, 38 in all)
    lo = -100 if cat == "On-ball" else -80 if cat == "Transition" else -70
    bad_lo = v[v < lo]
    bad_hi = v[v > 70]
    ok = len(bad_lo) == 0 and len(bad_hi) == 0
    details = ""
    if not ok:
        parts = []
        if len(bad_lo):
            parts.append(f"{len(bad_lo)} values < {lo} (min={v.min():.3f})")
        if len(bad_hi):
            parts.append(f"{len(bad_hi)} values > 70 (max={v.max():.3f})")
        details = "; ".join(parts)
    run_check("5", "5e", f"5e {col} in [{lo}, 70] (plays/g >= 1)", ok, details)

# 5h. No PC/g values exceeding 60
for cat in ["On-ball", "Off-ball: Space", "Off-ball: Crash", "Off-ball: Connect",
            "Transition", "Total", "Half court", "Off-ball", "Scoring", "Playmaking"]:
    col = f"{cat} PC/g"
    if col in dff25.columns:
        v = f(dff25, col).dropna()
        bad = v[v.abs() > 60]
        run_check("5", "5h", f"5h {col} |value| <= 60",
                  len(bad) == 0,
                  f"{len(bad)} values > 60 (max={v.abs().max():.2f})" if len(bad) else "")

# 5i. rORTG is blank with fewer than 10 plays in its category (MIN_PLAYS_RORTG), and never beyond 300 when shown.
# With almost no plays, rPC per 100 plays (rPC counts plays below expected) used to run to 1e93.
for season, yr in SEASONS:
    _df = season_dfs[season]
    _gp = f(_df, "Games")
    _n_low, _n_big, _worst = 0, 0, 0.0
    for col in [c for c in _df.columns if c.endswith(" rORTG")]:
        plays_col = col[:-len("rORTG")] + "Plays/g"
        if plays_col not in _df.columns:
            continue
        r = f(_df, col)
        plays = f(_df, plays_col) * _gp
        _n_low += int((r.notna() & (plays < bs.MIN_PLAYS_RORTG - 0.01)).sum())
        # On-ball: the volume charge on 10-25 on-ball plays reaches about -390 (Anthony Tolliver 2015-16)
        _n_big += int((r.abs() > (500 if col == "On-ball rORTG" else 300)).sum())
        _worst = max(_worst, float(r.abs().max()) if r.notna().any() else 0.0)
    run_check("5", "5i", f"{season} rORTG blank under {bs.MIN_PLAYS_RORTG:.0f} plays and within +/-300 (On-ball 500)",
              _n_low == 0 and _n_big == 0,
              f"{_n_low} shown under {bs.MIN_PLAYS_RORTG:.0f} plays, {_n_big} beyond the limit (max |rORTG|={_worst:.1f})"
              if (_n_low or _n_big) else "")

# 5i. No Plays/g values exceeding 50
for cat in ["On-ball", "Off-ball: Space", "Off-ball: Crash", "Off-ball: Connect",
            "Transition", "Total", "Half court", "Off-ball", "Scoring", "Playmaking"]:
    col = f"{cat} Plays/g"
    if col in dff25.columns:
        v = f(dff25, col).dropna()
        bad = v[v > 50]
        run_check("5", "5i", f"5i {col} <= 50",
                  len(bad) == 0,
                  f"{len(bad)} values > 50 (max={v.max():.2f})" if len(bad) else "")


# ══════════════════════════════════════════════════════════════════════════════
# SECTION 6 — COMBINED MASTER CSV
# ══════════════════════════════════════════════════════════════════════════════
print("[Section 6] Master CSV...", flush=True)

# 6a. Master CSV exists
ok = os.path.exists(MASTER_CSV)
run_check("6", "6a", "Master CSV exists", ok, MASTER_CSV if not ok else "")

if ok:
    master = pd.read_csv(MASTER_CSV, dtype=str, keep_default_na=False, na_filter=False)

    # 6b. Row count = sum of individual season row counts
    expected_rows = sum(len(season_dfs[s]) for s, _ in SEASONS)
    run_check("6", "6b", f"Master row count = {expected_rows}",
              len(master) == expected_rows,
              f"got {len(master)}, expected {expected_rows}" if len(master) != expected_rows else "")

    # 6c. All seasons present in Year column
    master_years = set(master["Year"].unique())
    expected_years = {season_of(s) for s, _ in SEASONS}
    missing = expected_years - master_years
    run_check("6", "6c", f"All {len(expected_years)} seasons present in master Year column",
              len(missing) == 0,
              f"missing: {sorted(missing)}" if missing else "")

    # 6d. Column count matches individual season CSVs
    run_check("6", "6d", f"Master column count = {N_COLS}",
              len(master.columns) == N_COLS,
              f"got {len(master.columns)}" if len(master.columns) != N_COLS else "")


# ══════════════════════════════════════════════════════════════════════════════
# SECTION 7 — BOX-SCORE STATS AND SHOT ZONES BY CONTEXT
# ══════════════════════════════════════════════════════════════════════════════
print("[Section 7] Box-score stats and shot zones by context...", flush=True)

import scripts.calculate.shot_zones as sz

CONTEXTS = {
    "On-ball": "Has data? On-ball",
    "Off-ball: Space": "Has data? Off-ball: Space", "Off-ball: Crash": "Has data? Off-ball: Crash",
    "Transition": "Has data? Transition",
}
OFFB_PARTS = ["Off-ball: Space", "Off-ball: Crash"]
BOX_STATS = {"Points": list(CONTEXTS) + ["Off-ball"],
             "Turnovers": list(CONTEXTS) + ["Off-ball", "Off-ball: Connect"],
             "Assists": ["On-ball", "Off-ball: Connect", "Off-ball", "Transition"]}

for season, yr in SEASONS:
    df = season_dfs[season]
    gp, mins, poss = f(df, "Games"), f(df, "Minutes"), f(df, "Possessions")

    # 7a. Off-ball Points = Space + Crash; Turnovers add Connect (his connective bad passes)
    for stat in ("Points", "Turnovers"):
        parts_ = OFFB_PARTS + (["Off-ball: Connect"] if stat == "Turnovers" else [])
        max_e, n_fail, rows = identity_check(df, f"Off-ball {stat}/g",
                                             [f"{c} {stat}/g" for c in parts_], fillna_zero=True)
        run_check("7", "7a", f"{season} Off-ball {stat}/g = sum of off-ball parts", n_fail == 0,
                  f"max_err={max_e:.4f}\n" + fmt_failures(rows, list(rows[0].keys())) if n_fail else "")

    # 7b. /36 and /75 match /g
    for stat, ctxs in BOX_STATS.items():
        for c in ctxs:
            pg = f(df, f"{c} {stat}/g")
            for rate, divisor in (("36", mins / 36), ("75", poss / 75)):
                rv = f(df, f"{c} {stat}/{rate}")
                err = (pg * gp / divisor.clip(lower=1e-9) - rv).abs()
                mask = pg.notna() & rv.notna() & (poss >= POSS_MIN)
                n_fail = int((err[mask] > RATE_TOL).sum())
                run_check("7", "7b", f"{season} {c} {stat}/{rate} consistency", n_fail == 0,
                          f"max_err={float(err[mask].max()):.4f}, n_fail={n_fail}" if n_fail else "")

    # 7c. Blank when the context has no data
    for c, has_col in CONTEXTS.items():
        no_data = df[df[has_col] == "False"]
        cols = [f"{c} Points/g", f"{c} Turnovers/g", f"{c} eFG%", f"{c} 3PT shot share"]
        bad = [col for col in cols if (no_data[col] != "").any()]
        run_check("7", "7c", f"{season} {has_col}=False -> {c} box-score and zone cols blank",
                  not bad, f"non-blank: {bad}" if bad else "")

    # 7d. Zone shares sum to 100 (context estimates and his real Total)
    for c in list(CONTEXTS) + ["Off-ball", "Total"]:
        tot = sum(f(df, f"{c} {z} shot share") for z in sz.ZONES)
        mask = tot.notna()
        n_fail = int(((tot[mask] - 100).abs() > 0.5).sum())
        run_check("7", "7d", f"{season} {c} zone shot shares sum to 100", n_fail == 0,
                  f"n_fail={n_fail}, e.g. {tot[mask][(tot[mask] - 100).abs() > 0.5].head(3).round(2).tolist()}"
                  if n_fail else "")

    # 7e. Every player with play-type shots has zone columns (zone sources cover the season). Before camera
    #     tracking (2013-14) only Total zones are published: no on-ball or off-ball zone columns.
    has_shots = f(df, "On-ball eFG%").notna() & (poss >= POSS_MIN)
    if season >= "2013-14":
        no_zone = df[has_shots & f(df, "On-ball 3PT shot share").isna()]
        run_check("7", "7e", f"{season} zone columns present for players with on-ball shots (Poss >= {POSS_MIN})",
                  len(no_zone) == 0, f"{len(no_zone)} missing: {no_zone['Player'].head(5).tolist()}" if len(no_zone) else "")
    else:
        no_zone = df[has_shots & f(df, "Total 3PT shot share").isna()]
        run_check("7", "7e", f"{season} Total zone columns present for players with shots (Poss >= {POSS_MIN})",
                  len(no_zone) == 0, f"{len(no_zone)} missing: {no_zone['Player'].head(5).tolist()}" if len(no_zone) else "")
        ctx_cols = [c for c in df.columns if c.endswith(("shot share", "ft eFG%", "3PT eFG%")) and not c.startswith("Total ")]
        n_ctx = int(sum(f(df, c).notna().sum() for c in ctx_cols))
        run_check("7", "7e", f"{season} no on-ball or off-ball zone columns (no tracking)", n_ctx == 0,
                  f"{n_ctx} values" if n_ctx else "")

    # 7f. Ranges: shares in [0, 100], eFG% in [0, 150], counts >= 0
    share_cols = [col for col in df.columns if col.endswith(" shot share")] + ["Transition playmaking ratio"]
    efg_cols = [col for col in df.columns if col.endswith(" eFG%")]
    count_cols = [col for col in df.columns if col.endswith(("Points/g", "Assists/g", "Turnovers/g"))]
    for cols, lo, hi, label in ((share_cols, 0, 100.0001, "shares in [0, 100]"),
                                (efg_cols, 0, 150.0001, "eFG% in [0, 150]"),
                                (count_cols, -1e-9, 1e9, "points, assists, turnovers >= 0")):
        bad = [col for col in cols if ((f(df, col) < lo) | (f(df, col) > hi)).any()]
        run_check("7", "7f", f"{season} {label}", not bad, f"out of range: {bad[:5]}" if bad else "")

# 7g. 2024-25: assists add up to his NBA.com assists; points, assists and turnovers over all contexts
#     come close to the box score (players with 1,500+ minutes)
_ast = _stg.drop_duplicates("PLAYER_ID").set_index("PLAYER_ID")["nba_pass__AST"].astype(float)
_ast_has = ((_csv["Has data? On-ball"] == "True") | (_csv["Has data? Transition"] == "True")
            | (_csv["Has data? Off-ball: Connect"] == "True"))
_csv["_ast_sum"] = (f(_csv, "On-ball Assists/g").fillna(0) + f(_csv, "Off-ball: Connect Assists/g").fillna(0)
                    + f(_csv, "Transition Assists/g").fillna(0)) * f(_csv, "Games")
_m = _csv[_ast_has & _csv["_pid"].notna()]
_err = (_m["_ast_sum"] - _m["_pid"].map(_ast)).abs()
run_check("7", "7g", f"{PRIMARY_SEASON} On-ball + Connect + Transition Assists = NBA.com assists", int((_err > 0.5).sum()) == 0,
          f"{int((_err > 0.5).sum())} players off by > 0.5, max {_err.max():.2f}" if (_err > 0.5).any() else "")
_box = _stg.drop_duplicates("PLAYER_ID").set_index("PLAYER_ID")[["nba_trad__PTS", "nba_trad__AST", "nba_trad__TOV"]].astype(float)
_big = _csv[(f(_csv, "Minutes") >= 1500) & _csv["_pid"].notna()]
for stat, ctxs, box_col, lo, hi in (("Points", ["On-ball", "Off-ball", "Transition"], "nba_trad__PTS", 0.999, 1.001),
                                    ("Assists", ["On-ball", "Off-ball", "Transition"], "nba_trad__AST", 0.99, 1.01),
                                    ("Turnovers", ["On-ball", "Off-ball", "Transition"], "nba_trad__TOV", 0.95, 1.05)):
    tot = sum(f(_big, f"{c} {stat}/g").fillna(0) for c in ctxs) * f(_big, "Games")
    ratio = float(tot.sum() / _big["_pid"].map(_box[box_col]).sum())
    run_check("7", "7g", f"{PRIMARY_SEASON} {stat} over contexts / box score in [{lo}, {hi}]",
              lo <= ratio <= hi, f"ratio={ratio:.3f}" if not lo <= ratio <= hi else "")

# 7j. Every season: each player's play types add up to his box score (staging fills the play types
#     NBA.com doesn't list), and his context Points add up to his box-score points
_sum_fail = []
_TOL_BOX = 1.5   # NBA.com's game log (the fill's box score per team) and season totals differ by a stat
                 # correction or so for a few players
for _s, _df in season_dfs.items():
    _sp = os.path.join(REPO_ROOT, "assets", "data", "staging", f"{season_of(_s)}__{slug_of(_s)}.parquet")
    if not os.path.exists(_sp):
        _sum_fail.append(f"{_s}: no staging")
        continue
    _st = pd.read_parquet(_sp).dropna(subset=["PLAYER_ID"]).drop_duplicates("PLAYER_ID")
    _st = _st[_st["nba_pt_spotup__POSS"].notna()]
    _slugs = [pt["slug"] for pt in bs.PLAYTYPES] + ["transition"]
    for _stat, _box, _extra in (("FGA", "nba_trad__FGA", None), ("FGM", "nba_trad__FGM", None),
                                ("TOV", "nba_trad__TOV", None), ("PTS", "nba_trad__PTS", "nba_ft__OUTSIDE_FTM")):
        _tot = sum(_st[f"nba_pt_{_k}__{_stat}"].fillna(0) for _k in _slugs)
        if _extra:
            _tot = _tot + _st[_extra].fillna(0)
        _gap = (_tot - _st[_box].astype(float)).abs()
        if (_gap > _TOL_BOX).any():
            _sum_fail.append(f"{_s} {_stat}: {int((_gap > _TOL_BOX).sum())} players off by > {_TOL_BOX} (max {_gap.max():.1f})")
    _pts = _st.dropna(subset=["Player"]).drop_duplicates("Player", keep=False).set_index("Player")["nba_trad__PTS"].astype(float)
    _ctx = sum(f(_df, f"{c} Points/g").fillna(0) for c in ["On-ball", "Off-ball", "Transition"]) * f(_df, "Games")
    _g = (_ctx.to_numpy() - _df["Player"].map(_pts).to_numpy())
    _g = np.abs(_g[~np.isnan(_g)])
    if (_g > _TOL_BOX).any():
        _sum_fail.append(f"{_s} context Points: {int((_g > _TOL_BOX).sum())} players off by > {_TOL_BOX} (max {_g.max():.1f})")
run_check("7", "7j", "All seasons: play types add up to the box score (FGA, FGM, TOV, PTS) and context Points "
          "add up to box-score points", not _sum_fail, "; ".join(_sum_fail))

# 7k. Each passer's share of assisted points within one dribble: between 0 and 1, and the league's
#     assisted points within one dribble stay PCT_AST_PTS_IN_PA of the total (within 0.1%)
_sh = bs.ast_pts_within_dribble(_stg, _cfg)
_ap = bs.made_shot_ast_pts(_stg.drop_duplicates("PLAYER_ID").set_index("PLAYER_ID"), _cfg)
_lg_sh = float((_sh * _ap.reindex(_sh.index)).sum() / _ap.sum())
_ok = bool(_sh.between(0, 1).all()) and abs(_lg_sh / _cfg["PCT_AST_PTS_IN_PA"] - 1) < 0.001       and _stg["pbp_ast__PTS"].sum() > 0
run_check("7", "7k", f"{PRIMARY_SEASON} passers' shares of assisted points within one dribble are in [0, 1] and "
          "average PCT_AST_PTS_IN_PA", _ok,
          "" if _ok else f"range {_sh.min():.3f}-{_sh.max():.3f}, league {_lg_sh:.4f} vs {_cfg['PCT_AST_PTS_IN_PA']:.4f}")

# 7h. 2024-25 estimate: each player's estimated attempts add up to his real zone attempts (scaled to his
#     play-type FGA) and to his FGA in each play type; on-ball play types have no catch-and-shoot threes
_zs = _stg.drop_duplicates("PLAYER_ID").set_index("PLAYER_ID")
_zin = pd.DataFrame(index=_zs.index)
for _s in sz.SLUGS:
    for _a, _b in (("fga", "FGA"), ("fgm", "FGM"), ("fg3m", "FG3M")):
        _zin[f"{_a}_{_s}"] = _zs[f"nba_pt_{_s}__{_b}"]
sz.zone_inputs(_zs, _zin)
for _k in ("cs", "pu"):
    for _x in ("FG2A", "FG2M", "FG3A", "FG3M"):
        _zin[f"{_k}_{_x}"] = _zs[f"nba_trk__{_k}_{_x}"]
_zin = _zin.astype(float)
_est = sz.estimate(_zin)
_att, _mk = _est["att"], _est["mk"]
_ptf = sum(_zin.loc[_att.index, f"fga_{_s}"].fillna(0) for _s in sz.SLUGS)
_real = pd.DataFrame({z: _zin.loc[_att.index, f"share_{b}"] for z, b in zip(sz.ZONES, sz.ZONE_KEYS)})
_real = _real.div(_real.sum(axis=1), axis=0).mul(_ptf, axis=0)
# A few low-volume players' play-type numbers can't hold their zone totals (e.g. more threes than his
# play-type FGA minus 2PM allow), so we check the league and players with 200+ play-type FGA.
_zdiff = (_att.T.groupby(level=1).sum().T[sz.ZONES] - _real).abs()
_lg_off = float(_zdiff.values.sum() / 2 / _ptf.sum())
run_check("7", "7h", f"{PRIMARY_SEASON} estimated zone attempts: under 0.2% of the league's shots off their real zone",
          _lg_off < 0.002, f"{_lg_off:.4%}" if _lg_off >= 0.002 else "")
_rel = (_zdiff.sum(axis=1) / 2 / _ptf)[_ptf >= 200]
run_check("7", "7h", f"{PRIMARY_SEASON} estimated zone attempts: players with 200+ play-type FGA within 3% of their shots",
          int((_rel > 0.03).sum()) == 0, f"{int((_rel > 0.03).sum())} players off, max {_rel.max():.2%}" if (_rel > 0.03).any() else "")
_perr = max(float((_att.loc[:, _s].sum(axis=1) - _zin.loc[_att.index, f"fga_{_s}"].fillna(0)).abs().max()) for _s in sz.SLUGS)
# (within half an attempt: a play type with under 1 attempt whose makes are all threes can't hold
# 3PM / 3P% exactly)
run_check("7", "7h", f"{PRIMARY_SEASON} estimated attempts add up to his FGA in each play type (within 0.5)",
          _perr <= 0.5, f"max_err={_perr:.4f}" if _perr > 0.5 else "")
_mkerr = float((_mk - _att).max().max())
run_check("7", "7h", f"{PRIMARY_SEASON} estimated makes never exceed attempts", _mkerr <= 1e-6,
          f"max excess={_mkerr:.4f}" if _mkerr > 1e-6 else "")
_two0, _three0 = sz._start_grid()
_ob_rows = [sz.SLUGS.index(_s) for _s in ("iso", "prballhandler", "misc")]
_pu = sz.SLUGS.index("postup")
run_check("7", "7h", "ISO, PnR ball handler and Misc start with no catch-and-shoot shots; Post-Up with no "
          "catch-and-shoot threes",
          bool((_three0[_ob_rows, 0] == 0).all() and (_two0[_ob_rows][:, [2, 4]] == 0).all()
               and _three0[_pu, 0] == 0))
_fgf = _est["lg"]["fg_factor"]
run_check("7", "7h", f"{PRIMARY_SEASON} league 2P% factor by play type within [0.6, 1.4]",
          bool(((_fgf >= 0.6) & (_fgf <= 1.4)).all()), f"{dict(zip(sz.SLUGS, _fgf.round(2)))}")

# 7i. 2024-25 Scoring TOVs by play type: each play type's Scoring TOVs within 0 and its TOV Total, and his
#     half-court play types add up to ScoringShareOfTOV x their TOV Total
_hs = [pt["slug"] for pt in bs.PLAYTYPES]
_T = pd.DataFrame({s: _stg[f"nba_pt_{s}__TOV"] for s in _hs}).fillna(0.0)
_S = pd.DataFrame({s: _stg[f"hc_scoring_tovs__{s}"] for s in _hs})
run_check("7", "7i", f"{PRIMARY_SEASON} Scoring TOVs within [0, TOV Total] in every play type",
          bool(((_S >= -1e-9) & (_S <= _T + 1e-9)).all().all()),
          f"{int((~((_S >= -1e-9) & (_S <= _T + 1e-9))).sum().sum())} cells out of range")
_terr = (_S.sum(axis=1) - _stg["ScoringShareOfTOV"] * _T.sum(axis=1)).abs()
run_check("7", "7i", f"{PRIMARY_SEASON} half-court Scoring TOVs add up to his non-pass share of play-type turnovers",
          float(_terr.max()) < 1e-6, f"{int((_terr > 1e-6).sum())} players off, max {_terr.max():.3f}" if _terr.max() >= 1e-6 else "")
_ratio = float(_S["iso"].sum() / _T["iso"].sum()), float(_S["prballhandler"].sum() / _T["prballhandler"].sum())
run_check("7", "7i", f"{PRIMARY_SEASON} league non-pass share higher in ISO than PnR ball handler",
          _ratio[0] > _ratio[1], f"ISO {_ratio[0]:.2f}, PNRBH {_ratio[1]:.2f}")

# ══════════════════════════════════════════════════════════════════════════════
# SECTION 8 — SCORING / PLAYMAKING PARTS, TS% AND THE SHOT CHART FILE
# ══════════════════════════════════════════════════════════════════════════════
print("\n[Section 8] Parts, TS% and shot chart...", flush=True)

PART_LABELS = {"On-ball": ["On-ball Scoring", "On-ball Playmaking"],
               "Transition": ["Transition Scoring", "Transition Playmaking"]}
PLAYTYPE_GROUPS = {
    "On-ball": ["ISO", "PnR ball handler", "Post-up", "Misc"],
    "Off-ball: Space": ["Spot-up", "Off-screen", "Handoff", "Pop"], "Off-ball: Crash": ["Cut", "Putbacks", "Roll"],
}
PLAYTYPE_GROUPS["Off-ball"] = sum((PLAYTYPE_GROUPS[c] for c in OFFB_PARTS), [])
CHART_KEYS = ["Player", "Year", "Season type", "Tm"]
chart_dfs: dict[str, pd.DataFrame] = {}

for season, yr in SEASONS:
    df = season_dfs[season]
    gp, poss = f(df, "Games"), f(df, "Possessions")

    # 8a. Parts add up to their context: PC, rPC, creation usage; contexts' usage adds up to Total
    for ctx, parts in PART_LABELS.items():
        for stat in ("PC/g", "rPC/g", "creation usage"):
            max_e, n_fail, _ = identity_check(df, f"{ctx} {stat}", [f"{p} {stat}" for p in parts])
            run_check("8", "8a", f"{season} {ctx} {stat} = scoring + playmaking", n_fail == 0, f"max_err={max_e:.4f}")
    for lhs, rhs in (("Playmaking rPC/g", ["On-ball Playmaking rPC/g", "Off-ball: Connect rPC/g", "Transition Playmaking rPC/g"]),
                     ("Playmaking PC/g", ["On-ball Playmaking PC/g", "Off-ball: Connect PC/g", "Transition Playmaking PC/g"]),
                     ("Total creation usage", ["Scoring creation usage", "Playmaking creation usage"]),
                     ("Off-ball creation usage", [f"{c} creation usage" for c in OFFB_PARTS + ["Off-ball: Connect"]])):
        max_e, n_fail, _ = identity_check(df, lhs, rhs, fillna_zero=True)
        run_check("8", "8a", f"{season} {lhs} = {' + '.join(rhs)}", n_fail == 0, f"max_err={max_e:.4f}")

    # 8b. rORTG of each part = 100 x rPC / plays, blank under MIN_PLAYS_RORTG plays
    for parts in PART_LABELS.values():
        for p in parts:
            plays = f(df, f"{p} creation usage") / 100 * poss
            expect = 100 * f(df, f"{p} rPC/g") * gp / plays
            got = f(df, f"{p} rORTG")
            shown = got.notna()
            n_fail = int(((got - expect).abs()[shown] > 0.01).sum()) + int((shown & (plays < bs.MIN_PLAYS_RORTG - 0.01)).sum())
            run_check("8", "8b", f"{season} {p} rORTG = 100 x rPC / plays, blank under {bs.MIN_PLAYS_RORTG:.0f} plays", n_fail == 0,
                      f"n_fail={n_fail}")

    # 8c. TS% in [0, 150], blank where the context has no data
    for c in list(CONTEXTS) + ["Off-ball", "Total"]:
        ts = f(df, f"{c} TS%")
        bad = int(((ts < 0) | (ts > 150)).sum())
        if c in CONTEXTS:
            bad += int((ts.notna() & (df[CONTEXTS[c]] == "False")).sum())
        run_check("8", "8c", f"{season} {c} TS% in [0, 150] and blank without data", bad == 0, f"n_bad={bad}")

    # 8d. Shot chart file: same players as the season CSV
    path = os.path.join(CHART_DIR, f"shot-chart-{yr}.csv")
    ok = os.path.exists(path)
    run_check("8", "8d", f"{season} shot chart file exists", ok, path if not ok else "")
    if not ok:
        continue
    ch = pd.read_csv(path, dtype=str, keep_default_na=False, na_filter=False)
    chart_dfs[season] = ch
    run_check("8", "8d", f"{season} shot chart column count = {N_CHART_COLS}", len(ch.columns) == N_CHART_COLS,
              f"got {len(ch.columns)}")
    same = len(ch) == len(df) and (ch[CHART_KEYS].to_numpy() == df[CHART_KEYS].to_numpy()).all()
    run_check("8", "8d", f"{season} shot chart rows match the season CSV", bool(same))

    # 8d2. FG%, 3PT FG%, FT% in [0, 100]; 3PT FG% is the 3PT zone's eFG% / 1.5; free-throw attempts not negative
    _ch_names = list(dict.fromkeys(["Total"] + list(CONTEXTS) + ["Off-ball"]
                                   + [p for g in PLAYTYPE_GROUPS.values() for p in g]))
    bad = 0
    for nm in _ch_names:
        for c in (f"{nm} FG%", f"{nm} 3PT FG%") + (("Total FT%",) if nm == "Total" else ()):
            v = f(ch, c)
            bad += int(((v < 0) | (v > 100)).sum())
        bad += int((f(ch, f"{nm} FTA") < -1e-9).sum())
        e3 = f(ch, f"{nm} 3PT eFG%") if f"{nm} 3PT eFG%" in ch.columns else f(df, f"{nm} 3PT eFG%")
        g3 = f(ch, f"{nm} 3PT FG%")
        bad += int(((g3 - e3 / 1.5).abs() > 1e-6).sum()) + int((g3.isna() != e3.isna()).sum())
    run_check("8", "8d2", f"{season} FG%, 3PT FG% (= 3PT eFG% / 1.5), FT% in range, FTA not negative", bad == 0,
              f"n_bad={bad}")

    # 8e. A context's attempts in each zone are its play types' attempts
    for ctx, pts in PLAYTYPE_GROUPS.items():
        worst = 0.0
        for z in sz.ZONES:
            got = f(ch, f"{ctx} {z} FGA")
            exp = sum(f(ch, f"{p} {z} FGA").fillna(0.0) for p in pts)
            err = (got - exp).abs()[got.notna()]
            worst = max(worst, float(err.max()) if len(err) else 0.0)
        run_check("8", "8e", f"{season} {ctx} zone FGA = its play types", worst <= 0.05, f"max_err={worst:.3f}")

    # 8e2. Each row's FGA over all zones adds up to its total FGA (Total, contexts and play types), within
    #      5 shots: NBA.com's box score and its zone data differ by a shot or two for a few players
    worst = 0.0
    for name in ["Total", "Off-ball"] + list(CONTEXTS) + PLAYTYPE_GROUPS["Off-ball"] + PLAYTYPE_GROUPS["On-ball"]:
        got = f(ch, f"{name} FGA")
        exp = sum(f(ch, f"{name} {z} FGA").fillna(0.0) for z in sz.ZONES)
        ok = got.notna() & f(ch, f"{name} {sz.ZONES[0]} FGA").notna()
        err = (got - exp).abs()[ok]
        worst = max(worst, float(err.max()) if len(err) else 0.0)
    run_check("8", "8e", f"{season} zone FGA add up to each total FGA", worst <= 5.0, f"max_err={worst:.3f}")

    # 8f. eFG% and catch-and-shoot % blank under 5 attempts in the zone, in range otherwise; the season
    #     CSV's context zone eFG% follows the shot chart's attempts
    n_bad = 0
    for col in ch.columns:
        if col.endswith((" eFG%", " catch-and-shoot %")) and not col.startswith("Total "):
            zone_fga = f(ch, col.replace(" eFG%", " FGA").replace(" catch-and-shoot %", " FGA"))
            v = f(ch, col)
            hi = 150 if col.endswith("eFG%") else 100
            n_bad += int((v.notna() & (zone_fga < 4.99)).sum()) + int(((v < 0) | (v > hi + 1e-6)).sum())
    for ctx in CONTEXTS:
        for z in sz.ZONES:
            v = f(df, f"{ctx} {z} eFG%")
            n_bad += int((v.notna() & (f(ch, f"{ctx} {z} FGA") < 4.99)).sum())
    run_check("8", "8f", f"{season} zone eFG% and catch-and-shoot % blank under 5 attempts, in range", n_bad == 0,
              f"n_bad={n_bad}")

# 8g. Combined shot chart file matches the combined master's rows
ok = os.path.exists(CHART_CSV)
run_check("8", "8g", "Combined shot chart CSV exists", ok, CHART_CSV if not ok else "")
if ok and os.path.exists(MASTER_CSV):
    _ch = pd.read_csv(CHART_CSV, dtype=str, keep_default_na=False, na_filter=False)
    _ms = pd.read_csv(MASTER_CSV, dtype=str, keep_default_na=False, na_filter=False, usecols=CHART_KEYS)
    same = len(_ch) == len(_ms) and (_ch[CHART_KEYS].to_numpy() == _ms[CHART_KEYS].to_numpy()).all()
    run_check("8", "8g", "Combined shot chart rows match the combined master", bool(same),
              f"{len(_ch)} vs {len(_ms)} rows" if not same else "")

# 8h. The rounded copies the website loads: same rows and columns as the full files, every number the
#     full value rounded by scripts/site/build_site_csv.py's rules
import importlib.util as _ilu
_spec = _ilu.spec_from_file_location("build_site_csv", os.path.join(REPO_ROOT, "scripts", "site", "build_site_csv.py"))
_bsc = _ilu.module_from_spec(_spec)
_spec.loader.exec_module(_bsc)
_spec = _ilu.spec_from_file_location("build_site_data", os.path.join(REPO_ROOT, "scripts", "site", "build_site_data.py"))
_bsd = _ilu.module_from_spec(_spec)
_spec.loader.exec_module(_bsd)
_KEYS = {"Player": str, "Year": str, "Season type": str, "Tm": str}
_SITE = os.path.join(REPO_ROOT, "assets", "data", "site")


def _read(path, exact=False):
    return pd.read_csv(path, keep_default_na=False, na_values=[""], dtype=_KEYS, low_memory=False,
                       **({"float_precision": "round_trip"} if exact else {}))


def _same_values(full, site, label):
    """site has full's rows and columns, every number full's rounded by build_site_csv's rules."""
    same = list(full.columns) == list(site.columns) and len(full) == len(site)         and (full[CHART_KEYS].to_numpy() == site[CHART_KEYS].to_numpy()).all()
    run_check("8", "8h", f"{label} has the full file's rows and columns", bool(same))
    if not same:
        return
    no_rule = [c for c in full.columns if full[c].dtype.kind in "fi" and _bsc.digits(c) is None]
    run_check("8", "8h", f"{label}: every numeric column has a rounding rule", not no_rule, f"{no_rule[:5]}")
    bad = []
    for c in full.columns:
        d = _bsc.digits(c)
        if full[c].dtype.kind not in "fi" or d is None:
            if not (full[c].astype(str).to_numpy() == site[c].astype(str).to_numpy()).all():
                bad.append(c)
            continue
        x, y = _bsc.round_like_page(full[c].astype(float), d).to_numpy(), site[c].astype(float).to_numpy()
        if (abs(x - y) > 1e-9)[~(pd.isna(x) | pd.isna(y))].any() or (pd.isna(x) != pd.isna(y)).any():
            bad.append(c)
    run_check("8", "8h", f"{label}: values are the full file's, rounded", not bad, f"differ: {bad[:5]}")


# For each season type (scripts/site/build_site_data.py SEASON_TYPES): its rows of the full files, its
# minimum of possessions for the Snapshot menus and for the colour scales
_SITE_TYPES = [("RS", "", 600, 1000), ("Playoffs", "-playoffs", 150, 300)]
_ok = os.path.exists(os.path.join(REPO_ROOT, "assets", "data", "league-table-site.csv")) and os.path.isdir(_SITE)
run_check("8", "8h", "Site files exist (league-table-site.csv, site/)", _ok)
if _ok and os.path.exists(MASTER_CSV) and os.path.exists(CHART_CSV):
    _full_all = _read(MASTER_CSV, exact=True)
    _fullc_all = _read(CHART_CSV, exact=True)
    _kinds = _full_all["Season type"].str.strip()
    run_check("8", "8h", "Every row's season type has site files",
              set(_kinds) <= {k for k, *_ in _SITE_TYPES}, f"{sorted(set(_kinds))}")
    for _kind, _sfx, _snap_min, _colour_min in _SITE_TYPES:
        _rows = (_kinds == _kind).to_numpy()
        if not _rows.any():
            continue
        _full = _full_all[_rows].reset_index(drop=True)
        _fullc = _fullc_all[_rows].reset_index(drop=True)
        _same_values(_full, _read(os.path.join(REPO_ROOT, "assets", "data", f"league-table-site{_sfx}.csv")),
                     f"league-table-site{_sfx}.csv")
        # Season files: together, the same rows as the full files
        with open(os.path.join(_SITE, f"index{_sfx}.json"), encoding="utf-8") as _f:
            _index = json.load(_f)
        _seasons = sorted(_full["Year"].str.strip().unique())
        run_check("8", "8h", f"site/index{_sfx}.json lists every season", _index["seasons"] == _seasons)
        _missing = [s for s in _seasons if not (os.path.exists(os.path.join(_SITE, f"{s}{_sfx}.csv"))
                                                  and os.path.exists(os.path.join(_SITE, f"{s}{_sfx}-shots.csv")))]
        run_check("8", "8h", f"A season file and a shot chart file for every season ({_kind})", not _missing,
                  f"missing: {_missing}")
        if not _missing:
            _same_values(_full, pd.concat([_read(os.path.join(_SITE, f"{s}{_sfx}.csv")) for s in _seasons],
                                          ignore_index=True), f"site/{{season}}{_sfx}.csv, all seasons")
            _same_values(_fullc, pd.concat([_read(os.path.join(_SITE, f"{s}{_sfx}-shots.csv")) for s in _seasons],
                                           ignore_index=True), f"site/{{season}}{_sfx}-shots.csv, all seasons")
        _snap = _full[_bsc.round_like_page(_full["Possessions"], 0) >= _snap_min]
        _exp = {n: sorted(g["Year"].str.strip().unique()) for n, g in _snap.groupby("Player")}
        run_check("8", "8h", f"site/index{_sfx}.json: each player's seasons with {_snap_min}+ possessions",
                  _index["players"] == _exp, f"{len(_index['players'])} vs {len(_exp)} players")
        # Colour scales: each column's values over the type's minimum of possessions (as shown), sorted;
        # the scale runs from the value at round(0.02 x (n - 1)) to the one at round(0.98 x (n - 1)); none
        # where they're equal
        with open(os.path.join(_SITE, f"colour-ranges{_sfx}.json"), encoding="utf-8") as _f:
            _cr = json.load(_f)
        run_check("8", "8h", f"colour-ranges{_sfx}.json: minimum {_colour_min} possessions",
                  _cr["min_poss"] == _colour_min, f"got {_cr['min_poss']}")
        _poss = _bsc.round_like_page(_full["Possessions"], 0) >= _cr["min_poss"]
        _both = pd.concat([_full, _fullc.drop(columns=CHART_KEYS)], axis=1)
        _exp = {}
        for c in _both.columns:
            if c in CHART_KEYS or _both[c].dtype.kind not in "fi" or c in ("Games", "Minutes", "Possessions"):
                continue
            v = np.sort(_bsc.round_like_page(_both.loc[_poss, c].astype(float), _bsc.digits(c)).dropna().to_numpy())
            if len(v):
                lo = v[int(np.floor(_cr["trim"] * (len(v) - 1) + 0.5))]
                hi = v[int(np.floor((1 - _cr["trim"]) * (len(v) - 1) + 0.5))]
                if lo < hi:
                    _exp[c] = [float(lo), float(hi)]
        _diff = sorted(set(_exp) ^ set(_cr["ranges"])) + [c for c in _exp if c in _cr["ranges"]
                                                           and np.abs(np.subtract(_exp[c], _cr["ranges"][c])).max() > 1e-9]
        run_check("8", "8h", f"Colour scales ({_kind}): 2nd to 98th percentile of each column over "
                  f"{_colour_min:,}+ possession seasons", not _diff, f"differ: {_diff[:5]}")
        # The Player Snapshot overview's scale (regular season; the playoffs use it too): each of its columns'
        # lowest and highest value (as shown) over the same seasons, and its centre (0 for rPC, the median
        # for creation usage)
        _pf = os.path.join(_SITE, "overview-scale.json")
        ok = os.path.exists(_pf)
        if not _sfx:
            run_check("8", "8h", "overview-scale.json exists", ok)
        if ok and not _sfx:
            with open(_pf, encoding="utf-8") as _f:
                _pc = json.load(_f)
            _bad = [] if _pc["min_poss"] == _colour_min else ["min_poss"]
            if set(_pc["ranges"]) != set(_bsd.OVERVIEW_COLUMNS):
                _bad.append("columns")
            for c in _bsd.OVERVIEW_COLUMNS:
                v = np.sort(_bsc.round_like_page(_both.loc[_poss, c].astype(float), _bsc.digits(c)).dropna().to_numpy())
                _at = lambda q: v[int(np.floor(q * (len(v) - 1) + 0.5))]
                exp = [v[0], v[-1], 0.0 if "rPC" in c else _at(0.5)]
                if c in _pc["ranges"] and np.abs(np.subtract(exp, _pc["ranges"][c])).max() > 1e-9:
                    _bad.append(c)
            run_check("8", "8h", f"overview-scale.json: each overview column's lowest, highest and centre over "
                      f"{_colour_min:,}+ possession seasons", not _bad, f"differ: {_bad[:5]}")

# 8i. All-time peaks file (scripts/site/build_peaks.py): for each season type, one row per player with
#     his seasons that count (the League table's minimum of possessions) best first, and his best span
#     for each span. Top N: his N best seasons by Total rPC/g. Stretch N: N such seasons in a row, one
#     year allowed in between (playoffs: only a year he played 2 playoff games or fewer). Regular
#     season: the seasons' average; playoffs: rPC over games. Blank where he has no such span.
_peaks_path = os.path.join(REPO_ROOT, "assets", "data", "all-time-peaks.csv")
ok = os.path.exists(_peaks_path) and os.path.exists(MASTER_CSV)
run_check("8", "8i", "all-time-peaks.csv exists", ok)
if ok:
    _pk = pd.read_csv(_peaks_path, keep_default_na=False, na_values=[""], dtype={"Player": str}, low_memory=False)
    _ms = pd.read_csv(MASTER_CSV, keep_default_na=False, na_values=[""], dtype={"Player": str, "Year": str},
                      usecols=["Player", "Year", "Season type", "Games", "Possessions", "Total rPC/g"],
                      float_precision="round_trip")
    _ms["Year"] = _ms["Year"].str.strip()
    _spans = ["top-1", "top-3", "top-5", "top-7", "stretch-3", "stretch-5", "stretch-7"]
    _most = max(int(c.split()[1]) for c in _pk.columns if c.startswith("Season ") and c.endswith(" year"))
    for _kind, _min in (("RS", 1000), ("Playoffs", 300)):
        _q = _ms[(_ms["Season type"] == _kind) & _ms["Total rPC/g"].notna()
                 & (_bsc.round_like_page(_ms["Possessions"], 0) >= _min)].copy()
        _q["yr"] = _q["Year"].str[:4].astype(int) + 1
        _all = _ms[_ms["Season type"] == _kind]
        _gp = {(pl, int(y[:4]) + 1): g for pl, y, g in zip(_all["Player"], _all["Year"], _all["Games"])}
        _seas = {pl: g.sort_values("yr") for pl, g in _q.groupby("Player")}
        _val = (lambda g: g["Total rPC/g"].mean()) if _kind == "RS" else \
               (lambda g: (g["Total rPC/g"] * g["Games"]).sum() / g["Games"].sum())
        _got = _pk[_pk["Season type"] == _kind].set_index("Player")
        run_check("8", "8i", f"Peaks {_kind}: one row per player with a season that counts",
                  _got.index.is_unique and set(_got.index) == set(_seas), f"{len(_got)} vs {len(_seas)} players")
        if not len(_got):
            continue
        # his seasons, best first, as many as count
        _bad = []
        for pl, r in _got.iterrows():
            g = _seas.get(pl)
            if g is None:
                continue
            best = g.sort_values("Total rPC/g", ascending=False, kind="mergesort")
            v = [r[f"Season {i} rPC/g"] for i in range(1, _most + 1)]
            y = [r[f"Season {i} year"] for i in range(1, _most + 1)]
            exp_v = list(_bsc.round_like_page(best["Total rPC/g"], 2)) + [np.nan] * (_most - len(best))
            exp_y = list(best["Year"]) + [np.nan] * (_most - len(best))
            if int(r["Seasons"]) != len(best) or not all(
                    (pd.isna(a) and pd.isna(b)) or a == b for a, b in zip(y, exp_y)) or not all(
                    (pd.isna(a) and pd.isna(b)) or abs(a - b) < 1e-9 for a, b in zip(v, exp_v)):
                _bad.append(pl)
        run_check("8", "8i", f"Peaks {_kind}: each row lists his seasons that count, best first",
                  not _bad, f"{len(_bad)} rows, e.g. {_bad[:3]}")
        for _span in _spans:
            _n = int(_span.split("-")[1])
            _exp = {}
            for pl, g in _seas.items():
                if _span.startswith("top"):
                    if len(g) >= _n:
                        _exp[pl] = _val(g.nlargest(_n, "Total rPC/g"))
                else:
                    _w = [g.iloc[i:i + _n] for i in range(len(g) - _n + 1)]
                    _w = [w for w in _w if w["yr"].iloc[-1] - w["yr"].iloc[0] <= _n
                          and (_kind == "RS" or all(_gp.get((pl, yy), 0) <= 2 for yy in
                                                    range(w["yr"].iloc[0], w["yr"].iloc[-1]) if yy not in set(w["yr"])))]
                    if _w:
                        _exp[pl] = max(_val(w) for w in _w)
            _has = _got[_span].dropna()
            run_check("8", "8i", f"Peaks {_kind} {_span}: a value for each player with such a span",
                      set(_has.index) == set(_exp), f"{len(_has)} vs {len(_exp)} players")
            if len(_has):
                _err = (_has - pd.Series(_exp).reindex(_has.index)).abs()
                run_check("8", "8i", f"Peaks {_kind} {_span}: his best span (to the 2 shown digits)",
                          float(_err.max()) <= 0.005 + 1e-9, f"max_err={float(_err.max()):.4f}")
            if _span.startswith("stretch") and len(_has):
                # its first and last season: N of his seasons that count, giving the span's value
                _bad = []
                for pl in _has.index:
                    g = _seas[pl]
                    w = g[(g["Year"] >= _got.at[pl, f"{_span} from"]) & (g["Year"] <= _got.at[pl, f"{_span} to"])]
                    if len(w) != _n or w["Year"].iloc[0] != _got.at[pl, f"{_span} from"] \
                            or w["Year"].iloc[-1] != _got.at[pl, f"{_span} to"] or abs(_val(w) - _exp[pl]) > 1e-9:
                        _bad.append(pl)
                _blank = _got.loc[~_got.index.isin(_has.index), [f"{_span} from", f"{_span} to"]].notna().any(axis=None)
                run_check("8", "8i", f"Peaks {_kind} {_span}: from and to are his best stretch's first and last season",
                          not _bad and not _blank, f"{len(_bad)} rows, e.g. {_bad[:3]}")


# ══════════════════════════════════════════════════════════════════════════════
# SECTION 9 — PLAYER EXPLAINER REPORTS (scripts/tools/player_explainer.py)
# ══════════════════════════════════════════════════════════════════════════════
# Each report reruns its season in memory and works out every figure the way its text explains it
# (net points, baselines, volume). For every player-season, those figures must reach the season CSV's
# Total, On-ball, Off-ball, Transition, Scoring and Playmaking rPC/g, plays, creation usage and rORTG,
# and the report must render. Each regular season and each playoffs. Needs the raw files (not in git),
# so it runs where the pipeline runs.
print("\n[Section 9] Player explainer reports...", flush=True)
sys.path.insert(0, REPO_ROOT)
import scripts.tools.player_explainer as _pe
for _key, _yr in SEASONS:
    _season = season_of(_key)
    _stype = "Playoffs" if type_of(_key) == "Playoffs" else "Regular Season"
    _raw = os.path.join(REPO_ROOT, "assets", "data", "raw", _season, slug_of(_key))
    if not os.path.isdir(_raw):
        run_check("9", "9a", f"{_key}: raw files present for the explainer", False, _raw)
        continue
    try:
        _S = _pe.compute_season(REPO_ROOT, _season, _stype)
    except Exception as _e:
        run_check("9", "9a", f"{_key}: explainer reruns the season", False, f"{type(_e).__name__}: {_e}")
        continue
    _bad, _err = [], []
    for _p in _pe.list_players(REPO_ROOT, _season, _stype):
        try:
            _F = _pe.player_figures(_S, _p)
            _pr = _pe.check_figures(_F)
            _pe.render(_F, _pr)
            if _pr:
                _bad.append(f"{_p}: {_pr[0]}")
        except Exception as _e:
            _err.append(f"{_p}: {type(_e).__name__}: {_e}")
    run_check("9", "9a", f"{_key}: every report renders", not _err, "; ".join(_err[:3]))
    run_check("9", "9b", f"{_key}: every report's figures match the season CSV", not _bad,
              f"{len(_bad)} players, e.g. " + "; ".join(_bad[:3]))


# ══════════════════════════════════════════════════════════════════════════════
# RESULTS SUMMARY
# ══════════════════════════════════════════════════════════════════════════════
print()
print("=" * 90)
print("RESULTS SUMMARY")
print("=" * 90)

passed = [r for r in _results if r[3]]
failed = [r for r in _results if not r[3]]
total  = len(_results)

# Print failures first
if failed:
    print(f"\nFAILURES ({len(failed)}):")
    print("-" * 90)
    for sec, cid, label, _, details in failed:
        print(f"  [S{sec} {cid}] FAIL  {label}")
        if details:
            print(f"         {details}")
    print()

# Summary table by section
print("Section breakdown:")
print(f"  {'Section':<12}  {'Pass':>5}  {'Fail':>5}  {'Total':>6}")
print(f"  {'-'*36}")
for sec_num in ["0", "1", "2", "3", "4", "5", "6", "7", "8", "9"]:
    sec_results = [r for r in _results if r[0] == sec_num]
    sp = sum(1 for r in sec_results if r[3])
    sf = sum(1 for r in sec_results if not r[3])
    label = {
        "0": "Pipeline scripts",
        "1": "Structural",
        "2": "Identities",
        "3": "Rate consistency",
        "4": "Data gating",
        "5": "Range sanity",
        "6": "Master CSV",
        "7": "Context detail",
        "8": "Parts and shot chart",
        "9": "Player explainer",
    }.get(sec_num, sec_num)
    print(f"  {label:<22}  {sp:>5}  {sf:>5}  {len(sec_results):>6}")

print(f"  {'-'*36}")
print(f"  {'TOTAL':<22}  {len(passed):>5}  {len(failed):>5}  {total:>6}")
print()
print(f"Result: {len(passed)}/{total} checks passed.")

sys.exit(0 if len(failed) == 0 else 1)
